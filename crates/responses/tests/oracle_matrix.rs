//! Golden matrix generated from the Go ai-router `/v1/responses` oracle
//! (`internal/gateway/responses_in.go`, captured through a standalone build
//! of its converter/transcoder functions).
//!
//! Requests and non-stream Responses are compared field-for-field. IDs the
//! two implementations mint randomly are normalized, and numbers compare by
//! value (`1` vs `1.0`).
//!
//! Stream fixtures store the Go event list. rr-responses intentionally emits
//! the OpenAI-spec order for tool calls (`output_item.added` before argument
//! deltas, plus `function_call_arguments.done`) and an `error` event before
//! `response.failed`, so Go's exact order is asserted only for text-only
//! turns; for tool/error turns every Go event must still be present and the
//! terminal Response object must match.

use std::collections::HashSet;
use std::fs;
use std::path::PathBuf;

use rr_responses::{
    begin_response_stream, chat_completion_to_response, json_bytes, parse_event_frame,
    parse_request, to_chat, ChatRequestOptions, ResponseContext,
};
use serde_json::{json, Value};

fn fixture() -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("go_oracle_matrix.json");
    serde_json::from_slice(
        &fs::read(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display())),
    )
    .expect("fixture is valid JSON")
}

fn is_random_id(value: &str) -> bool {
    for prefix in ["resp_", "msg_", "call_", "fc_"] {
        if let Some(rest) = value.strip_prefix(prefix) {
            return rest.len() >= 16 && rest.chars().all(|c| c.is_ascii_hexdigit());
        }
    }
    false
}

/// Normalize minted ids and numeric representation for cross-language compare.
fn normalize(value: &Value) -> Value {
    match value {
        Value::Object(obj) => Value::Object(
            obj.iter()
                .filter(|(key, _)| key.as_str() != "sequence_number")
                .map(|(key, value)| {
                    // Wall-clock fields are minted independently by each
                    // implementation; only their presence is asserted.
                    let value = if key == "created_at" || key == "created" {
                        Value::Null
                    } else {
                        normalize(value)
                    };
                    (key.clone(), value)
                })
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(normalize).collect()),
        Value::String(s) => Value::String(if is_random_id(s) {
            "<id>".into()
        } else {
            s.clone()
        }),
        Value::Number(n) => json!(n.as_f64().expect("finite JSON number")),
        other => other.clone(),
    }
}

fn assert_same(label: &str, expected: &Value, actual: &Value) {
    let expected = normalize(expected);
    let actual = normalize(actual);
    assert_eq!(expected, actual, "oracle mismatch: {label}");
}

fn events(frames: &[Vec<u8>]) -> Vec<(String, Value)> {
    frames
        .iter()
        .filter_map(|frame| parse_event_frame(frame))
        .collect()
}

#[test]
fn request_matrix_matches_go_oracle() {
    let fixture = fixture();
    let cases = fixture["requests"].as_array().expect("requests[]");
    assert!(cases.len() >= 20, "expected a broad request matrix");
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let body = json_bytes(&case["request"]);
        let parsed = parse_request(&body).unwrap_or_else(|e| panic!("{name}: parse: {e}"));
        let chat = to_chat(&parsed, &ChatRequestOptions::default())
            .unwrap_or_else(|e| panic!("{name}: to_chat: {e}"));
        assert_same(&format!("request {name}"), &case["chat"], &chat);
    }
}

#[test]
fn response_matrix_matches_go_oracle() {
    let fixture = fixture();
    let cases = fixture["responses"].as_array().expect("responses[]");
    assert!(cases.len() >= 8);
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let request = json_bytes(&case["request"]);
        let parsed = parse_request(&request).unwrap();
        let ctx = ResponseContext::from_request(&parsed);
        let response = chat_completion_to_response(&json_bytes(&case["chat"]), &ctx)
            .unwrap_or_else(|e| panic!("{name}: map: {e}"));
        assert_same(&format!("response {name}"), &case["response"], &response);
        // The Go oracle also exposes the flat usage it parsed from the chat
        // body; every non-zero counter must surface on the Response envelope.
        for (key, expected) in case["usage"].as_object().into_iter().flatten() {
            let mapped = match key.as_str() {
                "prompt_tokens" => &response["usage"]["input_tokens"],
                "completion_tokens" => &response["usage"]["output_tokens"],
                "total_tokens" => &response["usage"]["total_tokens"],
                "cache_read" => &response["usage"]["input_tokens_details"]["cached_tokens"],
                "reasoning" => &response["usage"]["output_tokens_details"]["reasoning_tokens"],
                other => panic!("{name}: unmapped oracle usage field {other}"),
            };
            assert_eq!(
                mapped.as_i64(),
                expected.as_i64(),
                "{name}: usage {key} diverged"
            );
        }
    }
}

fn is_sse(bytes: &[u8]) -> bool {
    let text = String::from_utf8_lossy(bytes);
    let trimmed = text.trim_start();
    trimmed.starts_with("data: ") || trimmed.starts_with("event: ") || trimmed.contains("\ndata: ")
}

#[test]
fn stream_matrix_matches_go_oracle() {
    let fixture = fixture();
    let cases = fixture["streams"].as_array().expect("streams[]");
    assert!(cases.len() >= 7);
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let request = json_bytes(&case["request"]);
        let mut stream = begin_response_stream(&request).unwrap();
        if let Some(allowed) = case.get("allowed").and_then(Value::as_array) {
            let allowed: HashSet<String> = allowed
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect();
            stream = stream.with_allowed_tools(Some(allowed));
        }
        let payload = case["sse"].as_str().unwrap().as_bytes();
        let mut frames = if is_sse(payload) {
            stream.push(payload)
        } else {
            stream.push_json_completion(payload)
        };
        frames.extend(stream.finish());
        let parsed = events(&frames);
        let names: Vec<&str> = parsed.iter().map(|(event, _)| event.as_str()).collect();
        let go_events: Vec<&str> = case["go_events"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();

        // Every Go event must be present. Text-only turns keep Go's order;
        // tool turns deliberately use the spec order (added → deltas → done).
        let text_only = !go_events
            .iter()
            .any(|event| event.starts_with("response.function_call_arguments"));
        let exact_order = text_only && case["go_event_order_matches"].as_bool().unwrap_or(true);
        if exact_order {
            let mut cursor = 0;
            for wanted in &go_events {
                let found = names[cursor..].iter().position(|name| name == wanted);
                assert!(
                    found.is_some(),
                    "{name}: missing {wanted} in order; got {names:?}"
                );
                cursor += found.unwrap() + 1;
            }
        } else {
            for wanted in &go_events {
                assert!(
                    names.contains(wanted),
                    "{name}: missing Go event {wanted}; got {names:?}"
                );
            }
        }

        let mut delta_text = String::new();
        let mut done_text: Option<String> = None;
        let mut terminal: Option<Value> = None;
        let mut previous_seq: Option<u64> = None;
        for (event, payload) in &parsed {
            assert_eq!(
                payload["type"].as_str().unwrap_or_default(),
                *event,
                "{name}: payload type must match the event line"
            );
            if let Some(seq) = payload["sequence_number"].as_u64() {
                if let Some(prev) = previous_seq {
                    assert_eq!(seq, prev + 1, "{name}: sequence numbers must advance by 1");
                }
                previous_seq = Some(seq);
            }
            match event.as_str() {
                "response.output_text.delta" => {
                    delta_text.push_str(payload["delta"].as_str().unwrap_or_default())
                }
                "response.output_text.done" => {
                    done_text = payload["text"].as_str().map(str::to_string)
                }
                "response.completed" | "response.incomplete" | "response.failed" => {
                    terminal = Some(payload["response"].clone())
                }
                _ => {}
            }
        }
        assert_eq!(
            Some(delta_text.as_str()),
            case["go_delta_text"].as_str(),
            "{name}: streamed text diverged"
        );
        if !case["go_done_text"].is_null() {
            assert_eq!(
                done_text.as_deref(),
                case["go_done_text"].as_str(),
                "{name}: output_text.done diverged"
            );
        }
        let terminal = terminal.unwrap_or_else(|| panic!("{name}: no terminal event"));
        assert_eq!(
            terminal["status"].as_str(),
            case["go_final_status"].as_str(),
            "{name}: terminal status diverged"
        );
        if !case["go_final_output"].is_null() {
            assert_same(
                &format!("stream {name} final output"),
                &case["go_final_output"],
                &terminal["output"],
            );
        }
        // Usage mapping (non-zero Go counters must surface on the envelope).
        for (key, expected) in case["go_usage"].as_object().into_iter().flatten() {
            let mapped = match key.as_str() {
                "prompt_tokens" => &terminal["usage"]["input_tokens"],
                "completion_tokens" => &terminal["usage"]["output_tokens"],
                "total_tokens" => &terminal["usage"]["total_tokens"],
                "cache_read" => &terminal["usage"]["input_tokens_details"]["cached_tokens"],
                "reasoning" => &terminal["usage"]["output_tokens_details"]["reasoning_tokens"],
                other => panic!("{name}: unmapped usage field {other}"),
            };
            assert_eq!(
                mapped.as_i64(),
                expected.as_i64(),
                "{name}: terminal usage {key} diverged"
            );
        }
    }
}
