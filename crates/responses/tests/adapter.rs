use std::fs;
use std::path::PathBuf;

use rr_responses::{
    begin_response_stream, parse_event_frame, parse_request, translate_request, translate_response,
    AdapterError, ChatCompletionOutcome, ChatRequestOptions, ChatToResponsesStream, ErrorKind,
    MaxTokensField, ResponseContext, ResponsesToChatStream,
};
use serde_json::{json, Value};

fn fixture(name: &str) -> Vec<u8> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name);
    fs::read(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
}

fn json(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

fn event_list(frames: &[Vec<u8>]) -> Vec<(String, Value)> {
    frames
        .iter()
        .filter_map(|frame| parse_event_frame(frame))
        .collect()
}

fn names(events: &[(String, Value)]) -> Vec<&str> {
    events.iter().map(|(name, _)| name.as_str()).collect()
}

fn run_stream(sse: &[u8], chunk_size: usize) -> Vec<(String, Value)> {
    let request = fixture("request_text.json");
    let mut stream: ChatToResponsesStream = begin_response_stream(&request).unwrap();
    let mut frames = Vec::new();
    for chunk in sse.chunks(chunk_size.max(1)) {
        frames.extend(stream.push(chunk));
    }
    frames.extend(stream.finish());
    event_list(&frames)
}

fn delta_text(events: &[(String, Value)], event: &str) -> String {
    let mut out = String::new();
    for (name, value) in events {
        if name == event {
            out.push_str(value.get("delta").and_then(Value::as_str).unwrap_or(""));
        }
    }
    out
}

fn find<'a>(events: &'a [(String, Value)], name: &str) -> &'a Value {
    events
        .iter()
        .find(|(event, _)| event == name)
        .map(|(_, value)| value)
        .unwrap_or_else(|| panic!("missing event {name}"))
}

fn chat_chunks(frames: &[Vec<u8>]) -> Vec<Value> {
    frames
        .iter()
        .filter_map(|frame| {
            let text = String::from_utf8_lossy(frame);
            let data = text.lines().find_map(|line| line.strip_prefix("data: "))?;
            if data == "[DONE]" {
                return None;
            }
            serde_json::from_str(data).ok()
        })
        .collect()
}

#[test]
fn request_text_maps_to_chat() {
    let chat = json(
        &translate_request(
            &fixture("request_text.json"),
            &ChatRequestOptions::default(),
        )
        .unwrap(),
    );
    assert_eq!(chat["model"], "gpt-4o-mini");
    assert_eq!(chat["stream"], false);
    assert_eq!(chat["messages"][0]["role"], "system");
    assert_eq!(chat["messages"][0]["content"], "You are terse.");
    assert_eq!(chat["messages"][1]["role"], "user");
    assert_eq!(chat["messages"][1]["content"], "Say hi.");
    assert_eq!(chat["max_completion_tokens"], 64);
    assert_eq!(chat["temperature"], 0.2);
    assert_eq!(chat["metadata"]["trace"], "req-text");
}

#[test]
fn request_tool_and_input_items_map_to_chat() {
    let chat = json(
        &translate_request(
            &fixture("request_tools.json"),
            &ChatRequestOptions::default(),
        )
        .unwrap(),
    );
    assert_eq!(chat["stream"], true);
    assert_eq!(chat["parallel_tool_calls"], false);
    let messages = chat["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 5);
    assert_eq!(messages[0]["role"], "user");
    assert_eq!(messages[1]["role"], "assistant");
    assert_eq!(messages[1]["tool_calls"][0]["id"], "call_1");
    assert_eq!(
        messages[1]["tool_calls"][0]["function"]["name"],
        "get_weather"
    );
    assert_eq!(messages[2]["role"], "tool");
    assert_eq!(messages[2]["tool_call_id"], "call_1");
    assert_eq!(messages[2]["content"], "sunny");
    assert_eq!(messages[3]["tool_calls"][0]["id"], "call_2");
    assert_eq!(messages[4]["content"], "12:00");
    assert_eq!(chat["tools"][0]["type"], "function");
    assert_eq!(chat["tools"][0]["function"]["name"], "get_weather");
    assert_eq!(chat["tools"][0]["function"]["description"], "Weather");
    assert_eq!(
        chat["tools"][0]["function"]["parameters"]["properties"]["city"]["type"],
        "string"
    );
    assert_eq!(chat["tools"][1]["type"], "web_search");
    assert_eq!(chat["tool_choice"]["type"], "function");
    assert_eq!(chat["tool_choice"]["function"]["name"], "get_weather");
}

#[test]
fn request_options_force_stream_and_legacy_max_tokens() {
    let options = ChatRequestOptions {
        force_stream: true,
        max_tokens_field: MaxTokensField::MaxTokens,
    };
    let chat = json(&translate_request(&fixture("request_text.json"), &options).unwrap());
    assert_eq!(chat["stream"], true);
    assert_eq!(chat["max_tokens"], 64);
    assert!(chat.get("max_completion_tokens").is_none());
}

#[test]
fn chain_fields_are_echoed_and_unknown_items_map_as_messages() {
    let base = fixture("request_text.json");

    // previous_response_id with full input: accepted and echoed; the chat
    // body must not carry it (Go never resolves it to stored items).
    let mut previous: Value = json(&base);
    previous["previous_response_id"] = json!("resp_prev");
    let parsed = parse_request(&serde_json::to_vec(&previous).unwrap()).unwrap();
    let ctx = ResponseContext::from_request(&parsed);
    assert_eq!(ctx.previous_response_id, json!("resp_prev"));
    let chat = json(
        &translate_request(
            &serde_json::to_vec(&previous).unwrap(),
            &ChatRequestOptions::default(),
        )
        .unwrap(),
    );
    assert!(chat.get("previous_response_id").is_none());

    // previous_response_id alone has nothing to append to: Go answers the
    // stateless-chaining 400, not an unsupported-feature error.
    let chain_only = json!({"model": "m", "previous_response_id": "resp_prev"});
    let err = parse_request(&serde_json::to_vec(&chain_only).unwrap()).unwrap_err();
    assert_eq!(err.kind, ErrorKind::InvalidRequest);
    assert!(err.message.contains("stateless"), "{}", err.message);

    // store:true is accepted and echoed; an absent store echoes as true.
    let mut stored: Value = json(&base);
    stored["store"] = json!(true);
    let parsed = parse_request(&serde_json::to_vec(&stored).unwrap()).unwrap();
    assert!(ResponseContext::from_request(&parsed).store);
    let parsed = parse_request(&fixture("request_text.json")).unwrap();
    assert!(ResponseContext::from_request(&parsed).store);

    // item_reference carries no content on a stateless gateway: skipped when
    // other input exists, and only rejected when nothing usable is left.
    let reference = json!({
        "model": "m",
        "input": [
            {"type": "item_reference", "id": "item_1"},
            {"role": "user", "content": "hello"}
        ]
    });
    let chat = json(
        &translate_request(
            &serde_json::to_vec(&reference).unwrap(),
            &ChatRequestOptions::default(),
        )
        .unwrap(),
    );
    let messages = chat["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["content"], "hello");

    let reference_only = json!({
        "model": "m",
        "input": [{"type": "item_reference", "id": "item_1"}]
    });
    let err = translate_request(
        &serde_json::to_vec(&reference_only).unwrap(),
        &ChatRequestOptions::default(),
    )
    .unwrap_err();
    assert_eq!(err.kind, ErrorKind::InvalidRequest);
    assert!(err.message.contains("non-empty message"), "{}", err.message);

    // Unknown item types are messages, not errors (Go's default branch).
    let unknown_item = json!({
        "model": "m",
        "input": [{"type": "computer_call", "content": "clicked"}]
    });
    let chat = json(
        &translate_request(
            &serde_json::to_vec(&unknown_item).unwrap(),
            &ChatRequestOptions::default(),
        )
        .unwrap(),
    );
    assert_eq!(chat["messages"][0]["role"], "user");
    assert_eq!(chat["messages"][0]["content"], "clicked");

    let bad_input = json!({"model": "m", "input": 42});
    let err = translate_request(
        &serde_json::to_vec(&bad_input).unwrap(),
        &ChatRequestOptions::default(),
    )
    .unwrap_err();
    assert_eq!(err.kind, ErrorKind::InvalidRequest);

    let empty_input = json!({"model": "m", "input": "   "});
    let err = translate_request(
        &serde_json::to_vec(&empty_input).unwrap(),
        &ChatRequestOptions::default(),
    )
    .unwrap_err();
    assert_eq!(err.kind, ErrorKind::InvalidRequest);

    let err = parse_request(b"{not json").unwrap_err();
    assert_eq!(err.kind, ErrorKind::InvalidJson);
}

#[test]
fn input_file_parts_flatten_to_prompt_text() {
    let request = json!({
        "model": "m",
        "input": [{
            "role": "user",
            "content": [
                {"type": "input_text", "text": "summarize:"},
                {"type": "input_file", "file_data": "data:text/plain;base64,QQ=="},
                {"type": "input_file", "file_url": "https://example.test/f.txt"},
                {"type": "input_file", "file_id": "file_1"}
            ]
        }]
    });
    let chat = json(
        &translate_request(
            &serde_json::to_vec(&request).unwrap(),
            &ChatRequestOptions::default(),
        )
        .unwrap(),
    );
    let content = &chat["messages"][0]["content"];
    assert_eq!(
        content,
        "summarize:data:text/plain;base64,QQ==https://example.test/f.txt"
    );

    // A file part with only an id contributes nothing and is dropped.
    let id_only = json!({
        "model": "m",
        "input": [{
            "role": "user",
            "content": [{"type": "input_file", "file_id": "file_1"}]
        }]
    });
    let err = translate_request(
        &serde_json::to_vec(&id_only).unwrap(),
        &ChatRequestOptions::default(),
    )
    .unwrap_err();
    assert_eq!(err.kind, ErrorKind::InvalidRequest);
    assert!(err.message.contains("non-empty message"), "{}", err.message);
}

#[test]
fn non_stream_text_maps_to_response_object() {
    let request = fixture("request_text.json");
    let response = json(&translate_response(&request, &fixture("chat_text.json")).unwrap());
    assert_eq!(response["object"], "response");
    assert_eq!(response["status"], "completed");
    assert_eq!(response["created_at"], 1730000000);
    assert_eq!(response["model"], "gpt-4o-mini");
    assert_eq!(response["instructions"], "You are terse.");
    assert_eq!(response["max_output_tokens"], 64);
    assert_eq!(response["temperature"], 0.2);
    assert_eq!(response["store"], true);
    assert_eq!(response["metadata"]["trace"], "req-text");
    assert_eq!(response["output"][0]["type"], "message");
    assert_eq!(response["output"][0]["role"], "assistant");
    assert_eq!(response["output"][0]["content"][0]["type"], "output_text");
    assert_eq!(response["output"][0]["content"][0]["text"], "Hello, world!");
    assert_eq!(response["usage"]["input_tokens"], 10);
    assert_eq!(response["usage"]["output_tokens"], 3);
    assert_eq!(response["usage"]["total_tokens"], 13);
    assert_eq!(
        response["usage"]["input_tokens_details"]["cached_tokens"],
        4
    );
    assert_eq!(
        response["usage"]["output_tokens_details"]["reasoning_tokens"],
        1
    );
    assert!(response["id"].as_str().unwrap().starts_with("resp_"));
}

#[test]
fn non_stream_tool_calls_map_to_function_call_items() {
    let response = json(
        &translate_response(&fixture("request_tools.json"), &fixture("chat_tool.json")).unwrap(),
    );
    let output = response["output"].as_array().unwrap();
    assert_eq!(output.len(), 2);
    assert_eq!(output[0]["type"], "function_call");
    assert_eq!(output[0]["call_id"], "call_a");
    assert_eq!(output[0]["name"], "get_weather");
    assert_eq!(output[0]["arguments"], "{\"city\":\"Paris\"}");
    assert_eq!(output[0]["status"], "completed");
    assert_eq!(output[1]["call_id"], "call_b");
    assert_eq!(output[1]["arguments"], "{}");
    assert!(response["id"].as_str().unwrap().starts_with("resp_"));
}

#[test]
fn stream_text_event_order_and_no_loss() {
    let events = run_stream(&fixture("stream_text.sse"), usize::MAX);
    assert_eq!(
        names(&events),
        vec![
            "response.created",
            "response.in_progress",
            "response.output_item.added",
            "response.content_part.added",
            "response.output_text.delta",
            "response.output_text.delta",
            "response.output_text.done",
            "response.content_part.done",
            "response.output_item.done",
            "response.completed",
        ]
    );
    assert_eq!(delta_text(&events, "response.output_text.delta"), "Hello");
    assert_eq!(find(&events, "response.output_text.done")["text"], "Hello");
    let completed = find(&events, "response.completed");
    assert_eq!(completed["response"]["status"], "completed");
    assert_eq!(
        completed["response"]["output"][0]["content"][0]["text"],
        "Hello"
    );
    assert_eq!(completed["response"]["usage"]["input_tokens"], 6);
    for (index, (name, value)) in events.iter().enumerate() {
        assert_eq!(value["type"], name.as_str());
        assert_eq!(value["sequence_number"], index as u64);
    }
}

#[test]
fn stream_text_survives_byte_split_frames() {
    let whole = run_stream(&fixture("stream_text.sse"), usize::MAX);
    let split = run_stream(&fixture("stream_text.sse"), 7);
    assert_eq!(
        delta_text(&whole, "response.output_text.delta"),
        delta_text(&split, "response.output_text.delta")
    );
    assert_eq!(
        find(&whole, "response.output_text.done")["text"],
        find(&split, "response.output_text.done")["text"]
    );
    assert_eq!(
        find(&whole, "response.completed")["response"]["output"][0]["content"][0]["text"],
        find(&split, "response.completed")["response"]["output"][0]["content"][0]["text"]
    );
}

#[test]
fn stream_split_tool_arguments_are_joined_exactly() {
    let events = run_stream(&fixture("stream_split_tool.sse"), usize::MAX);
    assert_eq!(
        names(&events),
        vec![
            "response.created",
            "response.in_progress",
            "response.output_item.added",
            "response.function_call_arguments.delta",
            "response.function_call_arguments.delta",
            "response.function_call_arguments.done",
            "response.output_item.done",
            "response.completed",
        ]
    );
    assert_eq!(
        delta_text(&events, "response.function_call_arguments.delta"),
        "{\"city\":\"Paris\"}"
    );
    let done = find(&events, "response.function_call_arguments.done");
    assert_eq!(done["arguments"], "{\"city\":\"Paris\"}");
    let added = find(&events, "response.output_item.added");
    assert_eq!(added["item"]["name"], "get_weather");
    assert_eq!(added["item"]["call_id"], "call_x");
    let completed = find(&events, "response.completed");
    let item = &completed["response"]["output"][0];
    assert_eq!(item["type"], "function_call");
    assert_eq!(item["name"], "get_weather");
    assert_eq!(item["arguments"], "{\"city\":\"Paris\"}");
    assert_eq!(item["call_id"], "call_x");
}

#[test]
fn stream_error_becomes_error_and_failed() {
    let events = run_stream(&fixture("stream_error.sse"), usize::MAX);
    assert_eq!(
        names(&events),
        vec![
            "response.created",
            "response.in_progress",
            "error",
            "response.failed",
        ]
    );
    let error = find(&events, "error");
    assert_eq!(error["code"], "server_error");
    assert_eq!(error["message"], "boom");
    let failed = find(&events, "response.failed");
    assert_eq!(failed["response"]["status"], "failed");
    assert_eq!(failed["response"]["error"]["code"], "server_error");
    assert_eq!(failed["response"]["error"]["message"], "boom");

    let request = fixture("request_text.json");
    let mut stream = begin_response_stream(&request).unwrap();
    let mut frames = stream.push(&fixture("stream_error.sse"));
    frames.extend(stream.push(b"data: {\"choices\":[]}\n\n"));
    assert!(stream.is_terminal());
    assert_eq!(frames.len(), 4);
}

#[test]
fn finish_frame_with_content_keeps_all_text() {
    let events = run_stream(&fixture("stream_finish_content.sse"), usize::MAX);
    assert_eq!(
        delta_text(&events, "response.output_text.delta"),
        "partial tail"
    );
    assert_eq!(
        find(&events, "response.output_text.done")["text"],
        "partial tail"
    );
    let completed = find(&events, "response.completed");
    assert_eq!(
        completed["response"]["output"][0]["content"][0]["text"],
        "partial tail"
    );
    assert_eq!(completed["response"]["usage"]["output_tokens"], 2);
    assert!(completed["response"]["status"] == "completed");
}

#[test]
fn inverse_chat_request_to_responses() {
    let chat = json(&fixture("inverse_chat_request.json"));
    let responses =
        json(&rr_responses::translate_chat_request(&serde_json::to_vec(&chat).unwrap()).unwrap());
    assert_eq!(responses["model"], "m");
    assert_eq!(responses["stream"], true);
    assert_eq!(responses["max_output_tokens"], 128);
    assert_eq!(responses["reasoning"]["effort"], "high");
    let input = responses["input"].as_array().unwrap();
    assert_eq!(input[0]["type"], "message");
    assert_eq!(input[0]["role"], "system");
    assert_eq!(input[0]["content"], "sys");
    assert_eq!(input[1]["role"], "user");
    assert_eq!(input[1]["content"][0]["type"], "input_text");
    assert_eq!(input[1]["content"][1]["type"], "input_image");
    assert_eq!(
        input[1]["content"][1]["image_url"],
        "data:image/png;base64,xx"
    );
    assert_eq!(input[2]["type"], "function_call");
    assert_eq!(input[2]["call_id"], "call_z");
    assert_eq!(input[2]["arguments"], "{\"a\":1}");
    assert_eq!(input[3]["type"], "function_call_output");
    assert_eq!(input[3]["call_id"], "call_z");
    assert_eq!(input[3]["output"], "ok");
    assert_eq!(responses["tools"][0]["type"], "function");
    assert_eq!(responses["tools"][0]["name"], "f");
    assert_eq!(responses["tools"][0]["description"], "F");
}

#[test]
fn inverse_responses_object_to_chat_completion() {
    let response =
        translate_response(&fixture("request_text.json"), &fixture("chat_text.json")).unwrap();
    let outcome = rr_responses::translate_responses_response(&response, None).unwrap();
    let ChatCompletionOutcome::Completion(completion) = outcome else {
        panic!("expected completion");
    };
    assert_eq!(completion["object"], "chat.completion");
    assert_eq!(
        completion["choices"][0]["message"]["content"],
        "Hello, world!"
    );
    assert_eq!(completion["choices"][0]["finish_reason"], "stop");
    assert_eq!(completion["usage"]["prompt_tokens"], 10);
    assert_eq!(completion["usage"]["completion_tokens"], 3);
}

#[test]
fn inverse_responses_tool_object_to_chat_tool_calls() {
    let response =
        translate_response(&fixture("request_tools.json"), &fixture("chat_tool.json")).unwrap();
    let outcome = rr_responses::translate_responses_response(&response, None).unwrap();
    let ChatCompletionOutcome::Completion(completion) = outcome else {
        panic!("expected completion");
    };
    let calls = completion["choices"][0]["message"]["tool_calls"]
        .as_array()
        .unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0]["id"], "call_a");
    assert_eq!(calls[0]["function"]["name"], "get_weather");
    assert_eq!(calls[0]["function"]["arguments"], "{\"city\":\"Paris\"}");
    assert_eq!(completion["choices"][0]["finish_reason"], "tool_calls");
}

#[test]
fn inverse_failed_response_without_content_is_a_failure() {
    let body = json!({
        "status": "failed",
        "error": {"code": "rate_limit", "type": "rate_limit_error", "message": "slow down"},
        "output": []
    });
    let outcome =
        rr_responses::translate_responses_response(&serde_json::to_vec(&body).unwrap(), Some("m"))
            .unwrap();
    let ChatCompletionOutcome::Failure { http_status, body } = outcome else {
        panic!("expected failure");
    };
    assert_eq!(http_status, 429);
    assert_eq!(body["error"]["code"], "rate_limit");
    assert_eq!(body["error"]["message"], "slow down");
}

#[test]
fn inverse_responses_sse_to_chat_sse() {
    let mut stream = ResponsesToChatStream::new("m", true);
    let mut frames = stream.push(&fixture("responses_stream_text.sse"));
    frames.extend(stream.finish());
    let chunks = chat_chunks(&frames);
    let mut text = String::new();
    for chunk in &chunks {
        if let Some(delta) = chunk["choices"][0]["delta"]["content"].as_str() {
            text.push_str(delta);
        }
    }
    assert_eq!(text, "Hi there");
    let last = chunks.last().unwrap();
    assert_eq!(last["choices"][0]["finish_reason"], "stop");
    assert_eq!(last["usage"]["prompt_tokens"], 2);
    assert_eq!(
        stream.completion()["choices"][0]["message"]["content"],
        "Hi there"
    );
    assert!(frames
        .iter()
        .any(|frame| frame.as_slice() == b"data: [DONE]\n\n"));
}

#[test]
fn inverse_responses_sse_tool_arguments_are_joined() {
    let request = json!({
        "type": "response.output_item.added",
        "item": {"id": "fc_1", "type": "function_call", "call_id": "call_1", "name": "f", "arguments": ""}
    });
    let delta1 = json!({
        "type": "response.function_call_arguments.delta",
        "item_id": "fc_1",
        "delta": "{\"a\":"
    });
    let delta2 = json!({
        "type": "response.function_call_arguments.delta",
        "item_id": "fc_1",
        "delta": "1}"
    });
    let done = json!({
        "type": "response.completed",
        "response": {
            "status": "completed",
            "output": [{"type": "function_call", "id": "fc_1", "call_id": "call_1", "name": "f", "arguments": "{\"a\":1}"}]
        }
    });
    let mut sse = Vec::new();
    for value in [request, delta1, delta2, done] {
        sse.extend_from_slice(format!("data: {}\n\n", value).as_bytes());
    }
    let mut stream = ResponsesToChatStream::new("m", true);
    let mut frames = stream.push(&sse);
    frames.extend(stream.finish());
    let chunks = chat_chunks(&frames);
    let mut args = String::new();
    let mut saw_open = false;
    for chunk in &chunks {
        if let Some(calls) = chunk["choices"][0]["delta"]["tool_calls"].as_array() {
            for call in calls {
                if call["id"] == "call_1" && call["function"]["name"] == "f" {
                    saw_open = true;
                }
                if let Some(fragment) = call["function"]["arguments"].as_str() {
                    args.push_str(fragment);
                }
            }
        }
    }
    assert!(saw_open);
    assert_eq!(args, "{\"a\":1}");
    let completion = stream.completion();
    assert_eq!(
        completion["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"],
        "{\"a\":1}"
    );
    assert_eq!(completion["choices"][0]["finish_reason"], "tool_calls");
}

#[test]
fn context_echo_defaults_are_spec_shaped() {
    let request = parse_request(&fixture("request_text.json")).unwrap();
    let ctx = ResponseContext::from_request(&request);
    assert!(ctx.store);
    assert_eq!(ctx.tool_choice, "auto");
    assert!(ctx.parallel_tool_calls);
    assert_eq!(ctx.reasoning["effort"], Value::Null);
    assert_eq!(ctx.text["format"]["type"], "text");
    assert_eq!(ctx.truncation, "disabled");
}

#[test]
fn non_stream_error_body_maps_to_failed_response() {
    let body = json!({"id": "chatcmpl-x", "error": {"code": "upstream_error", "type": "server_error", "message": "boom"}});
    let request = parse_request(&fixture("request_text.json")).unwrap();
    let ctx = ResponseContext::from_request(&request);
    let response =
        rr_responses::chat_completion_to_response(&serde_json::to_vec(&body).unwrap(), &ctx)
            .unwrap();
    assert_eq!(response["status"], "failed");
    assert_eq!(response["error"]["message"], "boom");
    assert_eq!(response["output"], json!([]));
}

#[test]
fn adapter_error_carries_status_and_codes() {
    let err = AdapterError::unsupported("nope");
    assert_eq!(err.http_status(), 400);
    assert_eq!(err.error_type(), "invalid_request_error");
    assert_eq!(err.error_code(), "unsupported_feature");
}

#[test]
fn stream_parallel_tool_calls_keep_indices() {
    let events = run_stream(&fixture("stream_parallel_tools.sse"), usize::MAX);
    let completed = find(&events, "response.completed");
    let output = completed["response"]["output"].as_array().unwrap();
    assert_eq!(output.len(), 2);
    assert_eq!(output[0]["name"], "alpha");
    assert_eq!(output[0]["call_id"], "call_0");
    assert_eq!(output[0]["arguments"], "{\"x\":1}");
    assert_eq!(output[1]["name"], "beta");
    assert_eq!(output[1]["call_id"], "call_1");
    assert_eq!(output[1]["arguments"], "{\"y\":2}");
}

#[test]
fn declared_tool_filter_drops_foreign_calls_in_stream() {
    use std::collections::HashSet;
    let request = fixture("request_text.json");
    let mut stream = begin_response_stream(&request)
        .unwrap()
        .with_allowed_tools(Some(HashSet::from(["alpha".to_string()])));
    let mut events = event_list(&stream.push(&fixture("stream_parallel_tools.sse")));
    events.extend(event_list(&stream.finish()));
    let completed = find(&events, "response.completed");
    let output = completed["response"]["output"].as_array().unwrap();
    assert_eq!(output.len(), 1);
    assert_eq!(output[0]["name"], "alpha");
    // The dropped call must not leak as a delta item either.
    assert!(!events
        .iter()
        .any(|(_, event)| { event["item"].get("name").and_then(|v| v.as_str()) == Some("beta") }));
}

#[test]
fn declared_tool_filter_with_empty_set_drops_every_call() {
    use std::collections::HashSet;
    let request = fixture("request_text.json");
    let mut stream = begin_response_stream(&request)
        .unwrap()
        .with_allowed_tools(Some(HashSet::new()));
    let mut events = event_list(&stream.push(&fixture("stream_parallel_tools.sse")));
    events.extend(event_list(&stream.finish()));
    let completed = find(&events, "response.completed");
    assert!(completed["response"]["output"]
        .as_array()
        .unwrap()
        .is_empty());
}

#[test]
fn stream_crlf_frames_are_parsed() {
    let sse = String::from_utf8(fixture("stream_text.sse")).unwrap();
    // Git may check the fixture out with CRLF on Windows; normalize first so
    // the test exercises exactly one CR before every LF.
    let crlf = sse.replace("\r\n", "\n").replace('\n', "\r\n").into_bytes();
    let events = run_stream(&crlf, 5);
    assert_eq!(delta_text(&events, "response.output_text.delta"), "Hello");
    assert_eq!(find(&events, "response.output_text.done")["text"], "Hello");
}

#[test]
fn stream_json_completion_fallback_is_synthesized() {
    let request = fixture("request_text.json");
    let mut stream = begin_response_stream(&request).unwrap();
    let frames = stream.push_json_completion(&fixture("chat_text.json"));
    let events = event_list(&frames);
    assert_eq!(
        names(&events),
        vec![
            "response.created",
            "response.in_progress",
            "response.output_item.added",
            "response.content_part.added",
            "response.output_text.delta",
            "response.output_text.done",
            "response.content_part.done",
            "response.output_item.done",
            "response.completed",
        ]
    );
    assert_eq!(
        find(&events, "response.output_text.done")["text"],
        "Hello, world!"
    );
    let completed = find(&events, "response.completed");
    assert_eq!(
        completed["response"]["output"][0]["content"][0]["text"],
        "Hello, world!"
    );
    assert_eq!(completed["response"]["usage"]["output_tokens"], 3);
}

#[test]
fn inverse_incomplete_without_content_is_length_not_error() {
    let body = json!({
        "status": "incomplete",
        "incomplete_details": {"reason": "max_output_tokens"},
        "output": []
    });
    let outcome =
        rr_responses::translate_responses_response(&serde_json::to_vec(&body).unwrap(), Some("m"))
            .unwrap();
    let ChatCompletionOutcome::Completion(completion) = outcome else {
        panic!("expected completion");
    };
    assert_eq!(completion["choices"][0]["finish_reason"], "length");
}

#[test]
fn stream_multibyte_text_survives_byte_split_frames() {
    let raw = concat!(
        "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"При\"}}]}\n\n",
        "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"вет\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n"
    );
    let request = fixture("request_text.json");
    let mut stream = begin_response_stream(&request).unwrap();
    let mut events = Vec::new();
    for byte in raw.as_bytes() {
        events.extend(stream.push(&[*byte]));
    }
    events.extend(stream.finish());
    let parsed: Vec<(String, Value)> = events
        .iter()
        .filter_map(|frame| parse_event_frame(frame))
        .collect();
    assert_eq!(delta_text(&parsed, "response.output_text.delta"), "Привет");
    let done = find(&parsed, "response.output_text.done");
    assert_eq!(done["text"], "Привет");
    let completed = find(&parsed, "response.completed");
    assert_eq!(
        completed["response"]["output"][0]["content"][0]["text"],
        "Привет"
    );
}

#[test]
fn stream_error_after_content_keeps_partial_output() {
    let raw = concat!(
        "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"}}]}\n\n",
        "data: {\"error\":{\"message\":\"late\",\"type\":\"server_error\",\"code\":\"server_error\"}}\n\n"
    );
    let request = fixture("request_text.json");
    let mut stream = begin_response_stream(&request).unwrap();
    let frames = stream.push(raw.as_bytes());
    let parsed: Vec<(String, Value)> = frames
        .iter()
        .filter_map(|frame| parse_event_frame(frame))
        .collect();
    assert_eq!(delta_text(&parsed, "response.output_text.delta"), "partial");
    let failed = find(&parsed, "response.failed");
    assert_eq!(failed["response"]["status"], "failed");
    assert_eq!(
        failed["response"]["output"][0]["content"][0]["text"],
        "partial"
    );
    assert_eq!(failed["response"]["error"]["message"], "late");
    assert!(stream.is_terminal());
}

#[test]
fn stream_garbage_bytes_do_not_panic() {
    let request = fixture("request_text.json");
    let mut stream = begin_response_stream(&request).unwrap();
    let mut frames = stream.push(&[0xff, 0xfe, b'\n', b'\n', b'd', b'a', b't', b'a', b':', b'{']);
    frames.extend(stream.finish());
    assert!(!frames.is_empty());
    assert!(stream.is_terminal());
}
