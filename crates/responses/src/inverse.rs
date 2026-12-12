//! Inverse mapping: Chat Completions -> Responses.
//!
//! The gateway needs this when a chat client is routed to an upstream that
//! speaks only the Responses protocol. It is structural only: provider gate
//! shaping stays in the gateway/transport layers.

use serde_json::{json, Map, Value};

use crate::error::AdapterError;
use crate::ids;
use crate::model::{flatten_text, get_int, get_str};
use crate::response::{ErrorDetail, Usage};

/// Convert a chat-completions request body into a Responses request body.
pub fn chat_request_to_responses(body: &[u8]) -> Result<Value, AdapterError> {
    let value: Value = serde_json::from_slice(body).map_err(AdapterError::json)?;
    let obj = value
        .as_object()
        .ok_or_else(|| AdapterError::invalid("chat request body must be a JSON object"))?;
    let model = get_str(obj, "model")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AdapterError::invalid("field 'model' is required"))?;
    let messages = obj
        .get("messages")
        .and_then(Value::as_array)
        .ok_or_else(|| AdapterError::invalid("field 'messages' is required"))?;

    let mut input: Vec<Value> = Vec::new();
    let mut pending_call_id: Option<String> = None;
    let mut call_gen_count = 0usize;
    for (index, message) in messages.iter().enumerate() {
        let Some(msg) = message.as_object() else {
            return Err(AdapterError::invalid(format!(
                "messages[{index}] must be an object"
            )));
        };
        let role = get_str(msg, "role").unwrap_or("user");
        if role == "tool" {
            let text = flatten_text(msg.get("content").unwrap_or(&Value::Null));
            let mut call_id = match get_str(msg, "tool_call_id").filter(|s| !s.is_empty()) {
                Some(id) => id.to_string(),
                None => pending_call_id.clone().unwrap_or_default(),
            };
            if call_id.is_empty() {
                // Go synthesizes a matching function_call before a lone
                // tool result, keyed by the current input length.
                call_id = format!("call_gen_{}", input.len());
                let name = get_str(msg, "name")
                    .filter(|s| !s.is_empty())
                    .unwrap_or("tool");
                input.push(json!({
                    "type": "function_call",
                    "call_id": call_id,
                    "name": name,
                    "arguments": "{}",
                }));
            }
            input.push(json!({
                "type": "function_call_output",
                "call_id": call_id,
                "output": text,
            }));
            continue;
        }

        let content = responses_content(msg.get("content"));
        let tool_calls = msg.get("tool_calls").and_then(Value::as_array);

        if role == "assistant" {
            // Go emits function_call items before the assistant text.
            if let Some(calls) = tool_calls {
                for call in calls {
                    let Some(call_obj) = call.as_object() else {
                        continue;
                    };
                    let function = call_obj.get("function").and_then(Value::as_object);
                    let name = function
                        .and_then(|f| f.get("name"))
                        .and_then(Value::as_str)
                        .unwrap_or("tool");
                    let arguments = function
                        .and_then(|f| f.get("arguments"))
                        .map(stringify_arguments)
                        .unwrap_or_default();
                    let call_id = match call_obj
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                    {
                        Some(id) => id.to_string(),
                        None => {
                            let id = format!("call_gen_{call_gen_count}");
                            call_gen_count += 1;
                            id
                        }
                    };
                    input.push(json!({
                        "type": "function_call",
                        "call_id": call_id,
                        "name": name,
                        "arguments": arguments,
                    }));
                    pending_call_id = Some(call_id);
                }
            }
            if let Some(content) = content {
                input.push(json!({
                    "type": "message",
                    "role": "assistant",
                    "content": content,
                }));
            }
            continue;
        }

        let out_role = match role {
            "system" | "developer" | "user" => role,
            _ => "user",
        };
        if let Some(content) = content {
            input.push(json!({
                "type": "message",
                "role": out_role,
                "content": content,
            }));
        }
    }
    if input.is_empty() {
        input.push(json!({
            "type": "message",
            "role": "user",
            "content": "(empty context)",
        }));
    }

    let mut out = Map::new();
    out.insert("model".into(), Value::String(model.to_string()));
    out.insert("input".into(), Value::Array(input));
    out.insert(
        "stream".into(),
        Value::Bool(obj.get("stream").and_then(Value::as_bool).unwrap_or(false)),
    );

    let max = get_int(obj, "max_completion_tokens")
        .filter(|v| *v > 0)
        .or_else(|| get_int(obj, "max_tokens").filter(|v| *v > 0));
    if let Some(max) = max {
        out.insert("max_output_tokens".into(), json!(max));
    }
    if let Some(t) = obj.get("temperature").and_then(Value::as_f64) {
        out.insert("temperature".into(), json!(t));
    }
    if let Some(p) = obj.get("top_p").and_then(Value::as_f64) {
        out.insert("top_p".into(), json!(p));
    }
    if let Some(tools) = chat_tools_to_responses(obj.get("tools"))? {
        if tools.as_array().map(|a| !a.is_empty()).unwrap_or(false) {
            out.insert("tools".into(), tools);
        }
    }
    if let Some(choice) = chat_tool_choice_to_responses(obj.get("tool_choice")) {
        out.insert("tool_choice".into(), choice);
    }
    if let Some(parallel) = obj.get("parallel_tool_calls").and_then(Value::as_bool) {
        out.insert("parallel_tool_calls".into(), Value::Bool(parallel));
    }
    if let Some(user) = get_str(obj, "user").filter(|s| !s.is_empty()) {
        out.insert("user".into(), Value::String(user.to_string()));
    }
    if let Some(Value::Object(meta)) = obj.get("metadata").filter(|v| v.is_object()) {
        if !meta.is_empty() {
            out.insert("metadata".into(), Value::Object(meta.clone()));
        }
    }
    if let Some(reasoning) = chat_reasoning(obj) {
        out.insert("reasoning".into(), reasoning);
    }
    if let Some(text) = chat_response_format_to_responses(obj.get("response_format")) {
        out.insert("text".into(), text);
    }
    Ok(Value::Object(out))
}

fn responses_content(raw: Option<&Value>) -> Option<Value> {
    match raw {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => {
            if s.trim().is_empty() {
                None
            } else {
                Some(Value::String(s.clone()))
            }
        }
        Some(Value::Array(parts)) => {
            let mut text = String::new();
            let mut non_text: Vec<Value> = Vec::new();
            for part in parts {
                let Some(obj) = part.as_object() else {
                    continue;
                };
                let typ = obj.get("type").and_then(Value::as_str).unwrap_or("text");
                match typ {
                    "text" | "input_text" | "output_text" => {
                        if let Some(t) = obj.get("text").and_then(Value::as_str) {
                            text.push_str(t);
                        }
                    }
                    "image_url" => {
                        let image = obj.get("image_url");
                        let url = image
                            .and_then(|v| v.as_str())
                            .or_else(|| {
                                image
                                    .and_then(Value::as_object)
                                    .and_then(|o| o.get("url"))
                                    .and_then(Value::as_str)
                            })
                            .unwrap_or_default();
                        if !url.is_empty() {
                            non_text.push(json!({
                                "type": "input_image",
                                "image_url": url,
                            }));
                        }
                    }
                    "file" => {
                        if let Some(file) = obj.get("file").and_then(Value::as_object) {
                            let mut item = Map::new();
                            item.insert("type".into(), Value::String("input_file".into()));
                            for key in ["file_data", "file_id", "filename"] {
                                if let Some(value) = file.get(key) {
                                    item.insert(key.to_string(), value.clone());
                                }
                            }
                            non_text.push(Value::Object(item));
                        }
                    }
                    "input_audio" => {
                        if let Some(audio) = obj.get("input_audio") {
                            non_text.push(json!({
                                "type": "input_audio",
                                "input_audio": audio,
                            }));
                        }
                    }
                    _ => {
                        if let Some(t) = obj.get("text").and_then(Value::as_str) {
                            text.push_str(t);
                        }
                    }
                }
            }
            if non_text.is_empty() {
                if text.trim().is_empty() {
                    None
                } else {
                    Some(Value::String(text))
                }
            } else {
                let mut out = Vec::with_capacity(non_text.len() + 1);
                if !text.trim().is_empty() {
                    out.push(json!({"type": "input_text", "text": text}));
                }
                out.extend(non_text);
                Some(Value::Array(out))
            }
        }
        Some(Value::Object(obj)) => {
            if let Some(inner) = obj.get("content") {
                responses_content(Some(inner))
            } else if let Some(text) = obj.get("text").and_then(Value::as_str) {
                if text.trim().is_empty() {
                    None
                } else {
                    Some(Value::String(text.to_string()))
                }
            } else {
                None
            }
        }
        Some(_) => None,
    }
}

fn stringify_arguments(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn chat_tools_to_responses(raw: Option<&Value>) -> Result<Option<Value>, AdapterError> {
    let raw = match raw {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Array(items)) => items,
        Some(_) => return Err(AdapterError::invalid("field 'tools' must be an array")),
    };
    let mut out = Vec::with_capacity(raw.len());
    for (index, tool) in raw.iter().enumerate() {
        let Some(obj) = tool.as_object() else {
            return Err(AdapterError::invalid(format!(
                "tools[{index}] must be an object"
            )));
        };
        let typ = obj
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("function");
        if !typ.is_empty() && typ != "function" {
            out.push(tool.clone());
            continue;
        }
        let function = obj.get("function").and_then(Value::as_object);
        let name = obj
            .get("name")
            .and_then(Value::as_str)
            .or_else(|| function.and_then(|f| f.get("name")).and_then(Value::as_str))
            .map(str::trim)
            .unwrap_or_default();
        if name.is_empty() {
            continue;
        }
        let description = obj
            .get("description")
            .and_then(Value::as_str)
            .or_else(|| {
                function
                    .and_then(|f| f.get("description"))
                    .and_then(Value::as_str)
            })
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(name);
        let parameters = obj
            .get("parameters")
            .or_else(|| function.and_then(|f| f.get("parameters")))
            .map(normalize_parameters)
            .unwrap_or_else(empty_parameters);
        let mut flat = Map::new();
        flat.insert("type".into(), Value::String("function".into()));
        flat.insert("name".into(), Value::String(name.to_string()));
        flat.insert("description".into(), Value::String(description.to_string()));
        flat.insert("parameters".into(), parameters);
        if let Some(strict) = obj
            .get("strict")
            .or_else(|| function.and_then(|f| f.get("strict")))
            .filter(|v| v.is_boolean())
        {
            flat.insert("strict".into(), strict.clone());
        }
        out.push(Value::Object(flat));
    }
    Ok(Some(Value::Array(out)))
}

fn normalize_parameters(raw: &Value) -> Value {
    let mut params = match raw {
        Value::Object(obj) => Value::Object(obj.clone()),
        _ => return empty_parameters(),
    };
    if let Some(obj) = params.as_object_mut() {
        let typ = obj
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if typ.is_empty() {
            obj.insert("type".into(), Value::String("object".into()));
        }
        if (typ.is_empty() || typ == "object") && !obj.contains_key("properties") {
            obj.insert("properties".into(), Value::Object(Map::new()));
        }
    }
    params
}

fn empty_parameters() -> Value {
    json!({"type": "object", "properties": {}})
}

fn chat_tool_choice_to_responses(raw: Option<&Value>) -> Option<Value> {
    let raw = raw.filter(|v| !v.is_null())?;
    match raw {
        Value::String(s) => match s.as_str() {
            "auto" | "none" | "required" => Some(raw.clone()),
            _ => None,
        },
        Value::Object(obj) => {
            let typ = obj.get("type").and_then(Value::as_str).unwrap_or("");
            match typ {
                "auto" => Some(Value::String("auto".into())),
                "function" => {
                    let name = obj
                        .get("name")
                        .and_then(Value::as_str)
                        .or_else(|| {
                            obj.get("function")
                                .and_then(Value::as_object)
                                .and_then(|f| f.get("name"))
                                .and_then(Value::as_str)
                        })
                        .map(str::trim)
                        .filter(|s| !s.is_empty())?;
                    Some(json!({"type": "function", "name": name}))
                }
                "allowed_tools" => Some(raw.clone()),
                _ => None,
            }
        }
        _ => None,
    }
}

fn chat_reasoning(obj: &Map<String, Value>) -> Option<Value> {
    let mut effort = get_str(obj, "reasoning_effort")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut summary: Option<String> = None;
    match obj.get("reasoning") {
        Some(Value::String(s)) if !s.trim().is_empty() => {
            if effort.is_none() {
                effort = Some(s.trim().to_string());
            }
        }
        Some(Value::Object(reasoning)) => {
            if effort.is_none() {
                effort = reasoning
                    .get("effort")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
            }
            summary = reasoning
                .get("summary")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
        }
        _ => {}
    }
    if effort.is_none() && summary.is_none() {
        return None;
    }
    let mut out = Map::new();
    if let Some(effort) = effort {
        out.insert("effort".into(), Value::String(effort));
    }
    if let Some(summary) = summary {
        out.insert("summary".into(), Value::String(summary));
    }
    Some(Value::Object(out))
}

fn chat_response_format_to_responses(raw: Option<&Value>) -> Option<Value> {
    let obj = raw?.as_object()?;
    let typ = obj.get("type").and_then(Value::as_str).unwrap_or("");
    let format = match typ {
        "json_schema" => {
            let schema = obj.get("json_schema").and_then(Value::as_object)?;
            let mut out = Map::new();
            out.insert("type".into(), Value::String("json_schema".into()));
            for key in ["name", "description", "schema", "strict"] {
                if let Some(value) = schema.get(key) {
                    out.insert(key.to_string(), value.clone());
                }
            }
            Value::Object(out)
        }
        "json_object" => json!({"type": "json_object"}),
        "text" => json!({"type": "text"}),
        _ => return None,
    };
    Some(json!({"format": format}))
}

/// Result of mapping a Responses object back to a chat completion.
#[derive(Debug, Clone)]
pub enum ChatCompletionOutcome {
    /// A valid chat.completion body (HTTP 200).
    Completion(Value),
    /// The upstream failed with no usable content; return this status/body.
    Failure { http_status: u16, body: Value },
}

/// Map a whole Responses object (`stream:false` upstream) to a chat
/// completion. Failed/incomplete responses without content become
/// [`ChatCompletionOutcome::Failure`]; content that already exists is mapped
/// to a normal completion so it is never thrown away.
pub fn responses_object_to_chat_completion(
    body: &[u8],
    fallback_model: Option<&str>,
) -> Result<ChatCompletionOutcome, AdapterError> {
    let value: Value = serde_json::from_slice(body).map_err(AdapterError::json)?;
    let obj = value.as_object();
    let response = value.get("response").and_then(Value::as_object).or(obj);
    let status = response.and_then(|o| get_str(o, "status")).unwrap_or("");
    let detail = responses_error_field(&value);
    let output = value
        .get("output")
        .or_else(|| value.get("response").and_then(|r| r.get("output")))
        .and_then(Value::as_array);

    let mut text = String::new();
    let mut refusal = String::new();
    let mut tool_calls: Vec<Value> = Vec::new();
    if let Some(items) = output {
        for item in items {
            let Some(item_obj) = item.as_object() else {
                continue;
            };
            match get_str(item_obj, "type").unwrap_or("") {
                "message" => {
                    if let Some(content) = item_obj.get("content").and_then(Value::as_array) {
                        for part in content {
                            let Some(part_obj) = part.as_object() else {
                                continue;
                            };
                            match get_str(part_obj, "type").unwrap_or("") {
                                "output_text" => {
                                    if let Some(t) = get_str(part_obj, "text") {
                                        text.push_str(t);
                                    }
                                }
                                "refusal" => {
                                    if let Some(r) = get_str(part_obj, "refusal") {
                                        refusal.push_str(r);
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                }
                "function_call" => {
                    let call_id = get_str(item_obj, "call_id")
                        .or_else(|| get_str(item_obj, "id"))
                        .unwrap_or_default();
                    let name = get_str(item_obj, "name").unwrap_or("tool");
                    let args = get_str(item_obj, "arguments").unwrap_or_default();
                    tool_calls.push(json!({
                        "id": call_id,
                        "type": "function",
                        "function": {"name": name, "arguments": args},
                    }));
                }
                _ => {}
            }
        }
    }
    let has_content = !text.trim().is_empty() || !tool_calls.is_empty() || !refusal.is_empty();
    if let Some(status_code) = infer_error_status(detail.as_ref(), status) {
        if !has_content {
            let body = detail
                .as_ref()
                .map(ErrorDetail::openai_error_json)
                .unwrap_or_else(|| {
                    json!({"error": {
                        "message": format!("responses status: {status}"),
                        "type": "server_error",
                        "code": "upstream_error",
                    }})
                });
            return Ok(ChatCompletionOutcome::Failure {
                http_status: status_code,
                body,
            });
        }
    }

    let id = response
        .and_then(|o| get_str(o, "id"))
        .filter(|s| !s.is_empty())
        .unwrap_or_default();
    let id = if id.is_empty() {
        ids::chat_completion_id()
    } else {
        id.to_string()
    };
    let created = response
        .and_then(|o| get_int(o, "created_at"))
        .filter(|v| *v > 0)
        .unwrap_or_else(ids::now_unix);
    let model = response
        .and_then(|o| get_str(o, "model"))
        .filter(|s| !s.is_empty())
        .or(fallback_model)
        .unwrap_or_default();

    let failed = status == "failed"
        || (detail.is_some() && infer_error_status(detail.as_ref(), status).is_some());
    let finish_reason = if failed {
        "error"
    } else if !tool_calls.is_empty() {
        "tool_calls"
    } else if status == "incomplete" {
        match value
            .pointer("/incomplete_details/reason")
            .or_else(|| value.pointer("/response/incomplete_details/reason"))
            .and_then(Value::as_str)
        {
            Some("content_filter") => "content_filter",
            _ => "length",
        }
    } else {
        "stop"
    };

    let mut message = Map::new();
    message.insert("role".into(), Value::String("assistant".into()));
    if !text.is_empty() {
        message.insert("content".into(), Value::String(text));
    } else if tool_calls.is_empty() {
        message.insert("content".into(), Value::String(String::new()));
    } else {
        message.insert("content".into(), Value::Null);
    }
    if !refusal.is_empty() {
        message.insert("refusal".into(), Value::String(refusal));
    }
    if !tool_calls.is_empty() {
        message.insert("tool_calls".into(), Value::Array(tool_calls));
    }

    let mut completion = Map::new();
    completion.insert("id".into(), Value::String(id));
    completion.insert("object".into(), Value::String("chat.completion".into()));
    completion.insert("created".into(), json!(created));
    completion.insert("model".into(), Value::String(model.to_string()));
    completion.insert(
        "choices".into(),
        json!([{
            "index": 0,
            "message": Value::Object(message),
            "finish_reason": finish_reason,
        }]),
    );
    let usage_src = value.get("response").unwrap_or(&value);
    if let Some(usage) = Usage::from_responses_body(usage_src) {
        completion.insert("usage".into(), usage.to_chat_json());
    }
    Ok(ChatCompletionOutcome::Completion(Value::Object(completion)))
}

/// Infer an HTTP status from a Responses error object plus top-level status.
/// `None` means "success / no error mapping".
pub fn infer_error_status(detail: Option<&ErrorDetail>, status: &str) -> Option<u16> {
    if let Some(detail) = detail {
        let hay = format!("{} {} {}", detail.code, detail.kind, detail.message).to_lowercase();
        // Account gate outranks everything: terminal, never retried.
        if hay.contains("freetier")
            || hay.contains("free_tier")
            || hay.contains("free tier")
            || hay.contains("account_benefits_restricted")
            || hay.contains("account gate")
            || hay.contains("billing")
        {
            return Some(403);
        }
        if hay.contains("region") {
            return Some(403);
        }
        if detail.code.eq_ignore_ascii_case("rate_limit")
            || detail.code.eq_ignore_ascii_case("rate_limit_error")
            || detail.kind.eq_ignore_ascii_case("rate_limit_error")
            || hay.contains("rate limit")
            || hay.contains("rate_limit")
            || hay.contains("quota")
            || hay.contains("too many requests")
        {
            return Some(429);
        }
        if detail.code == "408"
            || detail.code == "524"
            || hay.contains("timeout")
            || hay.contains("gateway timeout")
        {
            return Some(504);
        }
        for code in ["500", "502", "503", "504"] {
            if detail.code == code {
                return code.parse().ok();
            }
        }
        if detail.kind == "server_error"
            || detail.kind == "internal_server_error"
            || detail.code == "internal_error"
            || detail.code == "server_error"
            || hay.contains("internal server error")
            || hay.contains("internal error")
        {
            return Some(500);
        }
        if !detail.is_empty() {
            return Some(500);
        }
    }
    // `incomplete` is a normal terminal Responses status (max tokens or
    // content filter); it maps to a chat finish_reason, not an HTTP error.
    if status == "failed" {
        return Some(500);
    }
    None
}

fn responses_error_field(value: &Value) -> Option<ErrorDetail> {
    if let Some(err) = value.get("error").filter(|v| !v.is_null()) {
        return ErrorDetail::from_value(err);
    }
    if let Some(err) = value
        .get("response")
        .and_then(|r| r.get("error"))
        .filter(|v| !v.is_null())
    {
        return ErrorDetail::from_value(err);
    }
    if value.get("type").and_then(Value::as_str) == Some("error") {
        return ErrorDetail::from_value(value);
    }
    None
}

/// Read an integer token counter from a Responses Usage object. Kept public
/// for gateway accounting.
pub fn usage_from_responses(value: &Value) -> Option<Usage> {
    Usage::from_responses_body(value)
}
