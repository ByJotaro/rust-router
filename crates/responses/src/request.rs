//! Responses request -> Chat Completions request.
//!
//! The mapping follows the public OpenAI compatibility rules:
//!
//! * `instructions` becomes one leading `system` message;
//! * string `input` becomes one `user` message;
//! * input messages become chat messages, `function_call` items become
//!   assistant `tool_calls` (consecutive calls share one assistant message),
//!   `function_call_output` items become `tool` messages;
//! * every other item type (including `item_reference`) is read as a message,
//!   the same default branch Go uses; an item with no content is skipped;
//! * `input_file` content parts flatten to prompt text (`file_data`, else
//!   `file_url`) instead of a chat `type:"file"` part upstreams reject;
//! * `previous_response_id` and `store` are echoed on the Response envelope
//!   but never resolved to stored items (stateless, Go semantics);
//! * flat Responses tools become nested chat tools; non-function tools pass
//!   through untouched;
//! * `max_output_tokens` becomes `max_completion_tokens` (or `max_tokens`
//!   by explicit option), and reasoning effort is copied to
//!   `reasoning_effort` plus a `reasoning` object for providers that read
//!   either shape.

use serde_json::{json, Map, Value};

use crate::error::AdapterError;
use crate::model::{flatten_text, ChatRequestOptions, ResponsesRequest};

#[derive(Default)]
struct InputState {
    /// Index of the assistant message that may still receive tool calls.
    append_to: Option<usize>,
    pending_call_id: Option<String>,
    pending_name: Option<String>,
    last_call_id: Option<String>,
}

/// Convert a validated Responses request into a Chat Completions body.
pub fn to_chat(req: &ResponsesRequest, opts: &ChatRequestOptions) -> Result<Value, AdapterError> {
    let mut messages: Vec<Value> = Vec::new();

    if let Some(instr) = req.instructions.as_ref().filter(|v| !v.is_null()) {
        let text = match instr {
            Value::String(s) => s.clone(),
            Value::Array(_) => flatten_text(instr),
            _ => {
                return Err(AdapterError::invalid(
                    "field 'instructions' must be a string or an array of content parts",
                ))
            }
        };
        if !text.trim().is_empty() {
            messages.push(json!({"role": "system", "content": text}));
        }
    }

    let input = req
        .input
        .as_ref()
        .filter(|v| !v.is_null())
        .ok_or_else(|| AdapterError::invalid("field 'input' is required"))?;

    match input {
        Value::String(s) => {
            if s.trim().is_empty() {
                return Err(AdapterError::invalid("field 'input' must not be empty"));
            }
            messages.push(json!({"role": "user", "content": s}));
        }
        Value::Array(items) => {
            let mut state = InputState::default();
            for (index, item) in items.iter().enumerate() {
                push_input_item(&mut messages, &mut state, item, index)?;
            }
        }
        _ => {
            return Err(AdapterError::invalid(
                "field 'input' must be a string or an array of input items",
            ))
        }
    }

    if messages.is_empty() {
        return Err(AdapterError::invalid(
            "field 'input' must contain at least one non-empty message",
        ));
    }

    let model = req
        .model
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AdapterError::invalid("field 'model' is required"))?;

    let mut body = Map::new();
    body.insert("model".into(), Value::String(model.to_string()));
    body.insert("messages".into(), Value::Array(messages));
    body.insert(
        "stream".into(),
        Value::Bool(opts.force_stream || req.stream()),
    );

    if let Some(max) = req.max_output_tokens {
        if max <= 0 {
            return Err(AdapterError::invalid(
                "field 'max_output_tokens' must be positive",
            ));
        }
        body.insert(opts.max_tokens_field.key().into(), json!(max));
    }
    if let Some(t) = req.temperature {
        body.insert("temperature".into(), json!(t));
    }
    if let Some(p) = req.top_p {
        body.insert("top_p".into(), json!(p));
    }
    if let Some(tools) = tools_to_chat(req.tools.as_ref())? {
        if tools.as_array().map(|a| !a.is_empty()).unwrap_or(false) {
            body.insert("tools".into(), tools);
        }
    }
    if let Some(choice) = tool_choice_to_chat(req.tool_choice.as_ref()) {
        body.insert("tool_choice".into(), choice);
    }
    if let Some(parallel) = req.parallel_tool_calls {
        body.insert("parallel_tool_calls".into(), Value::Bool(parallel));
    }
    if let Some(user) = req.user.as_deref().filter(|s| !s.is_empty()) {
        body.insert("user".into(), Value::String(user.to_string()));
    }
    if let Some(Value::Object(meta)) = req.metadata.as_ref() {
        if !meta.is_empty() {
            body.insert("metadata".into(), Value::Object(meta.clone()));
        }
    }
    let (effort, reasoning) = reasoning_to_chat(req.reasoning.as_ref());
    if let Some(effort) = effort {
        body.insert("reasoning_effort".into(), Value::String(effort));
    }
    if let Some(reasoning) = reasoning {
        body.insert("reasoning".into(), reasoning);
    }

    Ok(Value::Object(body))
}

fn push_input_item(
    messages: &mut Vec<Value>,
    state: &mut InputState,
    item: &Value,
    index: usize,
) -> Result<(), AdapterError> {
    let obj = match item {
        Value::Object(obj) => obj,
        _ => {
            return Err(AdapterError::invalid(format!(
                "input[{index}] must be an object"
            )))
        }
    };
    let typ = obj.get("type").and_then(Value::as_str).unwrap_or("");
    match typ {
        "function_call" => push_function_call_item(messages, state, obj, index),
        "function_call_output" => push_function_call_output_item(messages, state, obj, index),
        "reasoning" => Ok(()),
        // Everything else is read as a message, exactly like Go's default
        // branch: `message`, the easy-input shape, `item_reference` and
        // forward-compatible item types. An `item_reference` carries no
        // content on a stateless gateway, so the empty-content guard in
        // `push_message_item` skips it instead of failing the turn.
        _ => push_message_item(messages, state, obj, index),
    }
}

fn push_message_item(
    messages: &mut Vec<Value>,
    state: &mut InputState,
    obj: &Map<String, Value>,
    index: usize,
) -> Result<(), AdapterError> {
    let raw_role = obj.get("role").and_then(Value::as_str).unwrap_or("user");
    let role = match raw_role {
        "assistant" => "assistant",
        "tool" | "function" => "tool",
        "system" | "developer" => "system",
        "user" => "user",
        _ => "user",
    };

    if role == "tool" {
        let text = output_text(obj.get("content"));
        let call_id = obj
            .get("tool_call_id")
            .or_else(|| obj.get("call_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| state.pending_call_id.clone())
            .or_else(|| state.last_call_id.clone())
            .unwrap_or_else(|| format!("call_in_{index}"));
        ensure_call_for_output(messages, state, &call_id, obj, index);
        messages.push(json!({
            "role": "tool",
            "content": text,
            "tool_call_id": call_id,
        }));
        state.append_to = None;
        state.pending_call_id = None;
        state.pending_name = None;
        return Ok(());
    }

    let content = chat_content(obj.get("content"));
    let Some(content) = content else {
        // Assistant messages may legally carry no content (tool-call turns);
        // an empty user/system message is not an upstream turn, so skip it.
        return Ok(());
    };

    if role == "assistant" {
        if let Some(idx) = state.append_to {
            if let Some(existing) = messages.get_mut(idx) {
                if existing.get("role").and_then(Value::as_str) == Some("assistant") {
                    merge_assistant_content(existing, content);
                    return Ok(());
                }
            }
        }
        let msg = json!({"role": "assistant", "content": content});
        messages.push(msg);
        state.append_to = Some(messages.len() - 1);
        return Ok(());
    }

    messages.push(json!({"role": role, "content": content}));
    state.append_to = None;
    Ok(())
}

fn merge_assistant_content(message: &mut Value, content: Value) {
    if let Some(obj) = message.as_object_mut() {
        match (obj.get_mut("content"), content) {
            (Some(Value::Null), content) => {
                obj.insert("content".into(), content);
            }
            (Some(Value::String(existing)), Value::String(new_text)) => {
                if existing.is_empty() {
                    *existing = new_text;
                } else if !new_text.is_empty() {
                    existing.push('\n');
                    existing.push_str(&new_text);
                }
            }
            (Some(Value::String(existing)), Value::Array(parts)) => {
                let mut out = Vec::with_capacity(parts.len() + 1);
                if !existing.is_empty() {
                    out.push(json!({"type": "text", "text": existing.clone()}));
                }
                out.extend(parts);
                obj.insert("content".into(), Value::Array(out));
            }
            (Some(Value::Array(existing)), Value::String(new_text)) => {
                if !new_text.is_empty() {
                    existing.push(json!({"type": "text", "text": new_text}));
                }
            }
            (Some(Value::Array(existing)), Value::Array(mut parts)) => {
                existing.append(&mut parts);
            }
            (Some(existing), content) => {
                *existing = content;
            }
            (None, content) => {
                obj.insert("content".into(), content);
            }
        }
    }
}

fn push_function_call_item(
    messages: &mut Vec<Value>,
    state: &mut InputState,
    obj: &Map<String, Value>,
    index: usize,
) -> Result<(), AdapterError> {
    let name = obj
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("tool")
        .to_string();
    let call_id = obj
        .get("call_id")
        .or_else(|| obj.get("id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| format!("call_in_{index}"));
    let arguments = arguments_text(obj.get("arguments"));

    let tool_call = json!({
        "id": call_id,
        "type": "function",
        "function": {"name": name, "arguments": arguments},
    });

    let attach_at = state
        .append_to
        .filter(|idx| {
            messages
                .get(*idx)
                .and_then(|m| m.get("role"))
                .and_then(Value::as_str)
                == Some("assistant")
        })
        .unwrap_or_else(|| {
            messages.push(json!({"role": "assistant", "content": null, "tool_calls": []}));
            messages.len() - 1
        });

    if let Some(message) = messages.get_mut(attach_at) {
        if let Some(obj) = message.as_object_mut() {
            if !obj.contains_key("content") {
                obj.insert("content".into(), Value::Null);
            }
            let calls = obj
                .entry("tool_calls")
                .or_insert_with(|| Value::Array(Vec::new()));
            if let Some(list) = calls.as_array_mut() {
                list.push(tool_call);
            } else {
                *calls = json!([tool_call]);
            }
        }
    }
    state.append_to = Some(attach_at);

    state.pending_call_id = Some(call_id.clone());
    state.pending_name = Some(name);
    state.last_call_id = Some(call_id);
    Ok(())
}

fn push_function_call_output_item(
    messages: &mut Vec<Value>,
    state: &mut InputState,
    obj: &Map<String, Value>,
    index: usize,
) -> Result<(), AdapterError> {
    let call_id = obj
        .get("call_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| state.pending_call_id.clone())
        .or_else(|| state.last_call_id.clone())
        .unwrap_or_else(|| format!("call_in_{index}"));
    ensure_call_for_output(messages, state, &call_id, obj, index);
    messages.push(json!({
        "role": "tool",
        "content": output_text(obj.get("output")),
        "tool_call_id": call_id,
    }));
    state.append_to = None;
    state.pending_call_id = None;
    state.pending_name = None;
    Ok(())
}

/// A tool result must follow an assistant tool call in chat completions.
/// When the client omitted the call (omp does), synthesize the matching call
/// item instead of producing an invalid message sequence.
fn ensure_call_for_output(
    messages: &mut Vec<Value>,
    state: &mut InputState,
    call_id: &str,
    obj: &Map<String, Value>,
    _index: usize,
) {
    let pending_matches = state.pending_call_id.as_deref() == Some(call_id)
        || state.last_call_id.as_deref() == Some(call_id);
    if pending_matches || has_tool_call(messages, call_id) {
        return;
    }
    let name = obj
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("tool");
    let msg = json!({
        "role": "assistant",
        "content": null,
        "tool_calls": [{
            "id": call_id,
            "type": "function",
            "function": {"name": name, "arguments": "{}"},
        }],
    });
    messages.push(msg);
    state.last_call_id = Some(call_id.to_string());
}

fn has_tool_call(messages: &[Value], call_id: &str) -> bool {
    messages.iter().any(|message| {
        message
            .get("tool_calls")
            .and_then(Value::as_array)
            .map(|calls| {
                calls
                    .iter()
                    .any(|call| call.get("id").and_then(Value::as_str) == Some(call_id))
            })
            .unwrap_or(false)
    })
}

fn arguments_text(raw: Option<&Value>) -> String {
    match raw {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Null) | None => String::new(),
        Some(other) => other.to_string(),
    }
}

fn output_text(raw: Option<&Value>) -> String {
    match raw {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(_)) => flatten_text(raw.unwrap_or(&Value::Null)),
        Some(Value::Object(obj)) => {
            if obj.contains_key("text") || obj.contains_key("content") {
                flatten_text(&Value::Object(obj.clone()))
            } else {
                Value::Object(obj.clone()).to_string()
            }
        }
        Some(Value::Null) | None => String::new(),
        Some(other) => other.to_string(),
    }
}

/// Map Responses message content (string or parts) to a chat message content.
fn chat_content(raw: Option<&Value>) -> Option<Value> {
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
                let typ = obj.get("type").and_then(Value::as_str).unwrap_or("");
                match typ {
                    "input_text" | "output_text" | "text" => {
                        if let Some(t) = obj.get("text").and_then(Value::as_str) {
                            text.push_str(t);
                        }
                    }
                    "input_image" => {
                        if let Some(url) = obj.get("image_url").and_then(Value::as_str) {
                            if !url.is_empty() {
                                let mut image_url = serde_json::Map::new();
                                image_url.insert("url".into(), Value::String(url.to_string()));
                                if let Some(detail) = obj.get("detail").and_then(Value::as_str) {
                                    if !detail.is_empty() {
                                        image_url
                                            .insert("detail".into(), Value::String(detail.into()));
                                    }
                                }
                                non_text.push(json!({
                                    "type": "image_url",
                                    "image_url": Value::Object(image_url),
                                }));
                            }
                        }
                    }
                    "input_file" => {
                        // Go flattens a file attachment into prompt text
                        // (`responsesItemContent`): inline `file_data`, else
                        // `file_url`. `file_id`/`filename` alone carry no
                        // content and are dropped. Chat `type:"file"` parts
                        // are rejected by upstreams, so never emit one.
                        let inline = obj.get("file_data").and_then(Value::as_str).unwrap_or("");
                        if !inline.is_empty() {
                            text.push_str(inline);
                        } else if let Some(url) = obj
                            .get("file_url")
                            .and_then(Value::as_str)
                            .filter(|u| !u.is_empty())
                        {
                            text.push_str(url);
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
                    out.push(json!({"type": "text", "text": text}));
                }
                out.extend(non_text);
                Some(Value::Array(out))
            }
        }
        Some(Value::Object(obj)) => {
            if let Some(inner) = obj.get("content") {
                chat_content(Some(inner))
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

fn tools_to_chat(raw: Option<&Value>) -> Result<Option<Value>, AdapterError> {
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
            // Unnamed tools can never validate upstream; drop instead of
            // turning the whole turn into a 400.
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
        let mut function_obj = Map::new();
        function_obj.insert("name".into(), Value::String(name.to_string()));
        function_obj.insert("description".into(), Value::String(description.to_string()));
        function_obj.insert("parameters".into(), parameters);
        if let Some(strict) = obj
            .get("strict")
            .or_else(|| function.and_then(|f| f.get("strict")))
            .filter(|v| v.is_boolean())
        {
            function_obj.insert("strict".into(), strict.clone());
        }
        out.push(json!({"type": "function", "function": function_obj}));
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

fn tool_choice_to_chat(raw: Option<&Value>) -> Option<Value> {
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
                    Some(json!({
                        "type": "function",
                        "function": {"name": name},
                    }))
                }
                "allowed_tools" => Some(raw.clone()),
                _ => None,
            }
        }
        _ => None,
    }
}

fn reasoning_to_chat(raw: Option<&Value>) -> (Option<String>, Option<Value>) {
    match raw {
        None | Some(Value::Null) => (None, None),
        Some(Value::String(s)) => {
            if s.trim().is_empty() {
                return (None, None);
            }
            (Some(s.clone()), Some(json!({"effort": s})))
        }
        Some(Value::Object(obj)) => {
            let effort = obj
                .get("effort")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let summary = obj
                .get("summary")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            if effort.is_none() && summary.is_none() {
                return (None, None);
            }
            let mut out = Map::new();
            if let Some(effort) = effort.as_deref() {
                out.insert("effort".into(), Value::String(effort.to_string()));
            }
            if let Some(summary) = summary.as_deref() {
                out.insert("summary".into(), Value::String(summary.to_string()));
            }
            (effort, Some(Value::Object(out)))
        }
        Some(_) => (None, None),
    }
}
