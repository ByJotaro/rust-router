//! Responses request -> Chat Completions request.
//!
//! The mapping follows the public OpenAI compatibility rules:
//!
//! * `instructions` becomes one leading `system` message;
//! * string `input` becomes one `user` message;
//! * input messages become chat messages, each `function_call` item becomes
//!   its own assistant `tool_calls` message (Go shape), and
//!   `function_call_output` items become `tool` messages carrying the pending
//!   call's name;
//! * every other item type (including `item_reference`) is read as a message,
//!   the same default branch Go uses; an item with no content is skipped;
//! * `input_file` content parts flatten to prompt text (`file_data`, else
//!   `file_url`) instead of a chat `type:"file"` part upstreams reject;
//! * `previous_response_id` and `store` are echoed on the Response envelope
//!   but never resolved to stored items (stateless, Go semantics);
//! * `metadata` and `user` shape only the Response envelope, never the chat
//!   body (Go `responsesInToChat`);
//! * flat Responses tools become nested chat tools; non-function tools pass
//!   through untouched;
//! * `max_output_tokens` becomes `max_completion_tokens` (or `max_tokens`
//!   by explicit option), and reasoning effort is copied to
//!   `reasoning_effort` plus a `reasoning` object for providers that read
//!   either shape.

use serde_json::{json, Map, Value};

use crate::error::AdapterError;
use crate::model::{content_text_and_images, flatten_text, ChatRequestOptions, ResponsesRequest};

#[derive(Default)]
struct InputState {
    pending_call_id: Option<String>,
    pending_name: Option<String>,
}

/// Convert a validated Responses request into a Chat Completions body.
pub fn to_chat(req: &ResponsesRequest, opts: &ChatRequestOptions) -> Result<Value, AdapterError> {
    let mut messages: Vec<Value> = Vec::new();

    if let Some(instr) = req.instructions.as_ref().filter(|v| !v.is_null()) {
        // Go accepts a string or any other shape: non-strings are flattened
        // through `responsesContentToText` (an object reads its `content`),
        // and an unrenderable shape contributes nothing instead of failing.
        let text = match instr {
            Value::String(s) => s.clone(),
            other => flatten_text(other),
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
                // Go decodes into `[]map[string]any`: a JSON `null` element
                // becomes a nil map (empty item → skipped), while any other
                // non-object makes the whole array decode fail.
                if item.is_null() {
                    continue;
                }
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

    // Go validates the trimmed model but forwards the raw string verbatim
    // (`responsesInToChat`), so `" m "` reaches the provider unchanged.
    let model = req
        .model
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| AdapterError::invalid("field 'model' is required"))?;

    let mut body = Map::new();
    body.insert("model".into(), Value::String(model.to_string()));
    body.insert("messages".into(), Value::Array(messages));
    body.insert(
        "stream".into(),
        Value::Bool(opts.force_stream || req.stream()),
    );

    // Go forwards `max_output_tokens` verbatim (pointer non-nil => present);
    // the provider, not the adapter, decides what value is acceptable.
    if let Some(max) = req.max_output_tokens {
        body.insert(opts.max_tokens_field.key().into(), json!(max));
    }
    if let Some(t) = req.temperature {
        body.insert("temperature".into(), json!(t));
    }
    if let Some(p) = req.top_p {
        body.insert("top_p".into(), json!(p));
    }
    // Go inserts `tools` whenever the request carries a non-null value, even
    // an empty array or an unknown non-array shape (passed through verbatim).
    if let Some(tools) = tools_to_chat(req.tools.as_ref())? {
        body.insert("tools".into(), tools);
    }
    if let Some(choice) = tool_choice_to_chat(req.tool_choice.as_ref()) {
        body.insert("tool_choice".into(), choice);
    }
    if let Some(parallel) = req.parallel_tool_calls {
        body.insert("parallel_tool_calls".into(), Value::Bool(parallel));
    }
    // `metadata` and `user` shape the Response envelope only; Go never puts
    // them in the chat body.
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
        // Go's `json.Unmarshal` into `[]map[string]any` rejects the whole
        // array with this exact message; the index is not reported.
        _ => {
            return Err(AdapterError::invalid(
                "field 'input' must be a string or an array of input items",
            ))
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
        _ => push_message_item(messages, state, obj),
    }
}

fn push_message_item(
    messages: &mut Vec<Value>,
    state: &mut InputState,
    obj: &Map<String, Value>,
) -> Result<(), AdapterError> {
    let raw_role = obj.get("role").and_then(Value::as_str).unwrap_or("user");
    let role = match raw_role {
        "assistant" => "assistant",
        "tool" => "tool",
        "system" | "developer" => "system",
        "user" => "user",
        _ => "user",
    };

    if role == "tool" {
        // Go's default branch for a role:"tool" item takes only the pending
        // call id; an item-level tool_call_id/call_id is not consulted, and
        // it never synthesizes a missing assistant call.
        let text = output_text(obj.get("content"));
        let call_id = state.pending_call_id.take().unwrap_or_default();
        messages.push(json!({
            "role": "tool",
            "content": text,
            "tool_call_id": call_id,
        }));
        return Ok(());
    }

    let raw_content = obj.get("content").unwrap_or(&Value::Null);
    let (text, images) = content_text_and_images(raw_content);
    if text.trim().is_empty() && images.is_empty() {
        // Empty user/system messages are not upstream turns; Go skips them.
        return Ok(());
    }

    if images.is_empty() {
        messages.push(json!({"role": role, "content": text}));
    } else {
        let mut parts = Vec::with_capacity(images.len() + 1);
        if !text.trim().is_empty() {
            parts.push(json!({"type": "text", "text": text}));
        }
        parts.extend(images);
        messages.push(json!({"role": role, "content": parts}));
    }
    Ok(())
}

fn push_function_call_item(
    messages: &mut Vec<Value>,
    state: &mut InputState,
    obj: &Map<String, Value>,
    index: usize,
) -> Result<(), AdapterError> {
    let name = match obj.get("name").and_then(Value::as_str) {
        Some(name) if !name.is_empty() => name,
        _ => "tool",
    };
    // Go reads `call_id` as a string first and only then falls back to `id`;
    // a non-string `call_id` (number/null) is treated as absent, not as a
    // reason to skip the `id` fallback.
    let call_id = match obj
        .get("call_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        Some(id) => id.to_string(),
        None => match obj
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            Some(id) => id.to_string(),
            None => format!("call_in_{index}"),
        },
    };
    let arguments = arguments_text(obj.get("arguments"));

    // Go emits one assistant message per function_call item (no merging of
    // consecutive calls) and adds no `content` key at all.
    messages.push(json!({
        "role": "assistant",
        "tool_calls": [{
            "id": call_id,
            "type": "function",
            "function": {"name": name, "arguments": arguments},
        }],
    }));

    state.pending_call_id = Some(call_id);
    state.pending_name = Some(name.to_string());
    Ok(())
}

fn push_function_call_output_item(
    messages: &mut Vec<Value>,
    state: &mut InputState,
    obj: &Map<String, Value>,
    index: usize,
) -> Result<(), AdapterError> {
    let mut call_id = match obj
        .get("call_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        Some(id) => id.to_string(),
        None => state.pending_call_id.clone().unwrap_or_default(),
    };
    if call_id.is_empty() {
        call_id = format!("call_in_{index}");
    }
    let text = output_text(obj.get("output"));
    let mut message = Map::new();
    message.insert("role".into(), Value::String("tool".into()));
    message.insert("content".into(), Value::String(text));
    message.insert("tool_call_id".into(), Value::String(call_id));
    // Go attaches the pending function name to the tool result, then clears
    // the pending call id; it never invents an assistant call for a lone
    // function_call_output item.
    if let Some(name) = state.pending_name.take().filter(|name| !name.is_empty()) {
        message.insert("name".into(), Value::String(name));
    }
    messages.push(Value::Object(message));
    state.pending_call_id = None;
    Ok(())
}

fn arguments_text(raw: Option<&Value>) -> String {
    // Go decodes `arguments` as a string; any other JSON type becomes "".
    match raw {
        Some(Value::String(s)) => s.clone(),
        _ => String::new(),
    }
}

fn output_text(raw: Option<&Value>) -> String {
    match raw {
        Some(Value::String(s)) => s.clone(),
        Some(value) => content_text_and_images(value).0,
        None => String::new(),
    }
}

fn tools_to_chat(raw: Option<&Value>) -> Result<Option<Value>, AdapterError> {
    let raw = match raw {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Array(items)) => items,
        // Go passes an unknown tools shape through verbatim instead of
        // rejecting the turn.
        Some(other) => return Ok(Some(other.clone())),
    };
    // Go decodes into `[]map[string]any`: a JSON null becomes an empty map
    // (and is dropped for having no name), while any other non-object entry
    // fails the decode and Go returns the whole raw value unchanged.
    if raw.iter().any(|tool| !tool.is_object() && !tool.is_null()) {
        return Ok(Some(Value::Array(raw.clone())));
    }
    let mut out = Vec::with_capacity(raw.len());
    for tool in raw {
        let Some(obj) = tool.as_object() else {
            continue;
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
        // Go's `responsesToolsToChat` reads the flat fields first and only
        // falls back to the nested `function.name` when the flat name is
        // missing: description/parameters/strict are flat-only.
        let name = obj
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .or_else(|| function.and_then(|f| f.get("name")).and_then(Value::as_str))
            .unwrap_or("");
        if name.is_empty() {
            // Unnamed tools can never validate upstream; drop instead of
            // turning the whole turn into a 400.
            continue;
        }
        let description = obj
            .get("description")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(name);
        let parameters = obj
            .get("parameters")
            .filter(|value| !value.is_null())
            .cloned()
            .unwrap_or_else(empty_parameters);
        let strict = obj.get("strict").filter(|value| !value.is_null());
        let mut function_obj = Map::new();
        function_obj.insert("name".into(), Value::String(name.to_string()));
        function_obj.insert("description".into(), Value::String(description.to_string()));
        function_obj.insert("parameters".into(), parameters);
        if let Some(strict) = strict {
            function_obj.insert("strict".into(), strict.clone());
        }
        out.push(json!({"type": "function", "function": function_obj}));
    }
    Ok(Some(Value::Array(out)))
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
                // Go only accepts the string forms for auto; an object with
                // type:"auto" is dropped like any other unknown object.
                "function" => {
                    let name = obj
                        .get("name")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())?;
                    Some(json!({
                        "type": "function",
                        "function": {"name": name},
                    }))
                }
                "allowed_tools" => Some(json!({
                    "type": "allowed_tools",
                    "allowed_tools": obj.get("allowed_tools").cloned().unwrap_or(Value::Null),
                })),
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
            if s.is_empty() {
                return (None, None);
            }
            (Some(s.clone()), Some(json!({"effort": s})))
        }
        Some(Value::Object(obj)) => {
            // Go decodes into a struct of strings: a present non-string
            // (non-null) effort/summary fails the decode and Go drops the
            // whole reasoning block instead of partially mapping it.
            let wrong_type = ["effort", "summary"].iter().any(|key| {
                obj.get(*key)
                    .is_some_and(|v| !v.is_string() && !v.is_null())
            });
            if wrong_type {
                return (None, None);
            }
            let effort = obj
                .get("effort")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            // Go always writes `summary` for an object reasoning block, even
            // when the value is absent/empty, and omits `effort` when empty.
            let summary = obj
                .get("summary")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let mut out = Map::new();
            if let Some(effort) = effort.as_deref() {
                out.insert("effort".into(), Value::String(effort.to_string()));
            }
            out.insert("summary".into(), Value::String(summary));
            (effort, Some(Value::Object(out)))
        }
        Some(_) => (None, None),
    }
}
