//! Chat Completions -> Responses non-stream mapping.
//!
//! One `chat.completion` becomes one Response object with the same content
//! surfaced as `output` items, the same tool calls surfaced as
//! `function_call` items, and status mapped from `finish_reason`.

use serde_json::{json, Value};

use crate::error::AdapterError;
use crate::ids;
use crate::model::{get_int, get_str, json_int, ResponseContext};

/// Token usage in Responses terms.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Usage {
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub total_tokens: i64,
    pub cached_tokens: i64,
    pub reasoning_tokens: i64,
}

impl Usage {
    pub fn from_chat_body(body: &Value) -> Option<Self> {
        Self::from_chat_usage(body.get("usage")?)
    }

    pub fn from_chat_usage(usage: &Value) -> Option<Self> {
        if !usage.is_object() {
            return None;
        }
        let input = get_int(usage.as_object()?, "prompt_tokens").unwrap_or(0);
        let output = get_int(usage.as_object()?, "completion_tokens").unwrap_or(0);
        let total = get_int(usage.as_object()?, "total_tokens").unwrap_or(0);
        // Go's Usage unmarshal: flat `cache_read` first, then
        // prompt_tokens_details.cached_tokens (even 0), then Anthropic's
        // cache_read_input_tokens when positive.
        let mut cached = get_int(usage.as_object()?, "cache_read").unwrap_or(0);
        // Go assigns the nested value whenever the details object is present
        // (an object without the key means 0), then lets a positive Anthropic
        // cache_read_input_tokens override it.
        if usage
            .get("prompt_tokens_details")
            .is_some_and(Value::is_object)
        {
            cached = usage
                .pointer("/prompt_tokens_details/cached_tokens")
                .and_then(json_int)
                .unwrap_or(0);
        }
        let anthropic_cached = get_int(usage.as_object()?, "cache_read_input_tokens").unwrap_or(0);
        if anthropic_cached > 0 {
            cached = anthropic_cached;
        }
        let flat_reasoning = get_int(usage.as_object()?, "reasoning_tokens").unwrap_or(0);
        let mut reasoning = flat_reasoning;
        if usage
            .get("completion_tokens_details")
            .is_some_and(Value::is_object)
        {
            reasoning = usage
                .pointer("/completion_tokens_details/reasoning_tokens")
                .and_then(json_int)
                .unwrap_or(0);
        }
        // Go's flat positive reasoning_tokens wins over the details object.
        if flat_reasoning > 0 {
            reasoning = flat_reasoning;
        }
        Some(Self {
            input_tokens: input,
            output_tokens: output,
            total_tokens: total,
            cached_tokens: cached,
            reasoning_tokens: reasoning,
        })
    }

    pub fn from_responses_body(body: &Value) -> Option<Self> {
        Self::from_responses_usage(body.get("usage")?)
    }

    pub fn from_responses_usage(usage: &Value) -> Option<Self> {
        let obj = usage.as_object()?;
        let input = get_int(obj, "input_tokens").unwrap_or(0);
        let output = get_int(obj, "output_tokens").unwrap_or(0);
        let mut total = get_int(obj, "total_tokens").unwrap_or(0);
        if total == 0 {
            total = input.saturating_add(output);
        }
        let cached = usage
            .pointer("/input_tokens_details/cached_tokens")
            .and_then(json_int)
            .unwrap_or(0);
        let reasoning = usage
            .pointer("/output_tokens_details/reasoning_tokens")
            .and_then(json_int)
            .unwrap_or(0);
        Some(Self {
            input_tokens: input,
            output_tokens: output,
            total_tokens: total,
            cached_tokens: cached,
            reasoning_tokens: reasoning,
        })
    }

    pub fn to_responses_json(self) -> Value {
        json!({
            "input_tokens": self.input_tokens,
            "input_tokens_details": {"cached_tokens": self.cached_tokens},
            "output_tokens": self.output_tokens,
            "output_tokens_details": {"reasoning_tokens": self.reasoning_tokens},
            "total_tokens": self.total_tokens,
        })
    }

    pub fn to_chat_json(self) -> Value {
        json!({
            "prompt_tokens": self.input_tokens,
            "completion_tokens": self.output_tokens,
            "total_tokens": self.total_tokens,
            "prompt_tokens_details": {"cached_tokens": self.cached_tokens},
            "completion_tokens_details": {"reasoning_tokens": self.reasoning_tokens},
        })
    }
}

/// One upstream error object, preserving the Responses `code`/`type`/`message`
/// triple so callers can classify it honestly.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ErrorDetail {
    pub code: String,
    pub kind: String,
    pub message: String,
}

impl ErrorDetail {
    pub fn new(
        code: impl Into<String>,
        kind: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code: code.into(),
            kind: kind.into(),
            message: message.into(),
        }
    }

    /// Parse an error object (`{"code","type","message"}`); returns `None`
    /// only when the value is not an object.
    pub fn from_value(value: &Value) -> Option<Self> {
        let obj = value.as_object()?;
        Some(Self {
            code: get_str(obj, "code").unwrap_or_default().to_string(),
            kind: get_str(obj, "type").unwrap_or_default().to_string(),
            message: get_str(obj, "message").unwrap_or_default().to_string(),
        })
    }

    pub fn is_empty(&self) -> bool {
        self.code.is_empty() && self.kind.is_empty() && self.message.is_empty()
    }

    pub fn response_error_json(&self) -> Value {
        json!({
            "code": if self.code.is_empty() { "server_error" } else { self.code.as_str() },
            "message": if self.message.is_empty() { "upstream error" } else { self.message.as_str() },
        })
    }

    pub fn openai_error_json(&self) -> Value {
        json!({
            "error": {
                "message": if self.message.is_empty() { "upstream error" } else { self.message.as_str() },
                "type": if self.kind.is_empty() { "server_error" } else { self.kind.as_str() },
                "code": if self.code.is_empty() { "server_error" } else { self.code.as_str() },
            }
        })
    }
}

/// Build the Response envelope shared by non-stream bodies and SSE events.
#[allow(clippy::too_many_arguments)]
pub(crate) fn envelope(
    ctx: &ResponseContext,
    id: &str,
    created_at: i64,
    status: &str,
    output: Vec<Value>,
    usage: Option<&Usage>,
    error: Option<&ErrorDetail>,
    incomplete: Option<Value>,
) -> Value {
    json!({
        "id": id,
        "object": "response",
        "created_at": created_at,
        "status": status,
        "error": error.map(ErrorDetail::response_error_json).unwrap_or(Value::Null),
        "incomplete_details": incomplete.unwrap_or(Value::Null),
        "instructions": ctx.instructions,
        "max_output_tokens": ctx.max_output_tokens,
        "model": ctx.model,
        "output": output,
        "parallel_tool_calls": ctx.parallel_tool_calls,
        "previous_response_id": ctx.previous_response_id,
        "reasoning": ctx.reasoning,
        "store": ctx.store,
        "temperature": ctx.temperature,
        "text": ctx.text,
        "tool_choice": ctx.tool_choice,
        "tools": ctx.tools,
        "top_p": ctx.top_p,
        "truncation": ctx.truncation,
        "usage": usage.map(|u| u.to_responses_json()).unwrap_or(Value::Null),
        "user": ctx.user,
        "metadata": ctx.metadata,
    })
}

pub(crate) fn message_item(id: &str, text: &str, refusal: &str, status: &str) -> Value {
    let mut content = Vec::new();
    if !text.is_empty() {
        content.push(json!({
            "type": "output_text",
            "text": text,
            "annotations": [],
        }));
    }
    if !refusal.is_empty() {
        content.push(json!({
            "type": "refusal",
            "refusal": refusal,
        }));
    }
    if content.is_empty() {
        content.push(json!({
            "type": "output_text",
            "text": "",
            "annotations": [],
        }));
    }
    json!({
        "id": id,
        "type": "message",
        "status": status,
        "role": "assistant",
        "content": content,
    })
}

pub(crate) fn function_call_item(
    id: &str,
    call_id: &str,
    name: &str,
    arguments: &str,
    status: &str,
) -> Value {
    json!({
        "id": id,
        "type": "function_call",
        "status": status,
        "call_id": call_id,
        "name": name,
        "arguments": arguments,
    })
}

/// Map a whole `chat.completion` JSON body to a Response object.
pub fn chat_completion_to_response(
    body: &[u8],
    ctx: &ResponseContext,
) -> Result<Value, AdapterError> {
    let value: Value = serde_json::from_slice(body).map_err(AdapterError::json)?;
    let obj = value.as_object();

    let created_at = match obj.and_then(|o| get_int(o, "created")) {
        Some(created) if created != 0 => created,
        _ => ids::now_unix(),
    };
    let chat_id = obj.and_then(|o| get_str(o, "id")).unwrap_or_default();
    let response_id = if chat_id.starts_with("resp_") {
        chat_id.to_string()
    } else {
        ids::response_id()
    };
    let model = obj
        .and_then(|o| get_str(o, "model"))
        .filter(|s| !s.is_empty())
        .unwrap_or(&ctx.model)
        .to_string();

    if let Some(err_value) = obj.and_then(|o| o.get("error")).filter(|v| !v.is_null()) {
        let detail = ErrorDetail::from_value(err_value)
            .unwrap_or_else(|| ErrorDetail::new("server_error", "server_error", "upstream error"));
        let mut response = envelope(
            ctx,
            &response_id,
            created_at,
            "failed",
            Vec::new(),
            Usage::from_chat_body(&value).as_ref(),
            Some(&detail),
            None,
        );
        // Go reports the chat body's model on failed responses as well; the
        // request model is only the fallback when the body omits it.
        if let Some(obj) = response.as_object_mut() {
            obj.insert("model".into(), Value::String(model.clone()));
        }
        return Ok(response);
    }

    let choices = obj.and_then(|o| o.get("choices")).and_then(Value::as_array);
    let choice = choices.and_then(|c| c.first());
    let message = choice
        .and_then(|c| c.get("message"))
        .cloned()
        .unwrap_or(Value::Null);
    let (text, refusal) = extract_text(&message);
    let calls = extract_tool_calls(&message);
    // Go leaves a choice-less body as a completed response with empty output.
    let finish_reason = choice
        .and_then(|c| c.get("finish_reason"))
        .and_then(Value::as_str)
        .unwrap_or("stop");

    let mut status = "completed";
    let mut incomplete = None;
    let mut error: Option<ErrorDetail> = None;
    match finish_reason {
        "length" => {
            status = "incomplete";
            incomplete = Some(json!({"reason": "max_output_tokens"}));
        }
        "content_filter" => {
            status = "incomplete";
            incomplete = Some(json!({"reason": "content_filter"}));
        }
        "error" => {
            status = "failed";
            error = Some(ErrorDetail::new(
                "server_error",
                "server_error",
                "upstream error",
            ));
        }
        _ => {}
    }

    let usage = Usage::from_chat_body(&value);
    // Go orders function_call items before the message item and always marks
    // items completed (the envelope carries incomplete/failed status).
    let mut output = calls;
    if !text.trim().is_empty() || !refusal.is_empty() {
        output.push(message_item(
            &ids::message_id(),
            &text,
            &refusal,
            "completed",
        ));
    }

    let mut response = envelope(
        ctx,
        &response_id,
        created_at,
        status,
        output,
        usage.as_ref(),
        error.as_ref(),
        incomplete,
    );
    if let Some(obj) = response.as_object_mut() {
        obj.insert("model".into(), Value::String(model));
    }
    Ok(response)
}

/// Build a failed Response object for a gateway-level error.
pub fn error_response_document(ctx: &ResponseContext, code: &str, message: &str) -> Value {
    let detail = ErrorDetail::new(code, "server_error", message);
    envelope(
        ctx,
        &ids::response_id(),
        ids::now_unix(),
        "failed",
        Vec::new(),
        None,
        Some(&detail),
        None,
    )
}

fn extract_text(message: &Value) -> (String, String) {
    let mut text = String::new();
    let mut refusal = String::new();
    match message.get("content") {
        Some(Value::String(s)) => text.push_str(s),
        Some(Value::Array(parts)) => {
            for part in parts {
                let Some(obj) = part.as_object() else {
                    continue;
                };
                let typ = obj.get("type").and_then(Value::as_str).unwrap_or("text");
                let chunk = obj.get("text").and_then(Value::as_str).unwrap_or_default();
                match typ {
                    "output_text" | "text" => text.push_str(chunk),
                    "refusal" => {
                        if let Some(r) = obj.get("refusal").and_then(Value::as_str) {
                            refusal.push_str(r);
                        } else {
                            refusal.push_str(chunk);
                        }
                    }
                    _ => {
                        if !chunk.is_empty() {
                            text.push_str(chunk);
                        }
                    }
                }
            }
        }
        _ => {}
    }
    if let Some(r) = message.get("refusal").and_then(Value::as_str) {
        if !r.is_empty() {
            if !refusal.is_empty() {
                refusal.push('\n');
            }
            refusal.push_str(r);
        }
    }
    (text, refusal)
}

fn extract_tool_calls(message: &Value) -> Vec<Value> {
    let Some(calls) = message.get("tool_calls").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(calls.len());
    for call in calls {
        let Some(obj) = call.as_object() else {
            continue;
        };
        let function = obj.get("function").and_then(Value::as_object);
        let name = function
            .and_then(|f| f.get("name"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let arguments = match function.and_then(|f| f.get("arguments")) {
            Some(Value::String(s)) => s.clone(),
            _ => String::new(),
        };
        let call_id = obj
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(ids::call_id);
        // Go uses the call id as the function_call item id too.
        out.push(function_call_item(
            &call_id,
            &call_id,
            name,
            &arguments,
            "completed",
        ));
    }
    out
}
