//! Parsed Responses request and the request fields echoed on responses.
//!
//! Parsing is deliberately shallow: fields the adapter understands are typed,
//! everything else is kept as [`Value`]. Unknown top-level fields are
//! ignored (OpenAI evolves the schema), while semantically unsupported
//! features fail explicitly in [`parse_request`].

use serde::Deserialize;
use serde_json::{json, Value};

use crate::error::AdapterError;

/// The subset of `POST /v1/responses` this adapter consumes.
///
/// `input`, `instructions`, `tools`, `tool_choice`, `reasoning`, `metadata`
/// and `text` stay as JSON because their shapes are unions. Unknown fields
/// are ignored by serde, so a newer OpenAI field never breaks a request.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ResponsesRequest {
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub input: Option<Value>,
    #[serde(default)]
    pub instructions: Option<Value>,
    #[serde(default)]
    pub tools: Option<Value>,
    #[serde(default)]
    pub tool_choice: Option<Value>,
    #[serde(default)]
    pub max_output_tokens: Option<i64>,
    #[serde(default)]
    pub temperature: Option<f64>,
    #[serde(default)]
    pub top_p: Option<f64>,
    #[serde(default)]
    pub stream: Option<bool>,
    #[serde(default)]
    pub store: Option<bool>,
    #[serde(default)]
    pub previous_response_id: Option<String>,
    #[serde(default)]
    pub parallel_tool_calls: Option<bool>,
    #[serde(default)]
    pub metadata: Option<Value>,
    #[serde(default)]
    pub reasoning: Option<Value>,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub text: Option<Value>,
    #[serde(default)]
    pub truncation: Option<String>,
}

impl ResponsesRequest {
    pub fn stream(&self) -> bool {
        self.stream.unwrap_or(false)
    }

    /// Validate the fields this gateway can honour.
    ///
    /// `previous_response_id` and `store` are accepted exactly as Go's gateway
    /// accepts them: chaining is stateless, so the id is echoed for
    /// correlation but never resolved to stored items, and `store` is echoed
    /// without implying retention. Only a request with no usable input is
    /// rejected, matching Go's two messages (`responses_in.go`).
    pub fn validate(&self) -> Result<(), AdapterError> {
        if self
            .model
            .as_deref()
            .map(str::trim)
            .unwrap_or_default()
            .is_empty()
        {
            return Err(AdapterError::invalid("field 'model' is required"));
        }
        if matches!(self.input.as_ref(), None | Some(Value::Null)) {
            let has_previous = self
                .previous_response_id
                .as_deref()
                .map(str::trim)
                .is_some_and(|s| !s.is_empty());
            if has_previous {
                return Err(AdapterError::invalid(
                    "previous_response_id chaining is stateless: send full 'input' each turn",
                ));
            }
            return Err(AdapterError::invalid(
                "field 'input' is required (or 'previous_response_id' with appended input)",
            ));
        }
        Ok(())
    }
}

/// Parse and validate one Responses request body.
pub fn parse_request(body: &[u8]) -> Result<ResponsesRequest, AdapterError> {
    let value: Value = serde_json::from_slice(body).map_err(AdapterError::json)?;
    let req: ResponsesRequest = serde_json::from_value(value)
        .map_err(|err| AdapterError::invalid(format!("invalid Responses request: {err}")))?;
    req.validate()?;
    Ok(req)
}

/// Which chat-completions field carries the output cap.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MaxTokensField {
    /// Modern OpenAI field (`max_completion_tokens`).
    #[default]
    MaxCompletionTokens,
    /// Legacy field (`max_tokens`) for providers that have not caught up.
    MaxTokens,
}

impl MaxTokensField {
    pub fn key(self) -> &'static str {
        match self {
            MaxTokensField::MaxCompletionTokens => "max_completion_tokens",
            MaxTokensField::MaxTokens => "max_tokens",
        }
    }
}

/// Options for the Responses -> chat request direction.
#[derive(Debug, Clone, Copy, Default)]
pub struct ChatRequestOptions {
    /// Always send `stream:true` to the upstream (gated lanes reject false).
    pub force_stream: bool,
    /// Output-cap field name for the chat body.
    pub max_tokens_field: MaxTokensField,
}

/// Request fields echoed on every Response object the adapter builds.
///
/// Kept separate from [`ResponsesRequest`] so the gateway can drop the raw
/// input from memory after conversion while still emitting a spec-shaped
/// envelope.
#[derive(Debug, Clone)]
pub struct ResponseContext {
    pub model: String,
    pub instructions: Value,
    pub tools: Value,
    pub tool_choice: Value,
    pub max_output_tokens: Option<i64>,
    pub temperature: f64,
    pub top_p: f64,
    pub parallel_tool_calls: bool,
    pub store: bool,
    pub reasoning: Value,
    pub metadata: Value,
    pub text: Value,
    pub truncation: String,
    pub user: Value,
    pub previous_response_id: Value,
}

impl ResponseContext {
    pub fn from_request(req: &ResponsesRequest) -> Self {
        Self {
            model: req.model.clone().unwrap_or_default(),
            instructions: echo_instructions(req.instructions.as_ref()),
            tools: echo_tools(req.tools.as_ref()),
            tool_choice: echo_tool_choice(req.tool_choice.as_ref()),
            max_output_tokens: req.max_output_tokens,
            temperature: req.temperature.unwrap_or(1.0),
            top_p: req.top_p.unwrap_or(1.0),
            parallel_tool_calls: req.parallel_tool_calls.unwrap_or(true),
            // Go echoes `store` with an absent value read as `true`
            // (`responsesStoreEcho`), and echoes a supplied
            // `previous_response_id` without resolving it.
            store: req.store.unwrap_or(true),
            reasoning: echo_reasoning(req.reasoning.as_ref()),
            metadata: echo_metadata(req.metadata.as_ref()),
            // Go ignores the request `text`/`truncation`/`user` fields when
            // building the envelope: `text` is always the default text
            // format, `truncation` is always "disabled" and `user` is null.
            text: json!({"format": {"type": "text"}}),
            truncation: "disabled".to_string(),
            user: Value::Null,
            previous_response_id: req
                .previous_response_id
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .map(|s| Value::String(s.to_string()))
                .unwrap_or(Value::Null),
        }
    }
}

/// Render a Responses content value (string, parts array, or message object)
/// as plain text, mirroring Go's `responsesContentToText`.
pub(crate) fn flatten_text(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Array(_) => content_text_and_images(value).0,
        Value::Object(obj) => match obj.get("content") {
            Some(inner) => content_text_and_images(inner).0,
            None => String::new(),
        },
        _ => String::new(),
    }
}

/// Responses item content (string or parts array) as chat text + image parts,
/// mirroring Go's `responsesItemContent`. Non-object array entries are
/// skipped; `input_file` flattens to `file_data` or `file_url`; images become
/// `{"type":"image_url","image_url":{"url":...}}` without a `detail` field.
pub(crate) fn content_text_and_images(raw: &Value) -> (String, Vec<Value>) {
    match raw {
        Value::String(s) => (s.clone(), Vec::new()),
        Value::Array(parts) => {
            let mut text = String::new();
            let mut images = Vec::new();
            for part in parts {
                let Some(obj) = part.as_object() else {
                    continue;
                };
                let typ = obj.get("type").and_then(Value::as_str).unwrap_or("");
                match typ {
                    "input_text" | "output_text" => {
                        if let Some(t) = obj.get("text").and_then(Value::as_str) {
                            text.push_str(t);
                        }
                    }
                    "input_image" => {
                        if let Some(url) = obj
                            .get("image_url")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                        {
                            images.push(json!({
                                "type": "image_url",
                                "image_url": {"url": url},
                            }));
                        }
                    }
                    "input_file" => {
                        if let Some(data) = obj
                            .get("file_data")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                        {
                            text.push_str(data);
                        } else if let Some(url) = obj
                            .get("file_url")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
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
            (text, images)
        }
        _ => (String::new(), Vec::new()),
    }
}

fn echo_instructions(raw: Option<&Value>) -> Value {
    match raw {
        None | Some(Value::Null) => Value::Null,
        Some(Value::String(s)) => Value::String(s.clone()),
        // Go flattens any other shape (an empty result stays "").
        Some(other) => Value::String(flatten_text(other)),
    }
}

fn echo_reasoning(raw: Option<&Value>) -> Value {
    match raw {
        None | Some(Value::Null) => json!({"effort": null, "summary": null}),
        Some(Value::String(s)) => {
            if s.is_empty() {
                json!({"effort": null, "summary": null})
            } else {
                json!({"effort": s, "summary": null})
            }
        }
        Some(Value::Object(obj)) => {
            let effort = obj
                .get("effort")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(|s| Value::String(s.to_string()))
                .unwrap_or(Value::Null);
            let summary = obj
                .get("summary")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(|s| Value::String(s.to_string()))
                .unwrap_or(Value::Null);
            json!({"effort": effort, "summary": summary})
        }
        Some(_) => json!({"effort": null, "summary": null}),
    }
}

fn echo_tools(raw: Option<&Value>) -> Value {
    // Go echoes any valid non-null JSON value verbatim and only defaults an
    // absent/null tools field to an empty array.
    match raw {
        None | Some(Value::Null) => Value::Array(Vec::new()),
        Some(value) => value.clone(),
    }
}

fn echo_tool_choice(raw: Option<&Value>) -> Value {
    match raw {
        None | Some(Value::Null) => Value::String("auto".into()),
        Some(v) => v.clone(),
    }
}

fn echo_metadata(raw: Option<&Value>) -> Value {
    match raw {
        Some(Value::Object(obj)) => Value::Object(obj.clone()),
        _ => Value::Object(Default::default()),
    }
}

/// Read an integer from a JSON number (i64/u64/f64 with integral value).
pub(crate) fn json_int(v: &Value) -> Option<i64> {
    if let Some(i) = v.as_i64() {
        return Some(i);
    }
    if let Some(u) = v.as_u64() {
        return i64::try_from(u).ok();
    }
    v.as_f64().and_then(|f| {
        if f.is_finite() && f >= i64::MIN as f64 && f <= i64::MAX as f64 {
            Some(f as i64)
        } else {
            None
        }
    })
}

pub(crate) fn get_int(obj: &serde_json::Map<String, Value>, key: &str) -> Option<i64> {
    obj.get(key).and_then(json_int)
}

pub(crate) fn get_str<'a>(obj: &'a serde_json::Map<String, Value>, key: &str) -> Option<&'a str> {
    obj.get(key).and_then(Value::as_str)
}
