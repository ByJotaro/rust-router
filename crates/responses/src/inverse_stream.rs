//! Inverse streaming: Responses SSE -> Chat Completions SSE.
//!
//! Used when a chat client is routed to a Responses-only upstream. The state
//! machine emits chat-completion chunks as deltas arrive and can also
//! assemble one `chat.completion` object for a non-stream client.

use std::collections::HashMap;

use serde_json::{json, Map, Value};

use crate::ids;
use crate::inverse::infer_error_status;
use crate::response::{ErrorDetail, Usage};

const MAX_FRAME_BUF: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone)]
struct ChatCall {
    index: usize,
    call_id: String,
    name: String,
    args: String,
    sent: usize,
}

/// Responses SSE -> chat-completions transcoder.
pub struct ResponsesToChatStream {
    model: String,
    client_wants_stream: bool,
    chat_id: String,
    created: i64,
    buffer: Vec<u8>,
    text: String,
    calls: Vec<ChatCall>,
    by_item: HashMap<String, usize>,
    last_call: Option<usize>,
    usage: Option<Usage>,
    status: Option<String>,
    failure: Option<ErrorDetail>,
    incomplete_reason: Option<String>,
    role_sent: bool,
    error_emitted: bool,
    terminal: bool,
}

impl ResponsesToChatStream {
    pub fn new(model: impl Into<String>, client_wants_stream: bool) -> Self {
        Self {
            model: model.into(),
            client_wants_stream,
            chat_id: ids::chat_completion_id(),
            created: ids::now_unix(),
            buffer: Vec::new(),
            text: String::new(),
            calls: Vec::new(),
            by_item: HashMap::new(),
            last_call: None,
            usage: None,
            status: None,
            failure: None,
            incomplete_reason: None,
            role_sent: false,
            error_emitted: false,
            terminal: false,
        }
    }

    pub fn push(&mut self, chunk: &[u8]) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        if self.terminal || chunk.is_empty() {
            return out;
        }
        self.buffer.extend_from_slice(chunk);
        while let Some((start, sep_len)) = frame_boundary(&self.buffer) {
            let frame = self.buffer[..start].to_vec();
            self.buffer.drain(..start + sep_len);
            out.extend(self.handle_frame(&frame));
            if self.terminal {
                self.buffer.clear();
                return out;
            }
        }
        if self.buffer.len() > MAX_FRAME_BUF {
            self.buffer.clear();
            self.fail(ErrorDetail::new(
                "upstream_error",
                "server_error",
                "upstream SSE frame exceeded the 16MB adapter limit",
            ));
            out.extend(self.finish());
        }
        out
    }

    /// Flush the trailer and emit the chat terminal chunk / `[DONE]`.
    pub fn finish(&mut self) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        if self.terminal {
            return out;
        }
        if !self.buffer.is_empty() {
            let frame = std::mem::take(&mut self.buffer);
            out.extend(self.handle_frame(&frame));
        }
        if !self.client_wants_stream {
            self.terminal = true;
            return out;
        }
        if self.failure.is_some() {
            if !self.error_emitted {
                out.extend(self.emit_error());
            }
            out.push(b"data: [DONE]\n\n".to_vec());
            self.terminal = true;
            return out;
        }
        let finish = self.finish_reason();
        let mut chunk = Map::new();
        chunk.insert("id".into(), Value::String(self.chat_id.clone()));
        chunk.insert(
            "object".into(),
            Value::String("chat.completion.chunk".into()),
        );
        chunk.insert("created".into(), json!(self.created));
        chunk.insert("model".into(), Value::String(self.model.clone()));
        chunk.insert(
            "choices".into(),
            json!([{
                "index": 0,
                "delta": {},
                "finish_reason": finish,
            }]),
        );
        if let Some(usage) = self.usage {
            chunk.insert("usage".into(), usage.to_chat_json());
        }
        out.push(data_frame(&Value::Object(chunk)));
        out.push(b"data: [DONE]\n\n".to_vec());
        self.terminal = true;
        out
    }

    /// Assemble one `chat.completion` for a non-stream client.
    pub fn completion(&self) -> Value {
        let mut message = Map::new();
        message.insert("role".into(), Value::String("assistant".into()));
        if self.calls.is_empty() {
            message.insert("content".into(), Value::String(self.text.clone()));
        } else {
            if !self.text.is_empty() {
                message.insert("content".into(), Value::String(self.text.clone()));
            } else {
                message.insert("content".into(), Value::Null);
            }
            let calls: Vec<Value> = self
                .calls
                .iter()
                .map(|call| {
                    json!({
                        "id": call.call_id,
                        "type": "function",
                        "function": {
                            "name": call.name,
                            "arguments": call.args,
                        },
                    })
                })
                .collect();
            message.insert("tool_calls".into(), Value::Array(calls));
        }
        let mut out = Map::new();
        out.insert("id".into(), Value::String(self.chat_id.clone()));
        out.insert("object".into(), Value::String("chat.completion".into()));
        out.insert("created".into(), json!(self.created));
        out.insert("model".into(), Value::String(self.model.clone()));
        out.insert(
            "choices".into(),
            json!([{
                "index": 0,
                "message": Value::Object(message),
                "finish_reason": self.finish_reason(),
            }]),
        );
        if let Some(usage) = self.usage {
            out.insert("usage".into(), usage.to_chat_json());
        }
        Value::Object(out)
    }

    pub fn usage(&self) -> Option<Usage> {
        self.usage
    }

    pub fn finish_reason(&self) -> String {
        if self.failure.is_some() || self.status.as_deref() == Some("failed") {
            return "error".into();
        }
        if !self.calls.is_empty() {
            return "tool_calls".into();
        }
        if self.status.as_deref() == Some("incomplete") {
            let reason = self
                .incomplete_reason
                .clone()
                .unwrap_or_else(|| "max_output_tokens".into());
            return if reason == "content_filter" {
                "content_filter".into()
            } else {
                "length".into()
            };
        }
        "stop".into()
    }

    fn handle_frame(&mut self, frame: &[u8]) -> Vec<Vec<u8>> {
        let mut data: Vec<String> = Vec::new();
        for raw in frame.split(|b| *b == b'\n') {
            let line = raw.strip_suffix(b"\r").unwrap_or(raw);
            if let Some(rest) = line.strip_prefix(b"data:") {
                let rest = rest.strip_prefix(b" ").unwrap_or(rest);
                data.push(String::from_utf8_lossy(rest).into_owned());
            }
        }
        if data.is_empty() {
            return Vec::new();
        }
        let joined = data.join("\n");
        let payload = joined.trim();
        if payload.is_empty() || payload == "[DONE]" {
            return Vec::new();
        }
        let value: Value = match serde_json::from_str(payload) {
            Ok(value) => value,
            Err(_) => return Vec::new(),
        };
        self.handle_event(&value)
    }

    fn handle_event(&mut self, value: &Value) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        if self.terminal {
            return out;
        }
        let typ = value.get("type").and_then(Value::as_str).unwrap_or("");
        match typ {
            "response.output_text.delta" => {
                if let Some(delta) = value.get("delta").and_then(Value::as_str) {
                    if !delta.is_empty() {
                        self.text.push_str(delta);
                        out.extend(self.emit_content(delta));
                    }
                }
            }
            "response.reasoning_summary_text.delta" => {
                if let Some(delta) = value.get("delta").and_then(Value::as_str) {
                    if !delta.is_empty() && self.client_wants_stream {
                        out.push(self.emit_chunk(json!({"reasoning_content": delta})));
                    }
                }
            }
            "response.output_item.added" => {
                if let Some(item) = value.get("item") {
                    if item.get("type").and_then(Value::as_str) == Some("function_call") {
                        out.extend(self.add_call(item));
                    }
                }
            }
            "response.function_call_arguments.delta" => {
                if let Some(delta) = value.get("delta").and_then(Value::as_str) {
                    let position = self
                        .value_item_id(value)
                        .and_then(|id| self.by_item.get(&id).copied())
                        .or(self.last_call);
                    if let Some(position) = position {
                        self.append_args(position, delta, &mut out);
                    }
                }
            }
            "response.function_call_arguments.done" => {
                if let Some(arguments) = value.get("arguments").and_then(Value::as_str) {
                    let position = self
                        .value_item_id(value)
                        .and_then(|id| self.by_item.get(&id).copied())
                        .or(self.last_call);
                    if let Some(position) = position {
                        let before = self.calls[position].args.clone();
                        let mut merged = before;
                        merge_args(&mut merged, arguments);
                        self.calls[position].args = merged;
                        self.emit_args_tail(position, &mut out);
                    }
                }
            }
            "response.output_item.done" => {
                if let Some(item) = value.get("item") {
                    if item.get("type").and_then(Value::as_str) == Some("function_call") {
                        let (position, created) = self.add_or_get_call(item);
                        if created && self.client_wants_stream {
                            out.push(self.open_call_frame(position));
                        }
                        if let Some(arguments) = item.get("arguments").and_then(Value::as_str) {
                            let mut merged = self.calls[position].args.clone();
                            merge_args(&mut merged, arguments);
                            self.calls[position].args = merged;
                        }
                        self.emit_args_tail(position, &mut out);
                    }
                }
            }
            "response.completed" | "response.failed" | "response.incomplete" => {
                self.consume_terminal(value, &mut out);
            }
            "response.error" => {
                if let Some(err) = value.get("response").and_then(|r| r.get("error")) {
                    let detail = ErrorDetail::from_value(err).unwrap_or_else(|| {
                        ErrorDetail::new("server_error", "server_error", "upstream error")
                    });
                    self.fail(detail);
                    out.extend(self.emit_error());
                }
            }
            "error" => {
                let detail = ErrorDetail::from_value(value).unwrap_or_else(|| {
                    ErrorDetail::new("server_error", "server_error", "upstream error")
                });
                self.fail(detail);
                out.extend(self.emit_error());
            }
            _ => {}
        }
        out
    }

    fn consume_terminal(&mut self, value: &Value, out: &mut Vec<Vec<u8>>) {
        let Some(response) = value.get("response") else {
            return;
        };
        if let Some(status) = response.get("status").and_then(Value::as_str) {
            self.status = Some(status.to_string());
        }
        if let Some(usage) = Usage::from_responses_body(response) {
            self.usage = Some(usage);
        }
        if let Some(err) = response.get("error").filter(|v| !v.is_null()) {
            let detail = ErrorDetail::from_value(err).unwrap_or_else(|| {
                ErrorDetail::new("server_error", "server_error", "upstream error")
            });
            self.fail(detail);
        }
        self.incomplete_reason = response
            .pointer("/incomplete_details/reason")
            .and_then(Value::as_str)
            .map(str::to_string);
        if let Some(items) = response.get("output").and_then(Value::as_array) {
            for item in items {
                match item.get("type").and_then(Value::as_str).unwrap_or("") {
                    "message" => {
                        let mut full = String::new();
                        if let Some(content) = item.get("content").and_then(Value::as_array) {
                            for part in content {
                                if let Some(text) = part.get("text").and_then(Value::as_str) {
                                    full.push_str(text);
                                }
                            }
                        }
                        if full.len() > self.text.len() && full.starts_with(&self.text) {
                            let tail = full[self.text.len()..].to_string();
                            self.text.push_str(&tail);
                            out.extend(self.emit_content(&tail));
                        }
                    }
                    "function_call" => {
                        let (position, created) = self.add_or_get_call(item);
                        if created && self.client_wants_stream {
                            out.push(self.open_call_frame(position));
                        }
                        if let Some(arguments) = item.get("arguments").and_then(Value::as_str) {
                            let mut merged = self.calls[position].args.clone();
                            merge_args(&mut merged, arguments);
                            self.calls[position].args = merged;
                        }
                        self.emit_args_tail(position, out);
                    }
                    _ => {}
                }
            }
        }
    }

    fn add_or_get_call(&mut self, item: &Value) -> (usize, bool) {
        let item_id = item
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        if !item_id.is_empty() {
            if let Some(position) = self.by_item.get(&item_id).copied() {
                if self.calls[position].name.is_empty() {
                    self.calls[position].name = item
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or("tool")
                        .to_string();
                }
                if self.calls[position].call_id.is_empty() {
                    self.calls[position].call_id = item
                        .get("call_id")
                        .and_then(Value::as_str)
                        .unwrap_or(&item_id)
                        .to_string();
                }
                return (position, false);
            }
        }
        let position = self.calls.len();
        let index = position;
        let call_id = item
            .get("call_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(ids::call_id);
        let name = item
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or("tool")
            .to_string();
        self.calls.push(ChatCall {
            index,
            call_id,
            name,
            args: String::new(),
            sent: 0,
        });
        if !item_id.is_empty() {
            self.by_item.insert(item_id, position);
        }
        self.last_call = Some(position);
        (position, true)
    }

    fn add_call(&mut self, item: &Value) -> Vec<Vec<u8>> {
        let (position, created) = self.add_or_get_call(item);
        let mut out = Vec::new();
        if created && self.client_wants_stream {
            out.push(self.open_call_frame(position));
        }
        out
    }

    fn open_call_frame(&self, position: usize) -> Vec<u8> {
        let call = &self.calls[position];
        self.emit_chunk(json!({
            "tool_calls": [{
                "index": call.index,
                "id": call.call_id,
                "type": "function",
                "function": {"name": call.name, "arguments": ""},
            }],
        }))
    }

    fn append_args(&mut self, position: usize, fragment: &str, out: &mut Vec<Vec<u8>>) {
        merge_args(&mut self.calls[position].args, fragment);
        self.emit_args_tail(position, out);
    }

    fn emit_args_tail(&mut self, position: usize, out: &mut Vec<Vec<u8>>) {
        if !self.client_wants_stream {
            return;
        }
        let (sent, full, index) = {
            let call = &self.calls[position];
            (call.sent, call.args.clone(), call.index)
        };
        if full.len() > sent {
            let tail = full[sent..].to_string();
            self.calls[position].sent = full.len();
            out.push(self.emit_chunk(
                json!({"tool_calls": [{"index": index, "function": {"arguments": tail}}]}),
            ));
        }
    }

    fn emit_content(&mut self, delta: &str) -> Vec<Vec<u8>> {
        if !self.client_wants_stream {
            return Vec::new();
        }
        let mut payload = Map::new();
        payload.insert("content".into(), Value::String(delta.to_string()));
        if !self.role_sent {
            payload.insert("role".into(), Value::String("assistant".into()));
            self.role_sent = true;
        }
        vec![self.emit_chunk(Value::Object(payload))]
    }

    fn emit_chunk(&self, delta: Value) -> Vec<u8> {
        let mut chunk = Map::new();
        chunk.insert("id".into(), Value::String(self.chat_id.clone()));
        chunk.insert(
            "object".into(),
            Value::String("chat.completion.chunk".into()),
        );
        chunk.insert("created".into(), json!(self.created));
        chunk.insert("model".into(), Value::String(self.model.clone()));
        chunk.insert(
            "choices".into(),
            json!([{
                "index": 0,
                "delta": delta,
                "finish_reason": Value::Null,
            }]),
        );
        data_frame(&Value::Object(chunk))
    }

    fn emit_error(&mut self) -> Vec<Vec<u8>> {
        if !self.client_wants_stream || self.error_emitted {
            return Vec::new();
        }
        self.error_emitted = true;
        let body = self
            .failure
            .as_ref()
            .map(ErrorDetail::openai_error_json)
            .unwrap_or_else(|| {
                json!({"error": {
                    "message": "upstream error",
                    "type": "server_error",
                    "code": "server_error",
                }})
            });
        vec![data_frame(&body)]
    }

    fn fail(&mut self, detail: ErrorDetail) {
        self.status = Some("failed".into());
        if infer_error_status(Some(&detail), "failed").is_some() {
            self.failure = Some(detail);
        }
    }

    fn value_item_id(&self, value: &Value) -> Option<String> {
        value
            .get("item_id")
            .and_then(Value::as_str)
            .map(str::to_string)
    }
}

fn data_frame(value: &Value) -> Vec<u8> {
    let mut out = Vec::with_capacity(value.to_string().len() + 8);
    out.extend_from_slice(b"data: ");
    out.extend_from_slice(value.to_string().as_bytes());
    out.extend_from_slice(b"\n\n");
    out
}

fn merge_args(existing: &mut String, fragment: &str) {
    if fragment.is_empty() {
        return;
    }
    if existing.is_empty() {
        existing.push_str(fragment);
    } else if fragment == existing.as_str() {
    } else if fragment.starts_with(existing.as_str()) {
        *existing = fragment.to_string();
    } else if existing.starts_with(fragment) {
    } else {
        existing.push_str(fragment);
    }
}

fn frame_boundary(buf: &[u8]) -> Option<(usize, usize)> {
    let mut i = 0;
    while i < buf.len() {
        if i + 1 < buf.len() && buf[i] == b'\n' && buf[i + 1] == b'\n' {
            return Some((i, 2));
        }
        if i + 3 < buf.len()
            && buf[i] == b'\r'
            && buf[i + 1] == b'\n'
            && buf[i + 2] == b'\r'
            && buf[i + 3] == b'\n'
        {
            return Some((i, 4));
        }
        i += 1;
    }
    None
}
