//! Chat Completions SSE -> Responses SSE.
//!
//! The mapper is a synchronous state machine so it stays testable without a
//! runtime: feed arbitrary byte chunks, collect complete SSE frames, then
//! call [`ChatToResponsesStream::finish`] at EOF. It owns the event order,
//! accumulated text, tool-call argument assembly, usage and terminal status.
//!
//! Text is never dropped: a chunk that carries both `delta.content` and
//! `finish_reason` is processed content-first, and `finish()` closes with the
//! full accumulated text even if `[DONE]` never arrives.

use std::collections::{HashMap, HashSet};

use serde_json::{json, Value};

use crate::ids;
use crate::model::{get_str, json_int, ResponseContext};
use crate::response::{envelope, function_call_item, message_item, ErrorDetail, Usage};

const MAX_FRAME_BUF: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone)]
struct CallState {
    /// Chat `tool_calls[].index`.
    index: i64,
    item_id: String,
    call_id: String,
    name: String,
    args: String,
    /// Bytes of `args` already emitted as deltas.
    sent: usize,
    added: bool,
    /// The call named an undeclared function; it contributes nothing.
    dropped: bool,
    output_index: usize,
}

#[derive(Debug, Clone, Copy)]
enum Emitted {
    Message,
    Call,
}

/// Streaming Responses transcoder.
pub struct ChatToResponsesStream {
    ctx: ResponseContext,
    seq: u64,
    resp_id: String,
    msg_id: String,
    created_at: i64,
    buffer: Vec<u8>,
    started: bool,
    terminal: bool,
    text: String,
    refusal: String,
    msg_added: bool,
    msg_output_index: usize,
    calls: Vec<CallState>,
    by_tool_index: HashMap<i64, usize>,
    emitted: Vec<Emitted>,
    last_call: Option<usize>,
    finish_reason: Option<String>,
    usage: Option<Usage>,
    /// Client-declared tool names. Calls outside this set are dropped, the
    /// same policy the chat SSE relay applies (Go `responses_in.go:875`).
    allowed_tools: Option<HashSet<String>>,
}

impl ChatToResponsesStream {
    pub fn new(ctx: ResponseContext) -> Self {
        Self {
            ctx,
            seq: 0,
            resp_id: ids::response_id(),
            msg_id: ids::message_id(),
            created_at: ids::now_unix(),
            buffer: Vec::new(),
            started: false,
            terminal: false,
            text: String::new(),
            refusal: String::new(),
            msg_added: false,
            msg_output_index: 0,
            calls: Vec::new(),
            by_tool_index: HashMap::new(),
            emitted: Vec::new(),
            last_call: None,
            finish_reason: None,
            usage: None,
            allowed_tools: None,
        }
    }

    /// Drop tool calls whose function name the client did not declare. A
    /// forwarded but undeclared call is an API contract violation; the
    /// gateway never passes it on.
    pub fn with_allowed_tools(mut self, allowed: Option<HashSet<String>>) -> Self {
        self.allowed_tools = allowed;
        self
    }

    pub fn response_id(&self) -> &str {
        &self.resp_id
    }

    pub fn usage(&self) -> Option<Usage> {
        self.usage
    }

    pub fn is_terminal(&self) -> bool {
        self.terminal
    }

    /// Emit `response.created` and `response.in_progress`. Idempotent.
    pub fn start(&mut self) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        if self.started || self.terminal {
            return out;
        }
        self.started = true;
        let base = envelope(
            &self.ctx,
            &self.resp_id,
            self.created_at,
            "in_progress",
            Vec::new(),
            None,
            None,
            None,
        );
        out.push(self.emit("response.created", json!({"response": base})));
        out.push(self.emit("response.in_progress", json!({"response": base})));
        out
    }

    /// Feed an arbitrary upstream byte chunk; returns complete SSE frames.
    pub fn push(&mut self, chunk: &[u8]) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        if self.terminal || chunk.is_empty() {
            return out;
        }
        out.extend(self.start());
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
            out.extend(self.fail(ErrorDetail::new(
                "upstream_error",
                "server_error",
                "upstream SSE frame exceeded the 16MB adapter limit",
            )));
        }
        out
    }

    /// Feed a whole non-SSE `chat.completion` body (the upstream ignored
    /// `stream:true`). Emits a synthesized event sequence and terminates.
    pub fn push_json_completion(&mut self, body: &[u8]) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        if self.terminal {
            return out;
        }
        out.extend(self.start());
        let value: Value = match serde_json::from_slice(body) {
            Ok(value) => value,
            Err(err) => {
                out.extend(self.fail(ErrorDetail::new(
                    "upstream_error",
                    "server_error",
                    format!("upstream returned invalid JSON: {err}"),
                )));
                return out;
            }
        };
        if let Some(usage) = value.get("usage").and_then(Usage::from_chat_usage) {
            self.usage = Some(usage);
        }
        if let Some(err) = value.get("error").filter(|v| !v.is_null()) {
            let detail = ErrorDetail::from_value(err).unwrap_or_else(|| {
                ErrorDetail::new("server_error", "server_error", "upstream error")
            });
            out.extend(self.fail(detail));
            return out;
        }
        if let Some(choice) = value
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|c| c.first())
        {
            let message = choice
                .get("message")
                .or_else(|| choice.get("delta"))
                .cloned()
                .unwrap_or(Value::Null);
            out.extend(self.consume_message(&message));
            if let Some(reason) = choice
                .get("finish_reason")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                self.finish_reason = Some(reason.to_string());
            }
        }
        out.extend(self.finish());
        out
    }

    /// Close the stream: flush the trailing frame, finish open items and emit
    /// the terminal event. Idempotent.
    pub fn finish(&mut self) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        if self.terminal {
            return out;
        }
        if !self.buffer.is_empty() {
            let frame = std::mem::take(&mut self.buffer);
            out.extend(self.handle_frame(&frame));
        }
        if self.terminal {
            return out;
        }
        out.extend(self.start());
        out.extend(self.close());
        out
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
        if payload.is_empty() {
            return Vec::new();
        }
        if payload == "[DONE]" {
            return Vec::new();
        }
        let value: Value = match serde_json::from_str(payload) {
            Ok(value) => value,
            // A malformed frame is not allowed to corrupt the typed events
            // already produced; the next frame can still be valid.
            Err(_) => return Vec::new(),
        };
        self.handle_chat_value(&value)
    }

    fn handle_chat_value(&mut self, value: &Value) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        if self.terminal {
            return out;
        }
        // Go records usage before looking at the error payload, so a failed
        // chunk that still carries usage reports it on response.failed.
        if let Some(usage) = value.get("usage").and_then(Usage::from_chat_usage) {
            self.usage = Some(usage);
        }
        if let Some(err) = value.get("error").filter(|v| !v.is_null()) {
            let detail = ErrorDetail::from_value(err).unwrap_or_else(|| {
                ErrorDetail::new("server_error", "server_error", "upstream error")
            });
            return self.fail(detail);
        }
        if value.get("type").and_then(Value::as_str) == Some("error")
            && value.get("error").is_none()
        {
            let detail = ErrorDetail::from_value(value).unwrap_or_else(|| {
                ErrorDetail::new("server_error", "server_error", "upstream error")
            });
            return self.fail(detail);
        }
        if let Some(choices) = value.get("choices").and_then(Value::as_array) {
            // Responses has no `n`: only the primary choice may contribute.
            let primary = choices
                .iter()
                .find(|choice| choice.get("index").and_then(Value::as_i64).unwrap_or(0) == 0)
                .or_else(|| choices.first());
            if let Some(choice) = primary {
                if let Some(delta) = choice.get("delta").or_else(|| choice.get("message")) {
                    out.extend(self.consume_message(delta));
                }
                if let Some(reason) = choice
                    .get("finish_reason")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    self.finish_reason = Some(reason.to_string());
                }
            }
        }
        out
    }

    fn consume_message(&mut self, message: &Value) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        if let Some(content) = message.get("content") {
            match content {
                Value::String(text) => self.add_text(text, &mut out),
                Value::Array(parts) => {
                    for part in parts {
                        if let Some(text) = part.as_str().map(str::to_string).or_else(|| {
                            part.get("text").and_then(Value::as_str).map(str::to_string)
                        }) {
                            self.add_text(&text, &mut out);
                        }
                    }
                }
                Value::Object(obj) => {
                    if let Some(text) = get_str(obj, "text") {
                        self.add_text(text, &mut out);
                    }
                }
                _ => {}
            }
        }
        let refusal = message
            .get("refusal")
            .and_then(Value::as_str)
            .unwrap_or_default();
        self.add_refusal(refusal, &mut out);
        if let Some(calls) = message.get("tool_calls").and_then(Value::as_array) {
            for call in calls {
                self.handle_tool_call(call, &mut out);
            }
        }
        out
    }

    fn add_text(&mut self, delta: &str, out: &mut Vec<Vec<u8>>) {
        if delta.is_empty() {
            return;
        }
        self.text.push_str(delta);
        if !self.msg_added {
            self.add_message_item(out);
        }
        out.push(self.emit(
            "response.output_text.delta",
            json!({
                "item_id": self.msg_id,
                "output_index": self.msg_output_index,
                "content_index": 0,
                "delta": delta,
            }),
        ));
    }

    fn add_refusal(&mut self, delta: &str, out: &mut Vec<Vec<u8>>) {
        if delta.is_empty() {
            return;
        }
        self.refusal.push_str(delta);
        if !self.msg_added {
            self.add_message_item(out);
        }
        out.push(self.emit(
            "response.output_text.delta",
            json!({
                "item_id": self.msg_id,
                "output_index": self.msg_output_index,
                "content_index": 0,
                "delta": delta,
            }),
        ));
    }

    fn add_message_item(&mut self, out: &mut Vec<Vec<u8>>) {
        self.msg_output_index = self.emitted.len();
        self.emitted.push(Emitted::Message);
        self.msg_added = true;
        out.push(self.emit(
            "response.output_item.added",
            json!({
                "output_index": self.msg_output_index,
                "item": {
                    "id": self.msg_id,
                    "type": "message",
                    "status": "in_progress",
                    "role": "assistant",
                    "content": [],
                },
            }),
        ));
        out.push(self.emit(
            "response.content_part.added",
            json!({
                "item_id": self.msg_id,
                "output_index": self.msg_output_index,
                "content_index": 0,
                "part": {"type": "output_text", "text": "", "annotations": []},
            }),
        ));
    }

    fn handle_tool_call(&mut self, call: &Value, out: &mut Vec<Vec<u8>>) {
        let Some(obj) = call.as_object() else { return };
        let index = obj
            .get("index")
            .and_then(json_int)
            .or_else(|| self.last_call.map(|pos| self.calls[pos].index))
            .unwrap_or(0);
        let position = match self.by_tool_index.get(&index).copied() {
            Some(position) => position,
            None => {
                let position = self.calls.len();
                self.calls.push(CallState {
                    index,
                    item_id: ids::function_call_id(),
                    call_id: String::new(),
                    name: String::new(),
                    args: String::new(),
                    sent: 0,
                    added: false,
                    dropped: false,
                    output_index: 0,
                });
                self.by_tool_index.insert(index, position);
                position
            }
        };

        let function = obj.get("function").and_then(Value::as_object);
        let id_fragment = obj
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let name_fragment = function
            .and_then(|f| f.get("name"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let args_fragment = function
            .and_then(|f| f.get("arguments"))
            .map(arguments_fragment)
            .unwrap_or_default();

        {
            let state = &mut self.calls[position];
            if let Some(id) = id_fragment {
                if state.call_id.is_empty() {
                    state.call_id = id;
                }
            }
            if let Some(fragment) = name_fragment {
                merge_name(&mut state.name, &fragment);
            }
            if !args_fragment.is_empty() {
                merge_args(&mut state.args, &args_fragment);
            }
        }

        // A name may arrive in pieces (`read` then `_file`). Do not emit
        // `response.output_item.added` until arguments arrive or the turn
        // closes; otherwise the client receives a truncated tool name. A
        // name that is not declared yet but is a prefix of a declared name
        // may still be growing, so hold it instead of dropping.
        let name = self.calls[position].name.clone();
        let (name_allowed, name_prefix) = match &self.allowed_tools {
            Some(allowed) => (
                allowed.contains(&name),
                allowed
                    .iter()
                    .any(|candidate| candidate.starts_with(&name) && candidate != &name),
            ),
            // Without a declared set there is nothing to compare against yet:
            // hold the fragment until a name arrives instead of dropping the
            // call just because `id`/`arguments` come first in the delta.
            None => (!name.is_empty(), name.is_empty()),
        };
        if !name_allowed && !name_prefix {
            self.calls[position].dropped = true;
            return;
        }
        if self.calls[position].dropped {
            return;
        }
        let has_args = !self.calls[position].args.is_empty();
        if !self.calls[position].added && name_allowed && has_args {
            self.add_call(position, out);
        } else if self.calls[position].added {
            let (sent, full) = {
                let state = &self.calls[position];
                (state.sent, state.args.clone())
            };
            if full.len() > sent {
                let tail = full[sent..].to_string();
                let item_id = self.calls[position].item_id.clone();
                let output_index = self.calls[position].output_index;
                self.calls[position].sent = full.len();
                out.push(self.emit(
                    "response.function_call_arguments.delta",
                    json!({
                        "item_id": item_id,
                        "output_index": output_index,
                        "delta": tail,
                    }),
                ));
            }
        }
        self.last_call = Some(position);
    }

    fn add_call(&mut self, position: usize, out: &mut Vec<Vec<u8>>) {
        let output_index = self.emitted.len();
        {
            let state = &mut self.calls[position];
            // Go uses one id for both the item and its call id: the chat
            // call id when present, otherwise a generated call_* id.
            if state.call_id.is_empty() {
                state.call_id = ids::call_id();
            }
            state.item_id = state.call_id.clone();
            state.added = true;
            state.output_index = output_index;
        }
        self.emitted.push(Emitted::Call);
        let (item_id, name, buffered) = {
            let state = &self.calls[position];
            (
                state.item_id.clone(),
                if state.name.is_empty() {
                    "tool".to_string()
                } else {
                    state.name.clone()
                },
                state.args.clone(),
            )
        };
        out.push(self.emit(
            "response.output_item.added",
            json!({
                "output_index": output_index,
                "item": {
                    "id": item_id,
                    "type": "function_call",
                    "status": "in_progress",
                    "call_id": item_id,
                    "name": name,
                    "arguments": "",
                },
            }),
        ));
        if !buffered.is_empty() {
            self.calls[position].sent = buffered.len();
            out.push(self.emit(
                "response.function_call_arguments.delta",
                json!({
                    "item_id": item_id,
                    "output_index": output_index,
                    "delta": buffered,
                }),
            ));
        }
    }

    fn close(&mut self) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        let status = match self.finish_reason.as_deref() {
            Some("length") | Some("content_filter") => "incomplete",
            Some("error") => "failed",
            _ => "completed",
        };
        // Go marks output items completed regardless of the envelope status
        // (incomplete/failed lives on the Response object).
        let item_status = "completed";

        // Go also emits a message item for an empty, call-less completion.
        if self.msg_added
            || !self.text.is_empty()
            || !self.refusal.is_empty()
            || self.calls.is_empty()
        {
            if !self.msg_added {
                if self.text.trim().is_empty() && self.refusal.is_empty() {
                    // Go closes a never-started empty message with done events
                    // only (no output_item.added/content_part.added).
                    self.msg_output_index = self.emitted.len();
                    self.emitted.push(Emitted::Message);
                    self.msg_added = true;
                } else {
                    self.add_message_item(&mut out);
                }
            }
            out.push(self.emit(
                "response.output_text.done",
                json!({
                    "item_id": self.msg_id,
                    "output_index": self.msg_output_index,
                    "content_index": 0,
                    "text": self.text,
                }),
            ));
            out.push(self.emit(
                "response.content_part.done",
                json!({
                    "item_id": self.msg_id,
                    "output_index": self.msg_output_index,
                    "content_index": 0,
                    "part": {
                        "type": "output_text",
                        "text": self.text,
                        "annotations": [],
                    },
                }),
            ));
            out.push(self.emit(
                "response.output_item.done",
                json!({
                    "output_index": self.msg_output_index,
                    "item": message_item(
                        &self.msg_id,
                        &self.text,
                        &self.refusal,
                        item_status,
                    ),
                }),
            ));
        }

        for position in 0..self.calls.len() {
            if self.calls[position].dropped {
                continue;
            }
            if let Some(allowed) = &self.allowed_tools {
                if !allowed.contains(&self.calls[position].name) {
                    self.calls[position].dropped = true;
                    continue;
                }
            }
            if !self.calls[position].added {
                if self.calls[position].args.is_empty() {
                    // A tool call without arguments is still a valid call;
                    // clients parse the empty string as malformed, so send
                    // the JSON object the tool handler expects.
                    self.calls[position].args = "{}".to_string();
                }
                self.add_call(position, &mut out);
            }
            let (item_id, call_id, name, args, output_index) = {
                let state = &self.calls[position];
                (
                    state.item_id.clone(),
                    if state.call_id.is_empty() {
                        state.item_id.clone()
                    } else {
                        state.call_id.clone()
                    },
                    if state.name.is_empty() {
                        "tool".to_string()
                    } else {
                        state.name.clone()
                    },
                    state.args.clone(),
                    state.output_index,
                )
            };
            out.push(self.emit(
                "response.function_call_arguments.done",
                json!({
                    "item_id": item_id,
                    "output_index": output_index,
                    "arguments": args,
                }),
            ));
            out.push(self.emit(
                "response.output_item.done",
                json!({
                    "output_index": output_index,
                    "item": function_call_item(
                        &item_id,
                        &call_id,
                        &name,
                        &args,
                        item_status,
                    ),
                }),
            ));
        }

        let output = self.build_output(item_status);
        // Go's stream transcoder reports any incomplete finish (length or
        // content_filter) as max_output_tokens.
        let incomplete = if status == "incomplete" {
            Some(json!({"reason": "max_output_tokens"}))
        } else {
            None
        };
        let error = if status == "failed" {
            Some(ErrorDetail::new(
                "server_error",
                "server_error",
                "upstream error",
            ))
        } else {
            None
        };
        let response = envelope(
            &self.ctx,
            &self.resp_id,
            self.created_at,
            status,
            output,
            self.usage.as_ref(),
            error.as_ref(),
            incomplete,
        );
        let event = match status {
            "incomplete" => "response.incomplete",
            "failed" => "response.failed",
            _ => "response.completed",
        };
        out.push(self.emit(event, json!({"response": response})));
        self.terminal = true;
        out
    }

    fn fail(&mut self, detail: ErrorDetail) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        if self.terminal {
            return out;
        }
        if !self.started {
            out.extend(self.start());
        }
        let item_status = "completed";
        if self.msg_added {
            out.push(self.emit(
                "response.output_text.done",
                json!({
                    "item_id": self.msg_id,
                    "output_index": self.msg_output_index,
                    "content_index": 0,
                    "text": self.text,
                }),
            ));
            out.push(self.emit(
                "response.content_part.done",
                json!({
                    "item_id": self.msg_id,
                    "output_index": self.msg_output_index,
                    "content_index": 0,
                    "part": {
                        "type": "output_text",
                        "text": self.text,
                        "annotations": [],
                    },
                }),
            ));
            let item = message_item(&self.msg_id, &self.text, &self.refusal, item_status);
            out.push(self.emit(
                "response.output_item.done",
                json!({"output_index": self.msg_output_index, "item": item}),
            ));
        }
        for position in 0..self.calls.len() {
            if self.calls[position].dropped || !self.calls[position].added {
                continue;
            }
            let (item_id, call_id, name, args, output_index) = {
                let state = &self.calls[position];
                (
                    state.item_id.clone(),
                    if state.call_id.is_empty() {
                        state.item_id.clone()
                    } else {
                        state.call_id.clone()
                    },
                    if state.name.is_empty() {
                        "tool".to_string()
                    } else {
                        state.name.clone()
                    },
                    state.args.clone(),
                    state.output_index,
                )
            };
            out.push(self.emit(
                "response.output_item.done",
                json!({
                    "output_index": output_index,
                    "item": function_call_item(
                        &item_id,
                        &call_id,
                        &name,
                        &args,
                        item_status,
                    ),
                }),
            ));
        }
        let output = self.build_output(item_status);
        out.push(self.emit(
            "error",
            json!({
                "code": if detail.code.is_empty() { "server_error" } else { detail.code.as_str() },
                "message": if detail.message.is_empty() { "upstream error" } else { detail.message.as_str() },
                "param": Value::Null,
            }),
        ));
        let response = envelope(
            &self.ctx,
            &self.resp_id,
            self.created_at,
            "failed",
            output,
            self.usage.as_ref(),
            Some(&detail),
            None,
        );
        out.push(self.emit("response.failed", json!({"response": response})));
        self.terminal = true;
        out
    }

    fn build_output(&self, status: &str) -> Vec<Value> {
        // Go appends the message item first (when present) and then every
        // function call in creation order, regardless of which stream delta
        // arrived first.
        let mut output = Vec::with_capacity(self.emitted.len());
        if self.msg_added {
            output.push(message_item(
                &self.msg_id,
                &self.text,
                &self.refusal,
                status,
            ));
        }
        for state in &self.calls {
            if !state.added || state.dropped {
                continue;
            }
            let call_id = if state.call_id.is_empty() {
                state.item_id.clone()
            } else {
                state.call_id.clone()
            };
            let name = if state.name.is_empty() {
                "tool"
            } else {
                state.name.as_str()
            };
            output.push(function_call_item(
                &state.item_id,
                &call_id,
                name,
                &state.args,
                status,
            ));
        }
        output
    }

    fn emit(&mut self, kind: &str, mut payload: Value) -> Vec<u8> {
        if let Some(obj) = payload.as_object_mut() {
            obj.insert("type".into(), Value::String(kind.to_string()));
            obj.insert("sequence_number".into(), json!(self.seq));
        }
        self.seq = self.seq.saturating_add(1);
        event_frame(kind, &payload)
    }
}

fn arguments_fragment(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn merge_name(existing: &mut String, fragment: &str) {
    if fragment.is_empty() {
        return;
    }
    if existing.is_empty() {
        existing.push_str(fragment);
    } else if fragment == existing.as_str() {
        // repeated full name
    } else if fragment.starts_with(existing.as_str()) {
        *existing = fragment.to_string();
    } else if existing.starts_with(fragment) {
        // repeated earlier prefix (provider resent the start of the name)
    } else if existing.ends_with(fragment) {
        // repeated suffix
    } else {
        existing.push_str(fragment);
    }
}

fn merge_args(existing: &mut String, fragment: &str) {
    if fragment.is_empty() {
        return;
    }
    if existing.is_empty() {
        existing.push_str(fragment);
    } else if fragment == existing.as_str() {
        // full repeat (done-style frame after deltas)
    } else if fragment.starts_with(existing.as_str()) {
        // full arguments blob superseding the accumulated prefix
        *existing = fragment.to_string();
    } else if existing.starts_with(fragment) {
        // repeated prefix
    } else {
        existing.push_str(fragment);
    }
}

/// Find the earliest complete SSE frame boundary: `(start, separator_len)`.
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

/// Encode one SSE event with an explicit `event:` line.
pub fn event_frame(event: &str, data: &Value) -> Vec<u8> {
    let mut out = Vec::with_capacity(event.len() + 32 + data.to_string().len());
    out.extend_from_slice(b"event: ");
    out.extend_from_slice(event.as_bytes());
    out.extend_from_slice(b"\ndata: ");
    out.extend_from_slice(data.to_string().as_bytes());
    out.extend_from_slice(b"\n\n");
    out
}

/// Parse the event name and data payload from one encoded frame (test helper
/// and gateway observability).
pub fn parse_event_frame(frame: &[u8]) -> Option<(String, Value)> {
    let text = String::from_utf8_lossy(frame);
    let mut event = None;
    let mut data: Vec<String> = Vec::new();
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("event:") {
            event = Some(rest.trim().to_string());
        } else if let Some(rest) = line.strip_prefix("data:") {
            data.push(rest.strip_prefix(' ').unwrap_or(rest).to_string());
        }
    }
    let value = serde_json::from_str(&data.join("\n")).ok()?;
    Some((event.unwrap_or_default(), value))
}
