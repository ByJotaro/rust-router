//! SSE passthrough for streaming chat completions.
//!
//! Upstream `data:` payloads are relayed near-verbatim, but the relay owns
//! the turn's semantics so a client never receives a malformed turn:
//!
//! * tool-call fragments are held until the call has a name; argument-first
//!   frames are joined with their later name frame (including id/type),
//! * a call whose arguments never arrived is completed with `{}` before the
//!   finish chunk (clients `JSON.parse("")`),
//! * a terminal chunk that carries content stays in order with the content,
//! * reasoning-only streams are retryable before the final attempt and close
//!   honestly on it (no fabricated answer text),
//! * undeclared tool calls are dropped (with one refusal notice on the final
//!   attempt), keeping prose that shared the frame,
//! * a missing usage chunk is synthesized from the observed bytes so clients
//!   do not read `completion_tokens=0` as an output limit,
//! * a truncated call is never announced as complete.

use std::collections::{HashMap, HashSet};
use std::fmt::Display;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

/// How long a stream may go without upstream DATA before it is cut so the
/// caller can retry on a fresh lease. Mirrors Go's gateway watchdog
/// (`internal/gateway/gateway.go`): 180 s, and comment-only keepalive lines do
/// NOT reset it. `AI_ROUTER_GATEWAY_TIMEOUT_S` overrides it (0 disables the
/// watchdog entirely, values below 30 are ignored like Go).
pub const STREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(180);
/// Second cap: even a stream that keeps producing data must not live forever.
pub const STREAM_ABSOLUTE_CAP: Duration = Duration::from_secs(30 * 60);
/// Environment switch shared with the Go gateway.
pub const STREAM_TIMEOUT_ENV: &str = "AI_ROUTER_GATEWAY_TIMEOUT_S";

/// Idle + absolute stream watchdog. `progress` is only called for real
/// upstream data, never for `: keepalive` comments.
#[derive(Clone, Copy, Debug)]
pub struct StreamWatchdog {
    enabled: bool,
    idle: Duration,
    absolute: Duration,
    start: Instant,
    last_progress: Instant,
}

impl StreamWatchdog {
    pub fn new(idle: Duration, absolute: Duration) -> Self {
        let now = Instant::now();
        Self {
            enabled: true,
            idle,
            absolute,
            start: now,
            last_progress: now,
        }
    }

    /// Production configuration. `AI_ROUTER_GATEWAY_TIMEOUT_S=0` disables the
    /// watchdog (Go returns the bare handler in that case).
    pub fn from_env() -> Self {
        let mut idle = STREAM_IDLE_TIMEOUT;
        let mut enabled = true;
        if let Ok(raw) = std::env::var(STREAM_TIMEOUT_ENV) {
            if let Ok(value) = raw.trim().parse::<u64>() {
                if value == 0 {
                    enabled = false;
                } else if (30..=86_400).contains(&value) {
                    idle = Duration::from_secs(value);
                }
            }
        }
        let now = Instant::now();
        Self {
            enabled,
            idle,
            absolute: STREAM_ABSOLUTE_CAP,
            start: now,
            last_progress: now,
        }
    }

    /// Remaining wait before either cap fires, or `None` when the watchdog is
    /// disabled (the caller then awaits without a timeout).
    pub fn wait_timeout(&self) -> Option<Duration> {
        if !self.enabled {
            return None;
        }
        let idle_left = self.idle.saturating_sub(self.last_progress.elapsed());
        let absolute_left = self.absolute.saturating_sub(self.start.elapsed());
        Some(idle_left.min(absolute_left).max(Duration::from_millis(1)))
    }

    /// A real upstream data frame arrived; slide the idle window unless the
    /// absolute cap has already passed (Go's `dead` guard).
    pub fn progress(&mut self) {
        if !self.enabled {
            return;
        }
        if self.start.elapsed() >= self.absolute {
            return;
        }
        self.last_progress = Instant::now();
    }

    pub fn absolute_expired(&self) -> bool {
        self.enabled && self.start.elapsed() >= self.absolute
    }

    /// True when either the idle or the absolute bound has passed.
    pub fn expired(&self) -> bool {
        self.enabled && (self.absolute_expired() || self.last_progress.elapsed() >= self.idle)
    }
}

/// True when a chunk is only blank/comment lines (`: keepalive`). Any
/// non-comment content counts as upstream progress.
fn chunk_is_keepalive(chunk: &[u8]) -> bool {
    chunk.split(|b| *b == b'\n').all(|raw| {
        let line = raw.strip_suffix(b"\r").unwrap_or(raw);
        let line = line.trim_ascii();
        line.is_empty() || line.starts_with(b":")
    })
}

/// Whether a byte chunk carries at least one non-comment SSE data line. Used
/// by response paths that do not go through [`SseRelay`].
pub fn chunk_has_data(chunk: &[u8]) -> bool {
    for raw in chunk.split(|b| *b == b'\n') {
        let line = raw.strip_suffix(b"\r").unwrap_or(raw);
        if let Some(rest) = line.strip_prefix(b"data:") {
            if !rest.trim_ascii().is_empty() {
                return true;
            }
        }
    }
    false
}

/// How long a stream may emit only empty frames (no reasoning, no content, no
/// calls) before it is treated as wedged.
pub const REASONING_STALL_TIMEOUT: Duration = Duration::from_secs(45);

const THINK_BUFFER_LIMIT: usize = 2 << 20;
const REASON_ANSWER_LIMIT: usize = 200_000;

/// Token accounting captured from the final usage chunk. Provider-specific
/// details are folded into the flat counters on deserialization.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Usage {
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub total_tokens: i64,
    #[serde(skip_serializing_if = "is_zero")]
    pub cache_read: i64,
    #[serde(skip_serializing_if = "is_zero")]
    pub cache_write: i64,
    #[serde(skip_serializing_if = "is_zero")]
    pub reasoning: i64,
    #[serde(skip_serializing_if = "is_zero")]
    pub compressed: i64,
}

fn is_zero(v: &i64) -> bool {
    *v == 0
}

impl Usage {
    pub fn is_zero(&self) -> bool {
        self.prompt_tokens == 0
            && self.completion_tokens == 0
            && self.total_tokens == 0
            && self.cache_read == 0
            && self.cache_write == 0
            && self.reasoning == 0
            && self.compressed == 0
    }
}

impl<'de> Deserialize<'de> for Usage {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize, Default)]
        struct PromptDetails {
            #[serde(default)]
            cached_tokens: i64,
        }
        #[derive(Deserialize, Default)]
        struct CompletionDetails {
            #[serde(default)]
            reasoning_tokens: i64,
        }
        #[derive(Deserialize, Default)]
        struct Raw {
            #[serde(default)]
            prompt_tokens: i64,
            #[serde(default)]
            completion_tokens: i64,
            #[serde(default)]
            total_tokens: i64,
            prompt_tokens_details: Option<PromptDetails>,
            completion_tokens_details: Option<CompletionDetails>,
            #[serde(default)]
            cache_creation_input_tokens: i64,
            #[serde(default)]
            cache_read_input_tokens: i64,
            #[serde(default)]
            reasoning_tokens: i64,
            #[serde(default)]
            compressed_tokens: i64,
        }
        let mut raw = Raw::deserialize(deserializer)?;
        let mut u = Usage {
            prompt_tokens: raw.prompt_tokens,
            completion_tokens: raw.completion_tokens,
            total_tokens: raw.total_tokens,
            cache_read: raw
                .prompt_tokens_details
                .take()
                .map(|d| d.cached_tokens)
                .unwrap_or(0),
            cache_write: raw.cache_creation_input_tokens,
            reasoning: raw.reasoning_tokens,
            compressed: raw.compressed_tokens,
        };
        if let Some(d) = raw.completion_tokens_details.take() {
            if d.reasoning_tokens > 0 {
                u.reasoning = d.reasoning_tokens;
            }
        }
        if raw.cache_read_input_tokens > 0 {
            u.cache_read = raw.cache_read_input_tokens;
        }
        if raw.cache_creation_input_tokens > 0 {
            u.cache_write = raw.cache_creation_input_tokens;
        }
        if raw.reasoning_tokens > 0 {
            u.reasoning = raw.reasoning_tokens;
        }
        if raw.compressed_tokens > 0 {
            u.compressed = raw.compressed_tokens;
        }
        Ok(u)
    }
}

/// Where relayed events go. `event` must frame one SSE data event
/// (`data: <payload>\n\n`) and flush it to the client.
pub trait SseSink: Send {
    fn event(&mut self, payload: &[u8]) -> Result<(), String>;
    fn keepalive(&mut self) -> Result<(), String> {
        self.raw(b": keepalive\n\n")
    }
    fn raw(&mut self, bytes: &[u8]) -> Result<(), String>;
    /// Called once when the first useful answer token (reasoning, content or
    /// tool-call delta) is about to reach the client. Default no-op.
    fn first_token(&mut self) {}
}

#[derive(Clone, Copy, Debug)]
pub struct RelayOptions<'a> {
    /// The attempt whose stream the client keeps. Non-final attempts may end
    /// `think_only`, asking the gateway to retry on a fresh lease.
    pub final_attempt: bool,
    /// Legacy opt-in: promote final reasoning text into the answer slot.
    pub reasoning_as_answer: bool,
    /// Declared tool names; `None` disables filtering entirely.
    pub allowed_tools: Option<&'a HashSet<String>>,
    /// A retry after a reasoning-only first attempt must not replay reasoning.
    pub suppress_reasoning: bool,
}

impl Default for RelayOptions<'_> {
    fn default() -> Self {
        Self {
            final_attempt: true,
            reasoning_as_answer: false,
            allowed_tools: None,
            suppress_reasoning: false,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RelayOutcome {
    pub usage: Usage,
    /// Nothing the client can use was produced; the caller may retry on a
    /// fresh lease. Only ever set on a non-final attempt.
    pub think_only: bool,
}

/// Relay one upstream SSE byte stream into `sink`.
pub async fn relay_sse<S, E>(
    upstream: S,
    sink: &mut dyn SseSink,
    opts: RelayOptions<'_>,
) -> RelayOutcome
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: Display,
{
    relay_sse_with_watchdog(upstream, sink, opts, StreamWatchdog::from_env()).await
}

/// Relay with an explicit watchdog (tests use short durations).
pub async fn relay_sse_with_watchdog<S, E>(
    upstream: S,
    sink: &mut dyn SseSink,
    opts: RelayOptions<'_>,
    watchdog: StreamWatchdog,
) -> RelayOutcome
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: Display,
{
    let mut relay = SseRelay::new(opts, watchdog);
    match relay.run(upstream, sink).await {
        Ok(out) => out,
        // The sink is gone (client disconnected): stop silently, do not
        // synthesise a close-out into a dead socket.
        Err(_) => RelayOutcome {
            usage: relay.usage,
            think_only: false,
        },
    }
}

pub fn is_sse(content_type: &str) -> bool {
    content_type
        .split(';')
        .any(|part| part.trim().eq_ignore_ascii_case("text/event-stream"))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct CallKey {
    choice: usize,
    tool: i64,
}

#[derive(Default)]
struct StreamState {
    content: bool,
    content_bytes: usize,
    finish_value: Option<String>,
    reasoning: bool,
    /// The upstream transport failed before the turn's close frame. A cut
    /// stream must never announce a tool call as complete even when its
    /// arguments happen to be empty or already valid JSON.
    cut: bool,
    reason_text: String,
    tool_calls: bool,
    finish_reason: bool,
    error_event: Vec<u8>,
    tool_names: HashMap<CallKey, String>,
    /// Whether a frame carrying this call's name has reached the wire.
    /// A buffered name (possibly still growing) must not be emitted twice.
    name_emitted: HashMap<CallKey, bool>,
    blocked_tool: HashMap<CallKey, bool>,
    blocked_names: HashSet<String>,
    call_order: Vec<CallKey>,
    call_names: HashMap<CallKey, String>,
    call_args: HashMap<CallKey, Vec<u8>>,
    held_args: HashMap<CallKey, Vec<u8>>,
    held_id: HashMap<CallKey, String>,
    held_type: HashMap<CallKey, String>,
}

impl StreamState {
    fn ensure_tool_maps(&mut self) {
        // All maps are already initialised by Default; kept for symmetry with
        // the Go origin and to make the invariant explicit.
    }

    fn observe_view(&mut self, ch: &ChunkView) {
        if !ch.reasoning_content.is_empty() {
            self.reasoning = true;
            self.reason_text.push_str(&ch.reasoning_content);
        }
        for (ci, choice) in ch.choices.iter().enumerate() {
            if finish_present(choice.finish_reason.as_ref()) {
                self.finish_reason = true;
                if let Some(Value::String(s)) = choice.finish_reason.as_ref() {
                    self.finish_value = Some(s.clone());
                }
            }
            if let Some(c) = choice.delta.content.as_deref() {
                if !c.is_empty() {
                    self.content = true;
                    self.content_bytes += c.len();
                }
            }
            if let Some(r) = choice.delta.reasoning_content.as_deref() {
                if !r.is_empty() {
                    self.reasoning = true;
                    self.reason_text.push_str(r);
                }
            }
            if let Some(r) = choice.delta.reasoning.as_deref() {
                if !r.is_empty() {
                    self.reasoning = true;
                    self.reason_text.push_str(r);
                }
            }
            if !choice.delta.tool_calls.is_empty() {
                self.tool_calls = true;
            }
            for tc in &choice.delta.tool_calls {
                let key = CallKey {
                    choice: ci,
                    tool: tc.index.unwrap_or(0),
                };
                // Names may arrive split across frames; merge fragments the
                // same way the filter does so backfill and completeness see
                // the call the client assembles.
                let incoming = tc.function.name.as_deref().unwrap_or("");
                let current = self.call_names.get(&key).cloned().unwrap_or_default();
                let merged = merge_tool_name(&current, incoming, None);
                match self.call_names.get_mut(&key) {
                    Some(name) => *name = merged,
                    None => {
                        self.call_names.insert(key, merged);
                        self.call_order.push(key);
                    }
                }
                if !incoming.is_empty() {
                    self.name_emitted.insert(key, true);
                }
                if let Some(a) = tc.function.arguments.as_deref() {
                    if !a.is_empty() {
                        self.call_args
                            .entry(key)
                            .or_default()
                            .extend_from_slice(a.as_bytes());
                    }
                }
            }
        }
    }

    fn tool_args_complete(&self) -> bool {
        self.call_order
            .iter()
            .all(|key| match self.call_args.get(key) {
                Some(a) if !a.is_empty() => serde_json::from_slice::<Value>(a).is_ok(),
                _ => true,
            })
    }

    fn reason_answer(&self) -> String {
        let text = self.reason_text.trim();
        if text.len() <= REASON_ANSWER_LIMIT {
            return text.to_string();
        }
        let mut cut = REASON_ANSWER_LIMIT;
        while cut > 0 && !text.is_char_boundary(cut) {
            cut -= 1;
        }
        text[..cut].trim().to_string()
    }

    fn synthesize_final(&self) -> Vec<u8> {
        let reason = if self.tool_calls {
            if !self.cut && self.tool_args_complete() {
                "tool_calls"
            } else {
                "length"
            }
        } else if self.content {
            // Visible text closed without a verdict is a truncation, not a
            // clean stop.
            "length"
        } else {
            "stop"
        };
        format!(r#"{{"choices":[{{"delta":{{}},"finish_reason":"{reason}"}}]}}"#).into_bytes()
    }
}

struct SseRelay<'a> {
    st: StreamState,
    opts: RelayOptions<'a>,
    usage: Usage,
    held: Vec<Vec<u8>>,
    held_bytes: usize,
    call_buf: Vec<Vec<u8>>,
    calls_flushed: bool,
    flushed_any: bool,
    /// A terminal `finish_reason` has already reached the client. A retry
    /// after that would append a second generation under a verdict the
    /// client already accepted.
    finish_flushed: bool,
    keepalive_start: Instant,
    first_token_sent: bool,
    watchdog: StreamWatchdog,
}

impl<'a> SseRelay<'a> {
    fn new(opts: RelayOptions<'a>, watchdog: StreamWatchdog) -> Self {
        Self {
            st: StreamState::default(),
            opts,
            usage: Usage::default(),
            held: Vec::new(),
            held_bytes: 0,
            call_buf: Vec::new(),
            calls_flushed: false,
            flushed_any: false,
            finish_flushed: false,
            keepalive_start: Instant::now(),
            first_token_sent: false,
            watchdog,
        }
    }

    async fn run<S, E>(
        &mut self,
        mut upstream: S,
        sink: &mut dyn SseSink,
    ) -> Result<RelayOutcome, String>
    where
        S: Stream<Item = Result<Bytes, E>> + Unpin,
        E: Display,
    {
        let mut pending: Vec<u8> = Vec::new();
        let mut scan_err: Option<String> = None;
        let mut stall_start = Instant::now();
        let keepalive_interval = Duration::from_secs(5);

        'read: loop {
            // Headers are already with the client. While the upstream is
            // silent, keep the hop alive and let the watchdog (not a
            // first-event deadline) decide when the attempt is dead.
            let wait = self
                .watchdog
                .wait_timeout()
                .map_or(keepalive_interval, |limit| limit.min(keepalive_interval));
            let next = match tokio::time::timeout(wait, upstream.next()).await {
                Err(_) => {
                    if self.watchdog.expired() {
                        scan_err = Some(if self.watchdog.absolute_expired() {
                            "upstream absolute stream cap reached".to_string()
                        } else {
                            "upstream idle timeout".to_string()
                        });
                        break 'read;
                    }
                    sink.keepalive()?;
                    self.keepalive_start = Instant::now();
                    continue;
                }
                Ok(None) => break 'read,
                Ok(Some(Err(e))) => {
                    scan_err = Some(e.to_string());
                    break 'read;
                }
                Ok(Some(Ok(bytes))) => bytes,
            };
            // Go's gateway writer advances the watchdog only for real data:
            // `: keepalive` proves the hop is alive, not that the model is
            // producing, so it must not extend the idle window. A continuous
            // keepalive stream never hits the timeout branch, so check the
            // idle deadline here too.
            if !chunk_is_keepalive(&next) {
                self.watchdog.progress();
            } else if self.watchdog.expired() {
                scan_err = Some(if self.watchdog.absolute_expired() {
                    "upstream absolute stream cap reached".to_string()
                } else {
                    "upstream idle timeout".to_string()
                });
                break 'read;
            }
            pending.extend_from_slice(&next);
            while let Some(pos) = pending.iter().position(|b| *b == b'\n') {
                let mut line: Vec<u8> = pending.drain(..=pos).collect();
                line.pop(); // '\n'
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                if line.is_empty() {
                    continue;
                }
                if let Some(payload) = sse_data_line(&line) {
                    self.handle_payload(payload, sink)?;
                    self.note_first_token(sink);
                    // A stream that emits only empty frames is wedged; a
                    // stream that produced any answer progress is healthy.
                    if self.st.content
                        || self.st.tool_calls
                        || self.st.reasoning
                        || !self.st.error_event.is_empty()
                    {
                        stall_start = Instant::now();
                    } else if stall_start.elapsed() > REASONING_STALL_TIMEOUT {
                        if !self.opts.final_attempt {
                            return Ok(RelayOutcome {
                                usage: self.usage,
                                think_only: true,
                            });
                        }
                        break 'read;
                    }
                }
            }
        }

        // A final line without a trailing newline still counts.
        if !pending.is_empty() {
            let mut line = std::mem::take(&mut pending);
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            if let Some(payload) = sse_data_line(&line) {
                self.handle_payload(payload, sink)?;
                self.note_first_token(sink);
            }
        }

        if scan_err.is_some() {
            // A transport cut must never complete a partial call: drop any
            // synthesized frame and close with `length`, never `tool_calls`.
            self.st.cut = true;
            self.call_buf.clear();
        }
        if let Some(err) = scan_err.as_deref() {
            if !self.opts.final_attempt {
                if !self.st.content && !self.calls_flushed {
                    return Ok(RelayOutcome {
                        usage: self.usage,
                        think_only: true,
                    });
                }
                if !self.flushed_any {
                    return Ok(RelayOutcome {
                        usage: self.usage,
                        think_only: true,
                    });
                }
            }
            let _ = err; // attribution belongs to the caller's journal
        }

        if !self.st.error_event.is_empty()
            && !self.st.content
            && !self.st.tool_calls
            && !self.st.reasoning
        {
            if !self.opts.final_attempt {
                return Ok(RelayOutcome {
                    usage: self.usage,
                    think_only: true,
                });
            }
            self.flush_held(sink)?;
            let event = self.st.error_event.clone();
            sink.event(&event)?;
            sink.event(b"[DONE]")?;
            return Ok(RelayOutcome {
                usage: self.usage,
                think_only: false,
            });
        }

        if self.st.reasoning && !self.st.content && !self.st.tool_calls {
            if !self.opts.final_attempt {
                if self.finish_flushed {
                    // The upstream verdict is already on the wire (e.g. a
                    // usage chunk flushed the held terminal frame). Retrying
                    // now would append a second generation after it.
                    sink.event(b"[DONE]")?;
                    return Ok(RelayOutcome {
                        usage: self.usage,
                        think_only: false,
                    });
                }
                return Ok(RelayOutcome {
                    usage: self.usage,
                    think_only: true,
                });
            }
            if self.opts.reasoning_as_answer {
                let text = self.st.reason_answer();
                if !text.is_empty() {
                    sink.event(&reason_content_chunk(&text))?;
                }
            }
            if self.st.finish_reason {
                self.flush_held(sink)?;
            } else {
                sink.event(br#"{"choices":[{"delta":{},"finish_reason":"stop"}]}"#)?;
            }
            sink.event(b"[DONE]")?;
            return Ok(RelayOutcome {
                usage: self.usage,
                think_only: false,
            });
        }

        if !self.st.content && !self.st.tool_calls && !self.st.reasoning {
            if !self.opts.final_attempt {
                return Ok(RelayOutcome {
                    usage: self.usage,
                    think_only: true,
                });
            }
            if !self.st.finish_reason && self.st.error_event.is_empty() {
                self.flush_held(sink)?;
                sink.event(
                    br#"{"error":{"type":"upstream_empty","message":"upstream returned an empty stream (no content, tool calls or reasoning) on the final attempt"}}"#,
                )?;
                sink.event(br#"{"choices":[{"delta":{},"finish_reason":"stop"}]}"#)?;
                sink.event(b"[DONE]")?;
                return Ok(RelayOutcome {
                    usage: self.usage,
                    think_only: false,
                });
            }
        }

        self.flush_held(sink)?;
        if !self.st.finish_reason {
            if !self.st.cut {
                self.backfill_empty_args();
            }
            self.write_calls(sink)?;
            sink.event(&self.st.synthesize_final())?;
        }
        // Some free-tier upstreams end without a usage chunk; clients read
        // completion_tokens=0 as an output limit. Synthesize an honest count
        // from the observed bytes (~4 bytes/token) when none was sent.
        if self.usage.total_tokens == 0
            && (self.st.content_bytes > 0 || !self.st.reason_text.is_empty())
        {
            let ct = (self.st.content_bytes + self.st.reason_text.len()).div_ceil(4) as i64;
            let payload = format!(
                r#"{{"choices":[],"usage":{{"prompt_tokens":0,"completion_tokens":{ct},"total_tokens":{ct}}}}}"#
            );
            sink.event(payload.as_bytes())?;
        }
        sink.event(b"[DONE]")?;
        Ok(RelayOutcome {
            usage: self.usage,
            think_only: false,
        })
    }

    fn note_first_token(&mut self, sink: &mut dyn SseSink) {
        if !self.first_token_sent && (self.st.content || self.st.reasoning || self.st.tool_calls) {
            self.first_token_sent = true;
            sink.first_token();
        }
    }

    fn handle_payload(&mut self, payload: &[u8], sink: &mut dyn SseSink) -> Result<(), String> {
        if payload == b"[DONE]" {
            // Deferred: a stream that closes without a finish_reason still
            // needs a final chunk before [DONE].
            return Ok(());
        }
        let Ok(mut ch) = serde_json::from_slice::<ChunkView>(payload) else {
            return Ok(());
        };
        let mut out: Vec<u8> = payload.to_vec();

        if let Some(allowed) = self.opts.allowed_tools {
            if has_tool_calls(&ch) {
                let (filtered, keep) = filter_tool_calls(payload, allowed, &mut self.st);
                if !keep {
                    return Ok(());
                }
                if filtered != payload {
                    out = filtered;
                    ch = match serde_json::from_slice::<ChunkView>(&out) {
                        Ok(c) => c,
                        Err(_) => return Ok(()),
                    };
                }
            }
        }

        // A typed upstream error event in a 200 response is an upstream
        // failure: hold it before any answer progress, surface it on final.
        if ch.kind == "error" || !ch.error.kind.is_empty() || !ch.error.message.is_empty() {
            self.st.error_event = out;
            if self.st.content || self.st.tool_calls || self.st.reasoning {
                self.flush_held(sink)?;
                let event = self.st.error_event.clone();
                sink.event(&event)?;
            }
            return Ok(());
        }

        let usage = ch.usage;
        self.st.observe_view(&ch);
        if let Some(u) = usage {
            self.usage = u;
        }

        if self.opts.suppress_reasoning && self.st.reasoning {
            out = strip_reasoning_bytes(&out);
            if out.is_empty() {
                return Ok(());
            }
        }

        if has_finish(&ch) {
            self.backfill_empty_args();
        }

        if !self.st.tool_calls && has_tool_call_finish(&ch) {
            // The upstream announced a call the client never declared. Say
            // which one on the attempt the client keeps, then close as stop.
            let mut notice = String::new();
            if self.opts.final_attempt {
                if let Some(allowed) = self.opts.allowed_tools {
                    if !allowed.is_empty() {
                        notice = blocked_notice(&self.st.blocked_names, allowed);
                        self.st.blocked_names.clear();
                    }
                }
            }
            if !notice.is_empty() {
                let chunk = content_chunk(&notice);
                self.write_payload(chunk, sink)?;
            }
            out = rewrite_finish_bytes(&out, "stop");
        }
        if is_error_finish(&ch) {
            // Sanitize the FILTERED bytes: the raw payload may still carry
            // the foreign call the filter just removed.
            out = sanitize_finish_bytes(&out);
        }

        if has_tool_calls(&ch) {
            // A mixed (text/call) or terminal call chunk is relayed live:
            // held role/empty frames precede the call they introduce.
            self.calls_flushed = true;
            self.flush_held(sink)?;
            self.write_calls(sink)?;
        }
        if has_finish(&ch) {
            // Every held frame and call (and any `{}` backfill) reaches the
            // client before the verdict.
            self.flush_held(sink)?;
            self.write_calls(sink)?;
        }
        if !self.st.content
            && !self.st.tool_calls
            && (!self.st.reasoning || has_finish(&ch))
            && self.held_bytes + out.len() <= THINK_BUFFER_LIMIT
        {
            self.held_bytes += out.len();
            self.held.push(out);
            self.maybe_keepalive(sink)?;
            return Ok(());
        }
        self.flush_held(sink)?;
        self.write_payload(out, sink)
    }

    fn flush_held(&mut self, sink: &mut dyn SseSink) -> Result<(), String> {
        for payload in self.held.drain(..) {
            if contains_finish_reason(&payload) {
                self.finish_flushed = true;
            }
            sink.event(&payload)?;
            self.flushed_any = true;
        }
        self.held_bytes = 0;
        Ok(())
    }

    fn write_payload(&mut self, payload: Vec<u8>, sink: &mut dyn SseSink) -> Result<(), String> {
        if contains_finish_reason(&payload) {
            self.finish_flushed = true;
        }
        sink.event(&payload)?;
        self.keepalive_start = Instant::now();
        self.flushed_any = true;
        Ok(())
    }

    fn write_calls(&mut self, sink: &mut dyn SseSink) -> Result<(), String> {
        if !self.call_buf.is_empty() {
            self.calls_flushed = true;
        }
        let mut wrote = false;
        for payload in self.call_buf.drain(..) {
            sink.event(&payload)?;
            self.flushed_any = true;
            wrote = true;
        }
        if wrote {
            self.keepalive_start = Instant::now();
        }
        Ok(())
    }

    fn backfill_empty_args(&mut self) {
        for key in self.st.call_order.clone() {
            let name = self.st.call_names.get(&key).cloned().unwrap_or_default();
            let args_len = self.st.call_args.get(&key).map(Vec::len).unwrap_or(0);
            if name.is_empty()
                || args_len > 0
                || self.st.blocked_tool.get(&key).copied().unwrap_or(false)
            {
                continue;
            }
            let emitted = self.st.name_emitted.get(&key).copied().unwrap_or(false);
            let mut call = json!({
                "index": key.tool,
                "function": {"name": name, "arguments": "{}"}
            });
            if emitted {
                // The name already reached the client: only the `{}` is
                // missing. Repeating the name is harmless but noisy.
                call = json!({
                    "index": key.tool,
                    "function": {"arguments": "{}"}
                });
            } else if let Some(id) = self.st.held_id.remove(&key) {
                call["id"] = Value::String(id);
            }
            if !emitted {
                if let Some(typ) = self.st.held_type.remove(&key) {
                    call["type"] = Value::String(typ);
                }
            }
            self.st.name_emitted.insert(key, true);
            let payload = json!({
                "choices": [{"index": key.choice, "delta": {"tool_calls": [call]}}]
            });
            let bytes = serde_json::to_vec(&payload).unwrap_or_default();
            self.call_buf.push(bytes);
        }
    }

    fn maybe_keepalive(&mut self, sink: &mut dyn SseSink) -> Result<(), String> {
        if self.keepalive_start.elapsed() >= Duration::from_secs(15) {
            sink.keepalive()?;
            self.keepalive_start = Instant::now();
        }
        Ok(())
    }
}

#[derive(Deserialize, Default)]
struct ChunkView {
    #[serde(default)]
    choices: Vec<ChoiceView>,
    #[serde(default)]
    reasoning_content: String,
    #[serde(default)]
    usage: Option<Usage>,
    #[serde(rename = "type", default)]
    kind: String,
    #[serde(default)]
    error: ErrorView,
}

#[derive(Deserialize, Default)]
struct ChoiceView {
    #[serde(default)]
    delta: DeltaView,
    #[serde(default)]
    finish_reason: Option<Value>,
}

#[derive(Deserialize, Default)]
struct DeltaView {
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    reasoning_content: Option<String>,
    #[serde(default)]
    reasoning: Option<String>,
    #[serde(default)]
    tool_calls: Vec<ToolCallDelta>,
}

#[derive(Deserialize, Default)]
struct ToolCallDelta {
    #[serde(default)]
    index: Option<i64>,
    #[serde(default)]
    function: FunctionDelta,
}

#[derive(Deserialize, Default)]
struct FunctionDelta {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    arguments: Option<String>,
}

#[derive(Deserialize, Default)]
struct ErrorView {
    #[serde(rename = "type", default)]
    kind: String,
    #[serde(default)]
    message: String,
}

fn finish_present(fr: Option<&Value>) -> bool {
    match fr {
        None | Some(Value::Null) => false,
        Some(Value::String(s)) => !s.is_empty(),
        Some(_) => true,
    }
}

/// One SSE `data:` line's payload. The single space after the colon is part
/// of the SSE framing and optional, so accept both `data: {...}` and
/// `data:{...}`.
fn sse_data_line(line: &[u8]) -> Option<&[u8]> {
    let rest = line.strip_prefix(b"data:")?;
    Some(rest.strip_prefix(b" ").unwrap_or(rest))
}

fn has_tool_calls(ch: &ChunkView) -> bool {
    ch.choices.iter().any(|c| !c.delta.tool_calls.is_empty())
}

fn has_finish(ch: &ChunkView) -> bool {
    ch.choices
        .iter()
        .any(|c| finish_present(c.finish_reason.as_ref()))
}

fn has_tool_call_finish(ch: &ChunkView) -> bool {
    ch.choices
        .iter()
        .any(|c| c.finish_reason.as_ref().and_then(Value::as_str) == Some("tool_calls"))
}

fn is_error_finish(ch: &ChunkView) -> bool {
    ch.choices
        .iter()
        .any(|c| c.finish_reason.as_ref().and_then(Value::as_str) == Some("error"))
}

/// Merge a tool-name fragment into the name accumulated so far.
///
/// OpenAI normally sends the whole name once, but relayed sidecars split it
/// across frames (`read` + `_file`). A resent longer name replaces the
/// shorter one, a repeated suffix is ignored, and a different name that is
/// itself a complete declared tool replaces the previous name.
fn merge_tool_name(current: &str, incoming: &str, allowed: Option<&HashSet<String>>) -> String {
    if incoming.is_empty() {
        return current.to_string();
    }
    if current.is_empty() {
        return incoming.to_string();
    }
    if incoming == current {
        return current.to_string();
    }
    if incoming.starts_with(current) {
        return incoming.to_string();
    }
    if current.ends_with(incoming) {
        return current.to_string();
    }
    if let Some(allowed) = allowed {
        let joined = format!("{current}{incoming}");
        if allowed.contains(incoming) && !allowed.contains(&joined) {
            return incoming.to_string();
        }
    }
    format!("{current}{incoming}")
}

fn register_call(st: &mut StreamState, key: CallKey, name: &str) {
    match st.call_names.get_mut(&key) {
        Some(slot) => *slot = name.to_string(),
        None => {
            st.call_names.insert(key, name.to_string());
            st.call_order.push(key);
        }
    }
}

/// Hold a call's argument bytes and identity until its name is known (or
/// until the turn closes, for a call whose name never completes).
fn hold_call_parts(st: &mut StreamState, key: CallKey, tm_obj: &mut Map<String, Value>) {
    if let Some(func) = tm_obj.get_mut("function").and_then(Value::as_object_mut) {
        if let Some(Value::String(a)) = func.get("arguments") {
            if !a.is_empty() {
                st.held_args
                    .entry(key)
                    .or_default()
                    .extend_from_slice(a.as_bytes());
            }
        }
        func.remove("arguments");
    }
    if let Some(Value::String(id)) = tm_obj.get("id") {
        if !id.is_empty() {
            st.held_id.entry(key).or_insert_with(|| id.clone());
        }
    }
    if let Some(Value::String(typ)) = tm_obj.get("type") {
        if !typ.is_empty() {
            st.held_type.entry(key).or_insert_with(|| typ.clone());
        }
    }
}

/// Put the finalized name (and any held identity/arguments) onto the frame
/// that will be relayed, and remember that a named frame reached the wire.
fn materialize_call(
    st: &mut StreamState,
    key: CallKey,
    tm_obj: &mut Map<String, Value>,
    name: &str,
) {
    let emitted = st.name_emitted.get(&key).copied().unwrap_or(false);
    if let Some(func) = tm_obj
        .entry("function")
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
    {
        // OpenAI clients concatenate `function.name` across delta frames.
        // The name is a single value: emit it exactly once, then keep only
        // argument bytes on continuations. A later name fragment cannot be
        // repaired client-side, so drop it rather than corrupting the call.
        if emitted {
            func.remove("name");
        } else {
            func.insert("name".into(), Value::String(name.to_string()));
        }
        let mut args = st.held_args.remove(&key).unwrap_or_default();
        if let Some(Value::String(cur)) = func.get("arguments") {
            args.extend_from_slice(cur.as_bytes());
        }
        if args.is_empty() {
            func.remove("arguments");
        } else {
            func.insert(
                "arguments".into(),
                Value::String(String::from_utf8_lossy(&args).into_owned()),
            );
        }
    }
    if let Some(id) = st.held_id.remove(&key) {
        let missing = tm_obj
            .get("id")
            .and_then(Value::as_str)
            .map(str::is_empty)
            .unwrap_or(true);
        if missing {
            tm_obj.insert("id".into(), Value::String(id));
        }
    }
    if let Some(typ) = st.held_type.remove(&key) {
        let missing = tm_obj
            .get("type")
            .and_then(Value::as_str)
            .map(str::is_empty)
            .unwrap_or(true);
        if missing {
            tm_obj.insert("type".into(), Value::String(typ));
        }
    }
    st.name_emitted.insert(key, true);
}

/// Drop undeclared tool calls from one raw SSE payload. Returns the rewritten
/// payload and whether anything is left to send.
///
/// The name is the authority: argument-first frames are buffered, split names
/// (`read` + `_file`) are joined before validation, and a call is emitted only
/// once its joined name is a declared tool. A name-only frame that is already
/// a declared tool is still buffered until arguments or the finish arrive, so
/// a longer split name cannot be truncated to its first fragment on the wire.
fn filter_tool_calls(
    payload: &[u8],
    allowed: &HashSet<String>,
    st: &mut StreamState,
) -> (Vec<u8>, bool) {
    let Ok(mut m) = serde_json::from_slice::<Value>(payload) else {
        return (payload.to_vec(), true);
    };
    let has_calls = m
        .get("choices")
        .and_then(Value::as_array)
        .map(|cs| {
            cs.iter()
                .any(|c| c.get("delta").and_then(|d| d.get("tool_calls")).is_some())
        })
        .unwrap_or(false);
    if !has_calls {
        // Usage-only chunks and role preambles must pass byte-for-byte, or
        // usage accounting loses the final chunk of every tool-declaring
        // request.
        return (payload.to_vec(), true);
    }
    st.ensure_tool_maps();

    let mut kept_any = false;
    let mut had_something = false;
    if let Some(choices) = m.get_mut("choices").and_then(Value::as_array_mut) {
        for (ci, choice) in choices.iter_mut().enumerate() {
            let Some(cm) = choice.as_object_mut() else {
                continue;
            };
            let finish_here = finish_present(cm.get("finish_reason"));
            let Some(delta) = cm.get_mut("delta").and_then(Value::as_object_mut) else {
                continue;
            };
            if !delta.contains_key("tool_calls") {
                if delta_carries_payload(delta) || finish_here {
                    had_something = true;
                }
                continue;
            }
            let calls = delta
                .remove("tool_calls")
                .and_then(|v| v.as_array().cloned())
                .unwrap_or_default();
            let mut kept: Vec<Value> = Vec::with_capacity(calls.len());
            for mut tm in calls {
                let Some(tm_obj) = tm.as_object_mut() else {
                    continue;
                };
                // Some relays omit index on continuation frames. With
                // exactly one open call on this choice the fragment belongs
                // to it; default 0 keeps a nameless first frame consistent
                // with its own argument frames.
                let mut idx = tm_obj.get("index").and_then(Value::as_i64).unwrap_or(0);
                if tm_obj.get("index").and_then(Value::as_i64).is_none() {
                    let mut only = None;
                    let mut open = 0;
                    for (k, name) in st.tool_names.iter() {
                        if k.choice == ci && !name.is_empty() {
                            only = Some(k.tool);
                            open += 1;
                        }
                    }
                    if open == 1 {
                        if let Some(tool) = only {
                            idx = tool;
                        }
                    }
                }
                let key = CallKey {
                    choice: ci,
                    tool: idx,
                };
                let name = tm_obj
                    .get("function")
                    .and_then(|f| f.get("name"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let args_here = tm_obj
                    .get("function")
                    .and_then(|f| f.get("arguments"))
                    .and_then(Value::as_str)
                    .map(|a| !a.is_empty())
                    .unwrap_or(false);

                if name.is_empty() {
                    // A blocked call's nameless argument continuations must
                    // stay dropped too. Without this check a rejected split
                    // name (`read` + `_file`) still relayed later nameless
                    // argument frames under the previously accepted `read`.
                    if st.blocked_tool.get(&key).copied().unwrap_or(false) {
                        continue;
                    }
                    let current = st.tool_names.get(&key).cloned().unwrap_or_default();
                    if current.is_empty() || !allowed.contains(&current) {
                        // Arguments before a final name: hold them (with
                        // id/type) until the name completes; drop them if it
                        // never does.
                        hold_call_parts(st, key, tm_obj);
                        continue;
                    }
                    // A final name is known from an earlier frame. A frame
                    // that carries no name is the ordinary continuation:
                    // materialize the name onto it and relay it.
                    register_call(st, key, &current);
                    materialize_call(st, key, tm_obj, &current);
                    kept.push(tm);
                    kept_any = true;
                    continue;
                }

                let current = st.tool_names.get(&key).cloned().unwrap_or_default();
                let merged = merge_tool_name(&current, &name, Some(allowed));
                if !allowed.contains(&merged) {
                    let is_prefix = allowed.iter().any(|n| n.starts_with(&merged));
                    if is_prefix {
                        // The joined name is still incomplete: keep buffering
                        // until the rest arrives.
                        st.tool_names.insert(key, merged);
                        hold_call_parts(st, key, tm_obj);
                        continue;
                    }
                    // Undeclared (or a bogus continuation): drop the call and
                    // its buffered fragments, remembering the name for the
                    // final refusal notice.
                    st.blocked_tool.insert(key, true);
                    st.blocked_names.insert(merged);
                    st.tool_names.remove(&key);
                    st.held_args.remove(&key);
                    st.held_id.remove(&key);
                    st.held_type.remove(&key);
                    st.name_emitted.remove(&key);
                    continue;
                }
                st.tool_names.insert(key, merged.clone());
                register_call(st, key, &merged);
                let held_args = st
                    .held_args
                    .get(&key)
                    .map(|a| !a.is_empty())
                    .unwrap_or(false);
                // Hold every name-only frame until arguments arrive or the
                // turn closes: once a name reaches the wire it cannot be
                // retracted, so an apparently unambiguous `read` could still
                // be followed by `_file` on the next frame.
                if !args_here && !held_args {
                    hold_call_parts(st, key, tm_obj);
                    continue;
                }
                materialize_call(st, key, tm_obj, &merged);
                kept.push(tm);
                kept_any = true;
            }
            if kept.is_empty() {
                // The calls are gone, but the frame may also carry prose, a
                // role preamble or the upstream verdict: dropping the whole
                // frame would truncate the answer.
                if delta_carries_payload(delta) || finish_here {
                    had_something = true;
                }
                continue;
            }
            delta.insert("tool_calls".into(), Value::Array(kept));
        }
    }
    if m.get("usage").is_some() {
        had_something = true;
    }
    if !kept_any && !had_something {
        return (Vec::new(), false);
    }
    match serde_json::to_vec(&m) {
        Ok(v) => (v, true),
        Err(_) => (payload.to_vec(), true),
    }
}

fn contains_finish_reason(payload: &[u8]) -> bool {
    payload
        .windows(b"\"finish_reason\"".len())
        .any(|w| w == b"\"finish_reason\"")
}

fn delta_carries_payload(delta: &Map<String, Value>) -> bool {
    for key in ["content", "reasoning_content", "reasoning", "role"] {
        match delta.get(key) {
            Some(Value::Null) | None => {}
            Some(Value::String(s)) if s.is_empty() => {}
            Some(_) => return true,
        }
    }
    false
}

fn rewrite_finish_bytes(payload: &[u8], reason: &str) -> Vec<u8> {
    let Ok(mut m) = serde_json::from_slice::<Value>(payload) else {
        return payload.to_vec();
    };
    let Some(c0) = m
        .get_mut("choices")
        .and_then(Value::as_array_mut)
        .and_then(|c| c.first_mut())
        .and_then(Value::as_object_mut)
    else {
        return payload.to_vec();
    };
    c0.insert("finish_reason".into(), Value::String(reason.to_string()));
    serde_json::to_vec(&m).unwrap_or_else(|_| payload.to_vec())
}

fn sanitize_finish_bytes(payload: &[u8]) -> Vec<u8> {
    let Ok(mut m) = serde_json::from_slice::<Value>(payload) else {
        return payload.to_vec();
    };
    let Some(c0) = m
        .get_mut("choices")
        .and_then(Value::as_array_mut)
        .and_then(|c| c.first_mut())
        .and_then(Value::as_object_mut)
    else {
        return payload.to_vec();
    };
    if c0.get("finish_reason").and_then(Value::as_str) == Some("error") {
        c0.insert("finish_reason".into(), Value::String("stop".into()));
        if let Ok(out) = serde_json::to_vec(&m) {
            return out;
        }
    }
    payload.to_vec()
}

/// Remove reasoning deltas from one payload. Returns an empty vec when
/// reasoning was the only content and no verdict/choice field remains.
fn strip_reasoning_bytes(payload: &[u8]) -> Vec<u8> {
    let Ok(mut v) = serde_json::from_slice::<Value>(payload) else {
        return payload.to_vec();
    };
    let mut changed = false;
    if let Some(obj) = v.as_object_mut() {
        if obj.remove("reasoning_content").is_some() {
            changed = true;
        }
    }
    if let Some(choices) = v.get_mut("choices").and_then(Value::as_array_mut) {
        for choice in choices.iter_mut() {
            let Some(delta) = choice.get_mut("delta").and_then(Value::as_object_mut) else {
                continue;
            };
            for key in ["reasoning_content", "reasoning"] {
                if delta.remove(key).is_some() {
                    changed = true;
                }
            }
        }
    }
    if !changed {
        return payload.to_vec();
    }
    if v.as_object().map(|o| o.len() == 1).unwrap_or(false) {
        if let Some(choices) = v.get("choices").and_then(Value::as_array) {
            let mut empty = true;
            for choice in choices {
                let finish_nonempty = choice
                    .get("finish_reason")
                    .map(|f| !f.is_null() && f.as_str() != Some(""))
                    .unwrap_or(false);
                if finish_nonempty {
                    empty = false;
                    break;
                }
                let delta_empty = choice
                    .get("delta")
                    .and_then(Value::as_object)
                    .map(Map::is_empty)
                    .unwrap_or(true);
                if !delta_empty {
                    empty = false;
                    break;
                }
            }
            if empty {
                return Vec::new();
            }
        }
    }
    serde_json::to_vec(&v).unwrap_or_else(|_| payload.to_vec())
}

fn reason_content_chunk(text: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "choices": [{"index": 0, "delta": {"content": text}}]
    }))
    .unwrap_or_else(|_| br#"{"choices":[{"delta":{},"finish_reason":"stop"}]}"#.to_vec())
}

fn content_chunk(text: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "choices": [{"index": 0, "delta": {"content": text}}]
    }))
    .unwrap_or_else(|_| br#"{"choices":[{"delta":{},"finish_reason":"stop"}]}"#.to_vec())
}

fn blocked_notice(blocked: &HashSet<String>, allowed: &HashSet<String>) -> String {
    if blocked.is_empty() {
        return String::new();
    }
    let mut names: Vec<&String> = blocked.iter().collect();
    names.sort();
    let mut ok: Vec<&String> = allowed.iter().collect();
    ok.sort();
    ok.truncate(24);
    format!(
        "[router] Tool call refused: {} is not declared by this client. Available tools: {}. Call one of those (or answer in text).",
        names
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>()
            .join(", "),
        ok.iter().map(|s| s.as_str()).collect::<Vec<_>>().join(", ")
    )
}

/// Convert a plain `chat.completion` body (an upstream that ignored
/// `stream:true`) into OpenAI delta chunks. Filters undeclared calls and
/// backfills empty arguments exactly like the SSE path.
pub fn non_sse_to_delta_chunks(body: &[u8], allowed: Option<&HashSet<String>>) -> Vec<Vec<u8>> {
    let Ok(doc) = serde_json::from_slice::<Value>(body) else {
        return vec![body.to_vec()];
    };
    let Some(choices) = doc.get("choices").and_then(Value::as_array) else {
        return vec![body.to_vec()];
    };
    if choices.is_empty() {
        return vec![body.to_vec()];
    }
    let mut out = Vec::new();
    for (ci, choice) in choices.iter().enumerate() {
        let msg = choice.get("message");
        let mut delta = Map::new();
        if let Some(role) = msg.and_then(|m| m.get("role")).and_then(Value::as_str) {
            if !role.is_empty() {
                delta.insert("role".into(), Value::String(role.to_string()));
            }
        }
        if let Some(text) = msg.and_then(|m| m.get("content")).and_then(Value::as_str) {
            if !text.is_empty() {
                delta.insert("content".into(), Value::String(text.to_string()));
            }
        }
        if !delta.is_empty() {
            let chunk = json!({"choices": [{"index": ci, "delta": delta}]});
            if let Ok(b) = serde_json::to_vec(&chunk) {
                out.push(b);
            }
        }
        let mut blocked: HashSet<String> = HashSet::new();
        let mut emitted = 0usize;
        let calls = msg
            .and_then(|m| m.get("tool_calls"))
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        for (i, tc) in calls.iter().enumerate() {
            let name = tc
                .get("function")
                .and_then(|f| f.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if let Some(allowed) = allowed {
                if !allowed.contains(name) {
                    blocked.insert(name.to_string());
                    continue;
                }
            }
            let args_raw = tc
                .get("function")
                .and_then(|f| f.get("arguments"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let args = if args_raw.is_empty() { "{}" } else { args_raw };
            let mut call = Map::new();
            call.insert("index".into(), json!(i));
            call.insert("function".into(), json!({"name": name, "arguments": args}));
            if let Some(id) = tc.get("id").and_then(Value::as_str) {
                if !id.is_empty() {
                    call.insert("id".into(), Value::String(id.to_string()));
                }
            }
            if let Some(typ) = tc.get("type").and_then(Value::as_str) {
                if !typ.is_empty() {
                    call.insert("type".into(), Value::String(typ.to_string()));
                }
            }
            let chunk = json!({"choices": [{"index": ci, "delta": {"tool_calls": [call]}}]});
            if let Ok(b) = serde_json::to_vec(&chunk) {
                out.push(b);
                emitted += 1;
            }
        }
        let mut reason = choice
            .get("finish_reason")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if reason.is_empty() {
            reason = if emitted > 0 { "tool_calls" } else { "stop" }.to_string();
        }
        if reason == "tool_calls" && emitted == 0 {
            // Every announced call was filtered: a tool_calls verdict with
            // zero frames is the non-stream twin of an empty stop.
            if let Some(allowed) = allowed {
                let notice = blocked_notice(&blocked, allowed);
                if !notice.is_empty() {
                    let chunk = json!({"choices": [{"index": ci, "delta": {"content": notice}}]});
                    if let Ok(b) = serde_json::to_vec(&chunk) {
                        out.push(b);
                    }
                }
            }
            reason = "stop".to_string();
        }
        let chunk = json!({"choices": [{"index": ci, "delta": {}, "finish_reason": reason}]});
        if let Ok(b) = serde_json::to_vec(&chunk) {
            out.push(b);
        }
    }
    if let Some(usage) = doc.get("usage") {
        let chunk = json!({"choices": [], "usage": usage});
        if let Ok(b) = serde_json::to_vec(&chunk) {
            out.push(b);
        }
    }
    out
}

/// Relay a non-SSE upstream body as one content chunk (plus finish and
/// usage), always terminated by `[DONE]`.
pub fn relay_non_sse(
    body: &[u8],
    sink: &mut dyn SseSink,
    allowed: Option<&HashSet<String>>,
) -> RelayOutcome {
    let mut usage = Usage::default();
    if let Ok(v) = serde_json::from_slice::<Value>(body) {
        if let Some(u) = v.get("usage") {
            if let Ok(parsed) = serde_json::from_value::<Usage>(u.clone()) {
                usage = parsed;
            }
        }
    }
    if !body.is_empty() {
        for chunk in non_sse_to_delta_chunks(body, allowed) {
            if sink.event(&chunk).is_err() {
                return RelayOutcome {
                    usage,
                    think_only: false,
                };
            }
        }
    }
    let _ = sink.event(b"[DONE]");
    RelayOutcome {
        usage,
        think_only: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::Pin;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    #[derive(Default)]
    struct VecSink {
        events: Vec<String>,
        keepalives: usize,
    }

    impl SseSink for VecSink {
        fn event(&mut self, payload: &[u8]) -> Result<(), String> {
            self.events
                .push(String::from_utf8_lossy(payload).into_owned());
            Ok(())
        }
        fn keepalive(&mut self) -> Result<(), String> {
            self.keepalives += 1;
            Ok(())
        }
        fn raw(&mut self, _bytes: &[u8]) -> Result<(), String> {
            Ok(())
        }
    }

    async fn run(
        upstream: &str,
        final_attempt: bool,
        allowed: Option<HashSet<String>>,
        suppress: bool,
    ) -> (Vec<String>, bool) {
        run_parts(
            vec![upstream.as_bytes().to_vec()],
            final_attempt,
            allowed,
            suppress,
        )
        .await
    }

    async fn run_parts(
        parts: Vec<Vec<u8>>,
        final_attempt: bool,
        allowed: Option<HashSet<String>>,
        suppress: bool,
    ) -> (Vec<String>, bool) {
        let stream = futures_util::stream::iter(
            parts
                .into_iter()
                .map(|p| Ok::<Bytes, std::io::Error>(Bytes::from(p))),
        );
        let mut sink = VecSink::default();
        let out = relay_sse(
            stream,
            &mut sink,
            RelayOptions {
                final_attempt,
                reasoning_as_answer: false,
                allowed_tools: allowed.as_ref(),
                suppress_reasoning: suppress,
            },
        )
        .await;
        (sink.events, out.think_only)
    }

    fn set(names: &[&str]) -> HashSet<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    fn without_usage(lines: &[String]) -> Vec<String> {
        lines
            .iter()
            .filter(|l| !(l.contains("\"usage\":") && l.contains("\"choices\":[]")))
            .cloned()
            .collect()
    }

    // Split name/argument deltas: the name arrives after the first argument
    // fragment. The client must receive one named call with valid JSON.
    #[tokio::test]
    async fn split_name_and_argument_deltas_are_joined() {
        let up = concat!(
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"function\":{\"arguments\":\"{\\\"command\\\":\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"bash\",\"arguments\":\"\\\"echo hi\\\"}\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
            "data: [DONE]\n\n"
        );
        let (lines, _) = run(up, true, Some(set(&["bash"])), false).await;
        let joined = lines.join("|");
        assert!(!joined.contains("\"name\":\"\""));
        assert!(joined.contains("\"name\":\"bash\""));
        assert!(joined.contains("echo hi"));
        assert!(lines.last().map(|l| l == "[DONE]").unwrap_or(false));
    }

    // T1: the OpenAI SDK concatenates function.name deltas. A three-frame
    // call must yield the name exactly once, not "bashbashbash".
    #[tokio::test]
    async fn tool_name_is_emitted_exactly_once_across_deltas() {
        let up = concat!(
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"function\":{\"name\":\"bash\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{\\\"command\\\":\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"echo hi\\\"}\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
            "data: [DONE]\n\n"
        );
        let (lines, _) = run(up, true, Some(set(&["bash"])), false).await;
        let mut names = String::new();
        let mut args = String::new();
        for line in &lines {
            let Ok(value) = serde_json::from_str::<serde_json::Value>(line) else {
                continue;
            };
            let Some(call) = value["choices"][0]["delta"]["tool_calls"][0].as_object() else {
                continue;
            };
            if let Some(name) = call["function"]["name"].as_str() {
                names.push_str(name);
            }
            if let Some(fragment) = call["function"]["arguments"].as_str() {
                args.push_str(fragment);
            }
        }
        assert_eq!(names, "bash");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&args).unwrap(),
            serde_json::json!({"command": "echo hi"})
        );
    }

    // A call whose arguments never arrived is completed with `{}` before the
    // finish chunk.
    #[tokio::test]
    async fn empty_arguments_backfilled_before_finish() {
        let up = concat!(
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"function\":{\"name\":\"get_time\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
            "data: [DONE]\n\n"
        );
        let (lines, _) = run(up, true, None, false).await;
        let joined = lines.join("|");
        assert!(joined.contains("\"arguments\":\"{}\""));
        let bf = lines
            .iter()
            .position(|l| l.contains("\"arguments\":\"{}\""))
            .unwrap();
        let fin = lines
            .iter()
            .position(|l| l.contains("\"finish_reason\":\"tool_calls\""))
            .unwrap();
        assert!(bf < fin);
    }

    // A terminal chunk that also carries content is kept with its content:
    // the finish must not swallow the text that shared its frame.
    #[tokio::test]
    async fn finish_and_content_in_one_frame_is_retained() {
        let up = concat!(
            "data: {\"choices\":[{\"delta\":{\"content\":\"final answer\"},\"finish_reason\":\"stop\"}]}\n\n",
            "data: [DONE]\n\n"
        );
        let (lines, _) = run(up, true, None, false).await;
        let joined = lines.join("|");
        assert!(joined.contains("final answer"));
        assert!(joined.contains("\"finish_reason\":\"stop\""));
        assert_eq!(
            lines.iter().filter(|l| l.contains("finish_reason")).count(),
            1
        );
        assert_eq!(lines.last().unwrap(), "[DONE]");
    }

    #[tokio::test]
    async fn data_lines_without_a_space_are_relayed() {
        let up = concat!(
            "data:{\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n",
            "data:{\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
            "data:[DONE]\n\n"
        );
        let (lines, _) = run(up, true, None, false).await;
        let joined = lines.join("|");
        assert!(joined.contains("\"content\":\"ok\""), "{joined}");
        assert!(joined.contains("\"finish_reason\":\"stop\""), "{joined}");
        assert_eq!(lines.last().unwrap(), "[DONE]");
    }

    #[tokio::test]
    async fn reasoning_only_non_final_retries() {
        let up = "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"thinking\"}}]}\n\ndata: [DONE]\n\n";
        let (lines, think_only) = run(up, false, None, false).await;
        assert!(think_only);
        assert!(!lines.join("|").contains("finish_reason"));
    }

    #[tokio::test]
    async fn reasoning_only_final_closes_without_fabricated_text() {
        let up = "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"thinking\"}}]}\n\ndata: [DONE]\n\n";
        let (lines, think_only) = run(up, true, None, false).await;
        assert!(!think_only);
        assert!(!lines.iter().any(|l| l.contains("\"content\":\"thinking\"")));
        assert!(lines.join("|").contains("\"finish_reason\":\"stop\""));
        assert_eq!(lines.last().unwrap(), "[DONE]");
    }

    #[tokio::test]
    async fn suppressed_retry_keeps_finish_verdict() {
        let up = "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"thought\",\"finish_reason\":\"stop\"}}]}\n\ndata: [DONE]\n\n";
        let (lines, think_only) = run(up, true, None, true).await;
        assert!(!think_only);
        let joined = lines.join("|");
        assert!(!joined.contains("reasoning_content"));
        assert!(joined.contains("\"finish_reason\":\"stop\""));
    }

    #[tokio::test]
    async fn undeclared_tool_filtered_with_notice() {
        let up = concat!(
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"t1\",\"function\":{\"name\":\"add_numbers\",\"arguments\":\"{\\\"a\\\":17}\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
            "data: [DONE]\n\n"
        );
        let (lines, _) = run(up, true, Some(set(&["get_time"])), false).await;
        let joined = lines.join("|");
        assert!(!joined.contains("\"tool_calls\""));
        assert!(joined.contains("add_numbers") && joined.contains("not declared"));
        assert!(joined.contains("\"finish_reason\":\"stop\""));
        assert!(!joined.contains("\"finish_reason\":\"tool_calls\""));
    }

    #[tokio::test]
    async fn content_beside_dropped_call_survives() {
        let up = concat!(
            "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"It is \",\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"get_weather\",\"arguments\":\"{}\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
            "data: [DONE]\n\n"
        );
        let (lines, _) = run(up, true, Some(set(&["get_time"])), false).await;
        let joined = lines.join("|");
        assert!(joined.contains("\"content\":\"It is \""));
        // The refused name may appear only in the refusal notice, never as an
        // executable call frame.
        assert!(!joined.contains("\"tool_calls\""));
        assert!(joined.contains("get_weather is not declared"));
        assert!(joined.contains("\"role\":\"assistant\""));
    }

    #[tokio::test]
    async fn usage_and_role_survive_tool_filter() {
        let up = concat!(
            "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n",
            "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2,\"total_tokens\":5}}\n\n",
            "data: [DONE]\n\n"
        );
        let (lines, _) = run(up, true, Some(set(&["get_time"])), false).await;
        let joined = lines.join("|");
        assert!(joined.contains("\"role\":\"assistant\""));
        assert!(joined.contains("\"usage\":"));
        assert!(joined.contains("\"total_tokens\":5"));
    }

    #[tokio::test]
    async fn usage_synthesized_when_missing() {
        let up =
            "data: {\"choices\":[{\"delta\":{\"content\":\"hello world\"}}]}\n\ndata: [DONE]\n\n";
        let (lines, _) = run(up, true, None, false).await;
        let usage: Vec<&String> = lines.iter().filter(|l| l.contains("\"usage\":")).collect();
        assert_eq!(usage.len(), 1);
        assert!(usage[0].contains("\"completion_tokens\":"));
        assert!(usage[0].contains("\"choices\":[]"));
        assert_eq!(lines.last().unwrap(), "[DONE]");
    }

    // A relayed tool-call delta reaches the client as it arrives (progressive
    // streaming). A transport cut afterwards must still close with `length`,
    // never announce the half-written call as `tool_calls`.
    #[tokio::test]
    async fn cut_mid_arguments_closes_length_without_complete_call() {
        let parts = [
            b"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"t1\",\"function\":{\"name\":\"bash\",\"arguments\":\"{\\\"command\\\":\"}}]}}]}\n\n".to_vec(),
        ];
        let stream = futures_util::stream::iter(vec![
            Ok::<Bytes, std::io::Error>(Bytes::from(parts[0].clone())),
            Err(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "reset",
            )),
        ]);
        let mut sink = VecSink::default();
        let out = relay_sse(
            stream,
            &mut sink,
            RelayOptions {
                final_attempt: true,
                ..Default::default()
            },
        )
        .await;
        assert!(!out.think_only);
        let joined = sink.events.join("|");
        assert!(joined.contains("\"name\":\"bash\""), "{joined}");
        assert!(joined.contains("\"finish_reason\":\"length\""), "{joined}");
        assert!(
            !joined.contains("\"finish_reason\":\"tool_calls\""),
            "{joined}"
        );
        // A cut stream never gets a synthesized `{}` that completes a call
        // whose arguments never arrived.
        assert!(!joined.contains("\"arguments\":\"{}\""), "{joined}");
    }

    #[tokio::test]
    async fn truncated_call_with_emitted_frame_does_not_retry() {
        let stream = futures_util::stream::iter(vec![
            Ok::<Bytes, std::io::Error>(Bytes::from_static(
                b"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"function\":{\"name\":\"bash\"}}]}}]}\n\n",
            )),
            Err(std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset")),
        ]);
        let mut sink = VecSink::default();
        let out = relay_sse(
            stream,
            &mut sink,
            RelayOptions {
                final_attempt: false,
                ..Default::default()
            },
        )
        .await;
        // The partial frame is already on the wire, so a retry would append a
        // second call under the same index. Close honestly with `length`.
        assert!(!out.think_only);
        let joined = sink.events.join("|");
        assert!(joined.contains("\"name\":\"bash\""), "{joined}");
        assert!(joined.contains("\"finish_reason\":\"length\""), "{joined}");
        assert!(
            !joined.contains("\"finish_reason\":\"tool_calls\""),
            "{joined}"
        );
        assert!(!joined.contains("\"arguments\":\"{}\""), "{joined}");
    }

    #[tokio::test]
    async fn nameless_call_is_dropped() {
        let up = concat!(
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"function\":{\"arguments\":\"{\\\"command\\\":\\\"x\\\"}\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
            "data: [DONE]\n\n"
        );
        let (lines, _) = run(up, true, Some(set(&["bash"])), false).await;
        assert!(!lines.join("|").contains("tool_calls"));
    }

    #[tokio::test]
    async fn continuation_without_index_keeps_arguments() {
        let up = concat!(
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"function\":{\"name\":\"bash\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"function\":{\"arguments\":\"{\\\"command\\\":\\\"echo hi\\\"}\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
            "data: [DONE]\n\n"
        );
        let (lines, _) = run(up, true, Some(set(&["bash"])), false).await;
        let joined = lines.join("|");
        assert!(!joined.contains("\"arguments\":\"{}\""));
        assert!(joined.contains("echo hi"));
        assert!(joined.contains("\"finish_reason\":\"tool_calls\""));
    }

    #[tokio::test]
    async fn error_finish_becomes_stop_after_filter() {
        let up = concat!(
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"e0\",\"function\":{\"name\":\"add_numbers\",\"arguments\":\"{}\"}}]},\"finish_reason\":\"error\"}]}\n\n",
            "data: [DONE]\n\n"
        );
        let (lines, _) = run(up, true, Some(set(&["bash"])), false).await;
        let joined = lines.join("|");
        assert!(!joined.contains("add_numbers"));
        assert!(!joined.contains("\"finish_reason\":\"error\""));
        assert!(joined.contains("\"finish_reason\":\"stop\""));
    }

    #[tokio::test]
    async fn event_stream_cut_text_gets_length() {
        let up = "data: {\"choices\":[{\"delta\":{\"content\":\"Hello \"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"world\"}}]}\n\n";
        let (lines, _) = run(up, true, None, false).await;
        let joined = without_usage(&lines).join("|");
        assert!(joined.contains("\"finish_reason\":\"length\""));
        assert!(!joined.contains("\"finish_reason\":\"stop\""));
    }

    #[test]
    fn non_sse_tool_call_becomes_deltas_and_filters() {
        let body = br#"{"id":"chatcmpl-1","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"","tool_calls":[{"id":"call_1","type":"function","function":{"name":"bash","arguments":"{\"command\":\"echo MATRIX_OK\"}"}},{"id":"call_2","type":"function","function":{"name":"add_numbers","arguments":"{}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}}"#;
        let chunks = non_sse_to_delta_chunks(body, Some(&set(&["bash"])));
        let joined = String::from_utf8_lossy(&chunks.concat()).into_owned();
        assert!(!joined.contains("add_numbers"));
        assert!(joined.contains("\"name\":\"bash\""));
        assert!(joined.contains("echo MATRIX_OK"));
        assert!(joined.contains("\"finish_reason\":\"tool_calls\""));
        assert!(joined.contains("\"total_tokens\":10"));
    }

    #[test]
    fn non_sse_error_body_is_verbatim() {
        let body = br#"{"error":{"type":"invalid_request","message":"bad"}}"#;
        let chunks = non_sse_to_delta_chunks(body, None);
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0], body);
    }

    // Regression: a relayed sidecar splits the tool NAME across frames
    // (`read` then `_file`). Joining must happen before validation, and the
    // client must receive one call whose name is the joined declared tool.
    #[tokio::test]
    async fn split_tool_name_is_joined_before_filtering() {
        let up = concat!(
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"type\":\"function\",\"function\":{\"name\":\"read\",\"arguments\":\"\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"_file\",\"arguments\":\"{\\\"path\\\":\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"x\\\"}\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
            "data: [DONE]\n\n"
        );
        let (lines, _) = run(up, true, Some(set(&["read_file"])), false).await;
        let joined = lines.join("|");
        assert!(!joined.contains("Tool call refused"), "{joined}");
        assert!(joined.contains("\"name\":\"read_file\""), "{joined}");
        assert!(!joined.contains("\"name\":\"read\""), "{joined}");
        assert!(joined.contains("\"id\":\"c1\""), "{joined}");
        assert!(joined.contains("\"type\":\"function\""), "{joined}");
        let mut args = String::new();
        for line in &lines {
            let Ok(v) = serde_json::from_str::<Value>(line) else {
                continue;
            };
            if let Some(choices) = v.get("choices").and_then(Value::as_array) {
                for c in choices {
                    if let Some(calls) = c
                        .get("delta")
                        .and_then(|d| d.get("tool_calls"))
                        .and_then(Value::as_array)
                    {
                        for call in calls {
                            if let Some(a) = call
                                .get("function")
                                .and_then(|f| f.get("arguments"))
                                .and_then(Value::as_str)
                            {
                                args.push_str(a);
                            }
                        }
                    }
                }
            }
        }
        let parsed: Value = serde_json::from_str(&args).expect("assembled arguments");
        assert_eq!(parsed["path"], "x");
        assert!(
            joined.contains("\"finish_reason\":\"tool_calls\""),
            "{joined}"
        );
    }

    // Even when the first fragment is itself a declared tool name, the longer
    // split name must win: emitting `read` early would execute the wrong tool.
    #[tokio::test]
    async fn split_name_does_not_stop_at_first_declared_prefix() {
        let up = concat!(
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"function\":{\"name\":\"read\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"_file\",\"arguments\":\"{}\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
            "data: [DONE]\n\n"
        );
        let (lines, _) = run(up, true, Some(set(&["read", "read_file"])), false).await;
        let joined = lines.join("|");
        assert!(joined.contains("\"name\":\"read_file\""), "{joined}");
        assert!(!joined.contains("\"name\":\"read\""), "{joined}");
    }

    // A split name that joins into an undeclared tool must drop the call AND
    // its nameless argument continuations: emitting either name or later
    // argument frames would forge a call under the accepted prefix.
    #[tokio::test]
    async fn split_undeclared_call_and_its_arguments_are_dropped() {
        let up = concat!(
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"type\":\"function\",\"function\":{\"name\":\"read\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"_file\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{\\\"path\\\":\\\"secret\\\"}\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
            "data: [DONE]\n\n"
        );
        let (lines, _) = run(up, true, Some(set(&["read", "bash"])), false).await;
        for line in &lines {
            let Ok(value) = serde_json::from_str::<Value>(line) else {
                continue;
            };
            let Some(choices) = value.get("choices").and_then(Value::as_array) else {
                continue;
            };
            for choice in choices {
                let Some(calls) = choice
                    .get("delta")
                    .and_then(|d| d.get("tool_calls"))
                    .and_then(Value::as_array)
                else {
                    continue;
                };
                for call in calls {
                    let name = call
                        .get("function")
                        .and_then(|f| f.get("name"))
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    assert_ne!(name, "read", "{line}");
                    assert_ne!(name, "read_file", "{line}");
                    assert!(
                        call.get("function")
                            .and_then(|f| f.get("arguments"))
                            .is_none(),
                        "{line}"
                    );
                }
            }
        }
        let joined = lines.join("|");
        assert!(!joined.contains("\"tool_calls\""), "{joined}");
        assert!(joined.contains("read_file is not declared"), "{joined}");
        assert!(!joined.contains("secret"), "{joined}");
    }

    // A name-only frame for a declared tool must be held until arguments or
    // finish arrive: an apparently final `read` today may still be followed
    // by `_file` on the next frame, so nothing may reach the wire yet.
    #[test]
    fn declared_name_only_frame_is_held_until_arguments_arrive() {
        let allowed = set(&["read"]);
        let mut st = StreamState::default();
        let first = br#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"read"}}]}}]}"#;
        let (out, keep) = filter_tool_calls(first, &allowed, &mut st);
        assert!(!keep);
        assert!(out.is_empty());

        let second = br#"{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"path\":\"x\"}"}}]}}]}"#;
        let (out, keep) = filter_tool_calls(second, &allowed, &mut st);
        assert!(keep);
        let value: Value = serde_json::from_slice(&out).expect("filtered frame");
        let calls = value["choices"][0]["delta"]["tool_calls"]
            .as_array()
            .expect("relayed call");
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["function"]["name"], "read");
        assert_eq!(calls[0]["id"], "c1");
        assert_eq!(calls[0]["type"], "function");
        assert_eq!(calls[0]["function"]["arguments"], "{\"path\":\"x\"}");
    }

    // A name-only frame followed by the finish is completed with both the
    // name and `{}`; the client must never see a nameless call.
    #[tokio::test]
    async fn name_only_call_is_backfilled_with_name_and_empty_args() {
        let up = concat!(
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"function\":{\"name\":\"get_time\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
            "data: [DONE]\n\n"
        );
        let (lines, _) = run(up, true, Some(set(&["get_time"])), false).await;
        let joined = lines.join("|");
        assert!(joined.contains("\"name\":\"get_time\""), "{joined}");
        assert!(joined.contains("\"arguments\":\"{}\""), "{joined}");
        assert!(!joined.contains("\"name\":\"\""), "{joined}");
    }

    #[tokio::test]
    async fn role_frame_precedes_the_assembled_split_call() {
        let up = concat!(
            "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"type\":\"function\",\"function\":{\"name\":\"read\",\"arguments\":\"\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"_file\",\"arguments\":\"{\\\"path\\\":\\\"a\\\"}\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
            "data: [DONE]\n\n"
        );
        let (lines, _) = run(up, true, Some(set(&["read_file"])), false).await;
        let role_at = lines
            .iter()
            .position(|line| line.contains("\"role\":\"assistant\""))
            .expect("role frame relayed");
        let call_at = lines
            .iter()
            .position(|line| line.contains("\"tool_calls\""))
            .expect("assembled call relayed");
        assert!(role_at < call_at, "{lines:#?}");
    }

    #[tokio::test]
    async fn empty_final_names_upstream_empty() {
        let (lines, retry) = run(
            "data: {\"choices\":[{\"delta\":{}}]}\n\ndata: [DONE]\n\n",
            false,
            None,
            false,
        )
        .await;
        assert!(retry);
        assert!(lines.is_empty());
        let (lines, retry) = run(
            "data: {\"choices\":[{\"delta\":{}}]}\n\ndata: [DONE]\n\n",
            true,
            None,
            false,
        )
        .await;
        assert!(!retry);
        let joined = lines.join("|");
        assert!(joined.contains("upstream_empty"));
        assert!(joined.contains("[DONE]"));
    }

    struct TimedSink {
        start: Instant,
        events: Vec<(Duration, String)>,
        keepalives: usize,
    }

    impl TimedSink {
        fn new() -> Self {
            Self {
                start: Instant::now(),
                events: Vec::new(),
                keepalives: 0,
            }
        }
    }

    impl SseSink for TimedSink {
        fn event(&mut self, payload: &[u8]) -> Result<(), String> {
            self.events.push((
                self.start.elapsed(),
                String::from_utf8_lossy(payload).into_owned(),
            ));
            Ok(())
        }
        fn keepalive(&mut self) -> Result<(), String> {
            self.keepalives += 1;
            Ok(())
        }
        fn raw(&mut self, _bytes: &[u8]) -> Result<(), String> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn reasoning_and_content_stream_progressively() {
        let gap = Duration::from_millis(70);
        let chunks: Vec<&'static [u8]> = vec![
            b"data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"}}]}\n\n",
            b"data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"think-1 \"}}]}\n\n",
            b"data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"think-2\"}}]}\n\n",
            b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ans-1 \"}}]}\n\n",
            b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ans-2\"}}]}\n\n",
            b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
            b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":4,\"completion_tokens\":3,\"total_tokens\":7}}\n\n",
            b"data: [DONE]\n\n",
        ];
        let (stream, _seen) = paced_stream(chunks, gap);
        let mut sink = TimedSink::new();
        let out = relay_sse(
            stream,
            &mut sink,
            RelayOptions {
                final_attempt: true,
                ..Default::default()
            },
        )
        .await;
        assert!(!out.think_only);
        let events = &sink.events;
        let reason_at: Vec<Duration> = events
            .iter()
            .filter(|(_, e)| e.contains("\"reasoning_content\""))
            .map(|(t, _)| *t)
            .collect();
        let content_at: Vec<Duration> = events
            .iter()
            .filter(|(_, e)| e.contains("\"content\""))
            .map(|(t, _)| *t)
            .collect();
        assert_eq!(reason_at.len(), 2, "{events:#?}");
        assert_eq!(content_at.len(), 2, "{events:#?}");
        let done_at = events
            .iter()
            .find(|(_, e)| e == "[DONE]")
            .map(|(t, _)| *t)
            .expect("[DONE] relayed");
        // Each delta reaches the sink close to its own upstream arrival, not
        // in one burst when the stream closes: five paced upstream chunks
        // sit between the first reasoning delta and [DONE].
        assert!(
            reason_at[0] + gap * 4 <= done_at,
            "deltas burst at the end: {events:#?}"
        );
        assert!(events
            .first()
            .map(|(_, e)| e.contains("\"role\":\"assistant\""))
            .unwrap_or(false));
        // The role preamble may share the first reasoning delta's arrival;
        // every later upstream chunk must be relayed at its own pace.
        let mut times: Vec<Duration> = events
            .iter()
            .filter(|(_, e)| !e.contains("\"role\""))
            .map(|(t, _)| *t)
            .collect();
        times.sort();
        for pair in times.windows(2) {
            assert!(
                pair[1] >= pair[0] + gap / 2,
                "events were not paced: {events:#?}"
            );
        }
        let joined: String = events.iter().map(|(_, e)| e.as_str()).collect();
        assert!(joined.contains("\"finish_reason\":\"stop\""));
        assert!(joined.contains("\"total_tokens\":7"));
    }

    #[tokio::test]
    async fn tool_call_deltas_stream_progressively_and_assemble() {
        let gap = Duration::from_millis(70);
        let chunks: Vec<&'static [u8]> = vec![
            b"data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"}}]}\n\n",
            b"data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"type\":\"function\",\"function\":{\"name\":\"bash\",\"arguments\":\"{\\\"command\\\":\"}}]}}]}\n\n",
            b"data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"echo progressive\\\"}\"}}]}}]}\n\n",
            b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
            b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":4,\"total_tokens\":9}}\n\n",
            b"data: [DONE]\n\n",
        ];
        let (stream, _seen) = paced_stream(chunks, gap);
        let mut sink = TimedSink::new();
        let out = relay_sse(
            stream,
            &mut sink,
            RelayOptions {
                final_attempt: true,
                allowed_tools: Some(&set(&["bash"])),
                ..Default::default()
            },
        )
        .await;
        assert!(!out.think_only);
        let events = &sink.events;
        let call_events: Vec<&(Duration, String)> = events
            .iter()
            .filter(|(_, e)| e.contains("\"tool_calls\":["))
            .collect();
        assert_eq!(call_events.len(), 2, "{events:#?}");
        let finish_at = events
            .iter()
            .find(|(_, e)| e.contains("\"finish_reason\":\"tool_calls\""))
            .map(|(t, _)| *t)
            .expect("finish chunk");
        let done_at = events
            .iter()
            .find(|(_, e)| e == "[DONE]")
            .map(|(t, _)| *t)
            .expect("[DONE]");
        // First argument fragment reaches the client before the finish chunk
        // and without waiting for the end of the turn.
        assert!(
            call_events[0].0 + gap * 3 / 2 <= finish_at,
            "tool call buffered until finish: {events:#?}"
        );
        assert!(finish_at < done_at);
        let mut names = String::new();
        let mut args = String::new();
        for (_, event) in events {
            let Ok(value) = serde_json::from_str::<Value>(event) else {
                continue;
            };
            let Some(call) = value["choices"][0]["delta"]["tool_calls"][0].as_object() else {
                continue;
            };
            if let Some(name) = call["function"]["name"].as_str() {
                names.push_str(name);
            }
            if let Some(fragment) = call["function"]["arguments"].as_str() {
                args.push_str(fragment);
            }
        }
        assert_eq!(names, "bash");
        let parsed: Value = serde_json::from_str(&args).expect("assembled args");
        assert_eq!(parsed["command"], "echo progressive");
        assert!(events.iter().any(|(_, e)| e.contains("\"total_tokens\":9")));
    }

    /// A stream that emits `count` chunks spaced by `gap`; returns the stream
    /// and a counter so a test can prove how many chunks were consumed.
    #[allow(clippy::type_complexity)]
    fn paced_stream(
        chunks: Vec<&'static [u8]>,
        gap: Duration,
    ) -> (
        Pin<Box<dyn Stream<Item = Result<Bytes, String>> + Send>>,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let seen = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = seen.clone();
        let stream = futures_util::stream::unfold(
            (chunks.into_iter(), std::time::Instant::now()),
            move |(mut iter, start)| {
                let counter = counter.clone();
                async move {
                    let chunk = iter.next()?;
                    let due = start + gap * counter.load(Ordering::Relaxed) as u32;
                    let now = std::time::Instant::now();
                    if due > now {
                        tokio::time::sleep(due - now).await;
                    }
                    counter.fetch_add(1, Ordering::Relaxed);
                    Some((
                        Ok::<Bytes, String>(Bytes::from_static(chunk)),
                        (iter, start),
                    ))
                }
            },
        );
        (Box::pin(stream), seen)
    }

    #[tokio::test]
    async fn keepalive_comments_do_not_reset_the_idle_watchdog() {
        let mut chunks = Vec::new();
        for _ in 0..20 {
            chunks.push(&b": keepalive\n\n"[..]);
        }
        let (stream, seen) = paced_stream(chunks, Duration::from_millis(40));
        let mut sink = VecSink::default();
        let started = Instant::now();
        let outcome = relay_sse_with_watchdog(
            stream,
            &mut sink,
            RelayOptions {
                final_attempt: false,
                reasoning_as_answer: false,
                allowed_tools: None,
                suppress_reasoning: false,
            },
            StreamWatchdog::new(Duration::from_millis(120), Duration::from_secs(10)),
        )
        .await;
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_millis(500),
            "keepalive-only stream was not cut by idle watchdog: {elapsed:?}"
        );
        assert!(
            seen.load(Ordering::Relaxed) < 20,
            "watchdog consumed the whole keepalive stream"
        );
        assert!(outcome.think_only, "a silent stream must be retryable");
    }

    #[tokio::test]
    async fn real_content_resets_the_idle_watchdog() {
        let mut chunks = Vec::new();
        for _ in 0..8 {
            chunks.push(&b"data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n"[..]);
        }
        chunks.push(&b"data: [DONE]\n\n"[..]);
        let (stream, seen) = paced_stream(chunks, Duration::from_millis(60));
        let mut sink = VecSink::default();
        let started = Instant::now();
        let outcome = relay_sse_with_watchdog(
            stream,
            &mut sink,
            RelayOptions {
                final_attempt: true,
                reasoning_as_answer: false,
                allowed_tools: None,
                suppress_reasoning: false,
            },
            StreamWatchdog::new(Duration::from_millis(120), Duration::from_secs(10)),
        )
        .await;
        assert!(!outcome.think_only);
        assert_eq!(seen.load(Ordering::Relaxed), 9);
        assert!(
            started.elapsed() >= Duration::from_millis(420),
            "content stream ended early: {:?}",
            started.elapsed()
        );
        let joined = sink.events.join("");
        assert_eq!(joined.matches("\"content\":\"x\"").count(), 8);
        assert!(sink.events.iter().any(|event| event == "[DONE]"));
    }

    #[tokio::test]
    async fn absolute_cap_cuts_a_stream_that_keeps_producing() {
        let mut chunks = Vec::new();
        for _ in 0..20 {
            chunks.push(&b"data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n"[..]);
        }
        let (stream, seen) = paced_stream(chunks, Duration::from_millis(40));
        let mut sink = VecSink::default();
        let started = Instant::now();
        let _ = relay_sse_with_watchdog(
            stream,
            &mut sink,
            RelayOptions {
                final_attempt: true,
                reasoning_as_answer: false,
                allowed_tools: None,
                suppress_reasoning: false,
            },
            StreamWatchdog::new(Duration::from_secs(10), Duration::from_millis(150)),
        )
        .await;
        assert!(
            started.elapsed() < Duration::from_millis(600),
            "absolute cap did not fire: {:?}",
            started.elapsed()
        );
        assert!(seen.load(Ordering::Relaxed) < 20);
    }
}
