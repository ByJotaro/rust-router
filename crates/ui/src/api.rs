//! UI API client behind [`UiApi`].
//!
//! Three operations are the whole surface: a snapshot read, an SSE event
//! stream (with `Last-Event-ID`/`since` resume), and a JSON action POST. The
//! blocking HTTP implementation speaks to the arouter admin/UI API (test port
//! `19002`); production uses [`crate::session::RemoteSession`] so every call
//! runs on a tokio background task, never on the egui thread.
//!
//! [`crate::demo::DemoApi`] is a deterministic in-process implementation used
//! only by `--mock` and tests. It is never a production fallback.

use std::io::{BufRead, BufReader};
use std::thread;
use std::time::{Duration, Instant};

use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};

use serde::{Deserialize, Serialize};

use crate::model::{
    ActionResult, Gap, LogEntry, LogLevel, PanelSnapshot, UiAction, UiEvent, UiStatus, UsageEvent,
    ACTIONS_PATH, EVENTS_PATH, SNAPSHOT_PATH,
};

pub type ApiResult<T> = Result<T, ApiError>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiError {
    pub message: String,
}

impl ApiError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    pub fn is_unauthorized(&self) -> bool {
        self.message.contains("HTTP 401")
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ApiError {}

impl From<ureq::Error> for ApiError {
    fn from(value: ureq::Error) -> Self {
        Self::new(value.to_string())
    }
}

impl From<serde_json::Error> for ApiError {
    fn from(value: serde_json::Error) -> Self {
        Self::new(format!("json: {value}"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApiMode {
    /// Deterministic in-process test double. Only reachable through `--mock`.
    Mock,
    /// Real UI API over HTTP.
    Live,
}

impl ApiMode {
    pub fn label(self) -> &'static str {
        match self {
            Self::Mock => "MOCK",
            Self::Live => "LIVE",
        }
    }
}

/// Direct (blocking) UI API. The app does not call this from the UI thread in
/// production; [`crate::session::RemoteSession`] owns it on a tokio runtime.
pub trait UiApi: Send + Sync {
    fn mode(&self) -> ApiMode;
    fn endpoint(&self) -> String;
    fn token_configured(&self) -> bool {
        false
    }
    fn snapshot(&self) -> ApiResult<PanelSnapshot>;
    /// `cursor` is the last SSE `id` (contract 3.2). It is sent both as
    /// `?since=` and as `Last-Event-ID`, per the frozen contract.
    fn events(&self, cursor: Option<&str>) -> ApiResult<EventStream>;
    fn action(&self, action: &UiAction) -> ApiResult<ActionResult>;
}

/// One parsed SSE frame. `name` is the wire event name and `id` is the cursor
/// supplied on that frame (`None` when the server omits it).
#[derive(Clone, Debug, PartialEq)]
pub struct RemoteEvent {
    pub id: Option<String>,
    pub name: String,
    pub event: UiEvent,
}

/// An already-established SSE stream. Non-blocking from the UI thread.
pub struct EventStream {
    rx: UnboundedReceiver<RemoteEvent>,
}

impl EventStream {
    pub fn from_receiver(rx: UnboundedReceiver<RemoteEvent>) -> Self {
        Self { rx }
    }

    pub fn try_next(&mut self) -> Option<RemoteEvent> {
        self.rx.try_recv().ok()
    }

    /// Async SSE read used by the production session task.
    pub async fn next(&mut self) -> Option<RemoteEvent> {
        self.rx.recv().await
    }

    /// Blocking convenience for the one-command live test and unit tests.
    pub fn next_timeout(&mut self, timeout: Duration) -> Option<RemoteEvent> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(event) = self.try_next() {
                return Some(event);
            }
            let now = Instant::now();
            if now >= deadline {
                return None;
            }
            std::thread::sleep((deadline - now).min(Duration::from_millis(5)));
        }
    }
}

/// Blocking HTTP client for the panel's UI API.
pub struct HttpApi {
    base: String,
    token: String,
    agent: ureq::Agent,
    stream_agent: ureq::Agent,
    probe_agent: ureq::Agent,
}

impl HttpApi {
    pub fn new(base: impl Into<String>) -> Self {
        Self::with_token(base, "")
    }

    pub fn with_token(base: impl Into<String>, token: impl Into<String>) -> Self {
        let agent = ureq::Agent::new_with_config(
            ureq::Agent::config_builder()
                .timeout_global(Some(Duration::from_secs(8)))
                .timeout_connect(Some(Duration::from_secs(3)))
                .http_status_as_error(false)
                .build(),
        );
        // SSE must be allowed to stay open; only the handshake is bounded.
        let stream_agent = ureq::Agent::new_with_config(
            ureq::Agent::config_builder()
                .timeout_connect(Some(Duration::from_secs(3)))
                .timeout_recv_response(Some(Duration::from_secs(10)))
                .http_status_as_error(false)
                .build(),
        );
        let probe_agent = ureq::Agent::new_with_config(
            ureq::Agent::config_builder()
                .timeout_global(Some(Duration::from_secs(5)))
                .timeout_connect(Some(Duration::from_secs(3)))
                .http_status_as_error(false)
                .build(),
        );
        Self {
            base: base.into().trim_end_matches('/').to_owned(),
            token: token.into(),
            agent,
            stream_agent,
            probe_agent,
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    fn auth(
        &self,
        req: ureq::RequestBuilder<ureq::typestate::WithoutBody>,
    ) -> ureq::RequestBuilder<ureq::typestate::WithoutBody> {
        if self.token.is_empty() {
            req
        } else {
            req.header("Authorization", format!("Bearer {}", self.token))
        }
    }

    fn read_json<T: serde::de::DeserializeOwned>(&self, path: &str) -> ApiResult<T> {
        let resp = self
            .auth(
                self.agent
                    .get(&self.url(path))
                    .header("Accept", "application/json"),
            )
            .call()
            .map_err(ApiError::from)?;
        let status = resp.status().as_u16();
        let mut resp = resp;
        let text = resp
            .body_mut()
            .with_config()
            .limit(16 * 1024 * 1024)
            .read_to_string()
            .map_err(ApiError::from)?;
        if !(200..300).contains(&status) {
            return Err(ApiError::new(format!(
                "HTTP {status}: {}",
                truncate(&text, 240)
            )));
        }
        serde_json::from_str(&text).map_err(ApiError::from)
    }

    /// GET snapshot without the bearer token. Used by the live acceptance
    /// check to prove the endpoint rejects anonymous reads (401). The panel
    /// never calls this to request real data.
    pub fn snapshot_http_status(&self) -> ApiResult<u16> {
        let mut resp = self
            .probe_agent
            .get(&self.url(SNAPSHOT_PATH))
            .header("Accept", "application/json")
            .call()
            .map_err(ApiError::from)?;
        let status = resp.status().as_u16();
        let _ = resp.body_mut().read_to_string();
        Ok(status)
    }
}

impl UiApi for HttpApi {
    fn mode(&self) -> ApiMode {
        ApiMode::Live
    }

    fn endpoint(&self) -> String {
        self.base.clone()
    }

    fn token_configured(&self) -> bool {
        !self.token.is_empty()
    }

    fn snapshot(&self) -> ApiResult<PanelSnapshot> {
        self.read_json(SNAPSHOT_PATH)
    }

    fn events(&self, cursor: Option<&str>) -> ApiResult<EventStream> {
        let path = match cursor.filter(|c| !c.is_empty()) {
            Some(cursor) => format!("{EVENTS_PATH}?since={}", encode_query(cursor)),
            None => EVENTS_PATH.to_owned(),
        };
        let mut req = self
            .stream_agent
            .get(&self.url(&path))
            .header("Accept", "text/event-stream")
            .header("Cache-Control", "no-cache");
        if let Some(cursor) = cursor.filter(|c| !c.is_empty()) {
            req = req.header("Last-Event-ID", cursor);
        }
        let resp = self.auth(req).call().map_err(ApiError::from)?;
        let status = resp.status().as_u16();
        if !(200..300).contains(&status) {
            let mut resp = resp;
            let text = resp
                .body_mut()
                .read_to_string()
                .unwrap_or_else(|e| format!("<body: {e}>"));
            return Err(ApiError::new(format!(
                "SSE HTTP {status}: {}",
                truncate(&text, 240)
            )));
        }
        let body = resp.into_body();
        let (tx, rx) = unbounded_channel();
        thread::Builder::new()
            .name("rr-ui-sse".into())
            .spawn(move || read_sse(body, tx))
            .map_err(|e| ApiError::new(format!("spawn sse reader: {e}")))?;
        Ok(EventStream::from_receiver(rx))
    }

    fn action(&self, action: &UiAction) -> ApiResult<ActionResult> {
        let body = serde_json::to_string(action)?;
        let mut request = self
            .agent
            .post(&self.url(ACTIONS_PATH))
            .header("Accept", "application/json")
            .header("Content-Type", "application/json");
        if !self.token.is_empty() {
            request = request.header("Authorization", format!("Bearer {}", self.token));
        }
        let resp = request.send(body).map_err(ApiError::from)?;
        let status = resp.status().as_u16();
        let mut resp = resp;
        let text = resp
            .body_mut()
            .with_config()
            .limit(1024 * 1024)
            .read_to_string()
            .map_err(ApiError::from)?;
        parse_action_body(status, &text, action.name())
    }
}

fn parse_action_body(status: u16, text: &str, action_name: &str) -> ApiResult<ActionResult> {
    if let Ok(error) = serde_json::from_str::<ActionErrorBody>(text) {
        if let Some(message) = error.error {
            return Ok(ActionResult {
                ok: false,
                message,
                secret: String::new(),
                key_id: String::new(),
                supported: error.supported,
                unavailable: Vec::new(),
                data: None,
            });
        }
    }
    if let Ok(mut result) = serde_json::from_str::<ActionResult>(text) {
        if !(200..300).contains(&status) {
            result.ok = false;
        }
        if result.message.is_empty() {
            result.message = format!("HTTP {status}");
        }
        return Ok(result);
    }
    if (200..300).contains(&status) {
        Ok(ActionResult::ok(format!("{action_name}: HTTP {status}")))
    } else {
        Err(ApiError::new(format!(
            "HTTP {status}: {}",
            truncate(text, 240)
        )))
    }
}

#[derive(Debug, Deserialize)]
struct ActionErrorBody {
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    supported: Vec<String>,
}

fn truncate(text: &str, max: usize) -> String {
    let trimmed = text.trim();
    if trimmed.chars().count() <= max {
        trimmed.to_owned()
    } else {
        let cut: String = trimmed.chars().take(max).collect();
        format!("{cut}…")
    }
}

fn encode_query(value: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push('%');
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 0xf) as usize] as char);
        }
    }
    out
}

/// Parse `id:`, `event:` and `data:` frames into typed events. Unknown JSON
/// degrades to a notice instead of killing the stream. Supports both the
/// frozen contract event names and the gateway's tagged mirror.
fn read_sse(body: ureq::Body, tx: UnboundedSender<RemoteEvent>) {
    let mut reader = BufReader::new(body.into_reader());
    let mut line = String::new();
    let mut data = String::new();
    let mut event_name = String::new();
    let mut event_id: Option<String> = None;
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {}
            Err(_) => break,
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            if !data.is_empty() {
                let name = if event_name.is_empty() {
                    "message".to_owned()
                } else {
                    event_name.clone()
                };
                let event = parse_event(&event_name, &data);
                let frame = RemoteEvent {
                    id: event_id.take(),
                    name,
                    event,
                };
                data.clear();
                event_name.clear();
                if tx.send(frame).is_err() {
                    break;
                }
            } else {
                event_id = None;
            }
            event_name.clear();
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("data:") {
            if !data.is_empty() {
                data.push('\n');
            }
            data.push_str(rest.strip_prefix(' ').unwrap_or(rest));
        } else if let Some(rest) = trimmed.strip_prefix("event:") {
            event_name = rest.trim().to_owned();
        } else if let Some(rest) = trimmed.strip_prefix("id:") {
            let id = rest.trim();
            if !id.is_empty() {
                event_id = Some(id.to_owned());
            }
        }
        // Comments (`: keepalive`) and retry hints are ignored.
    }
    if !data.is_empty() {
        let name = if event_name.is_empty() {
            "message".to_owned()
        } else {
            event_name.clone()
        };
        let _ = tx.send(RemoteEvent {
            id: event_id,
            name,
            event: parse_event(&event_name, &data),
        });
    }
}

fn parse_event(event_name: &str, data: &str) -> UiEvent {
    if let Ok(event) = serde_json::from_str::<UiEvent>(data) {
        return event;
    }
    match event_name {
        "snapshot" => {
            if let Ok(snapshot) = serde_json::from_str::<PanelSnapshot>(data) {
                return UiEvent::Snapshot(snapshot);
            }
        }
        "status" => {
            if let Ok(status) = serde_json::from_str::<UiStatus>(data) {
                return UiEvent::Status(status);
            }
        }
        "pool" if let Ok(pool) = serde_json::from_str(data) => {
            return UiEvent::Pool(pool);
        }
        "request" => {
            if let Ok(row) = serde_json::from_str(data) {
                return UiEvent::Request(row);
            }
        }
        "usage" => {
            if let Ok(usage) = serde_json::from_str::<UsageEvent>(data) {
                return UiEvent::Usage(usage);
            }
        }
        "gap" => {
            if let Ok(gap) = serde_json::from_str::<Gap>(data) {
                return UiEvent::Gap(gap);
            }
        }
        "log" => {
            if let Some(entry) = parse_contract_log(data) {
                return UiEvent::Log(entry);
            }
        }
        _ => {}
    }
    if let Ok(entry) = serde_json::from_str::<LogEntry>(data) {
        return UiEvent::Log(entry);
    }
    UiEvent::Notice(crate::model::Notice {
        level: LogLevel::Info,
        message: if event_name.is_empty() {
            data.to_owned()
        } else {
            format!("{event_name}: {data}")
        },
    })
}

fn parse_contract_log(data: &str) -> Option<LogEntry> {
    #[derive(Deserialize)]
    struct WireLog {
        #[serde(default)]
        level: String,
        #[serde(default)]
        line: String,
    }
    let wire: WireLog = serde_json::from_str(data).ok()?;
    let level = match wire.level.to_ascii_lowercase().as_str() {
        "trace" => LogLevel::Trace,
        "debug" => LogLevel::Debug,
        "warn" | "warning" => LogLevel::Warn,
        "error" => LogLevel::Error,
        _ => LogLevel::Info,
    };
    Some(LogEntry {
        ts_ms: crate::model::now_ms(),
        level,
        target: "daemon".to_owned(),
        message: wire.line,
    })
}

pub fn next_backoff_ms(attempt: u32) -> u64 {
    const START_MS: u64 = 1_000;
    const MAX_MS: u64 = 30_000;
    START_MS.saturating_mul(1_u64 << attempt.min(5)).min(MAX_MS)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{LogEntry, LogLevel, UiAction};

    #[test]
    fn sse_parses_tagged_and_contract_frames() {
        let log = LogEntry {
            ts_ms: 42,
            level: LogLevel::Warn,
            target: "pool".into(),
            message: "hot".into(),
        };
        let typed = serde_json::json!({"type": "log", "data": log});
        match parse_event("", &typed.to_string()) {
            UiEvent::Log(e) => assert_eq!(e.message, "hot"),
            other => panic!("unexpected {other:?}"),
        }
        match parse_event("log", r#"{"level":"error","line":"boom"}"#) {
            UiEvent::Log(e) => {
                assert_eq!(e.level, LogLevel::Error);
                assert_eq!(e.message, "boom");
            }
            other => panic!("unexpected {other:?}"),
        }
        match parse_event(
            "status",
            r#"{"daemon":"arouter","version":"0.1.0","providers":2}"#,
        ) {
            UiEvent::Status(s) => {
                assert_eq!(s.daemon, "arouter");
                assert_eq!(s.providers, 2);
            }
            other => panic!("unexpected {other:?}"),
        }
        match parse_event("gap", r#"{"dropped_before":10,"oldest":42}"#) {
            UiEvent::Gap(g) => {
                assert_eq!(g.dropped_before, 10);
                assert_eq!(g.oldest, 42);
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn action_serializes_with_tag_and_all_variants_are_known() {
        let actions = [
            UiAction::RotatePool,
            UiAction::RedrawPool,
            UiAction::ReloadBook,
            UiAction::TestProvider { name: "p".into() },
            UiAction::RevokeKey { name: "k".into() },
            UiAction::SetKeyQuota {
                name: "k".into(),
                tokens: 1,
                reqs: 2,
                budget_cents: 3,
            },
            UiAction::UpsertProvider {
                name: "p".into(),
                base_url: "https://example.test/v1".into(),
                models: vec!["m".into()],
                api_keys: vec![],
                transport: "gate".into(),
                proxy: None,
                auth_mode: None,
                user_agent: None,
                headers: None,
                disabled_models: None,
                model_reasoning: None,
                timeout_s: None,
                responses_api: None,
                responses_models: None,
                key_swap: None,
                error_policy: None,
            },
            UiAction::DeleteProvider { name: "p".into() },
            UiAction::ClearLogs {
                kind: String::new(),
            },
        ];
        let values = actions
            .iter()
            .map(|a| serde_json::to_value(a).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(values[0]["action"], "rotate_pool");
        assert_eq!(values[1]["action"], "redraw_pool");
        assert_eq!(values[2]["action"], "reload_book");
        assert_eq!(values[3]["action"], "test_provider");
        assert_eq!(values[4]["action"], "revoke_key");
        assert_eq!(values[5]["action"], "set_key_quota");
        assert_eq!(values[6]["action"], "upsert_provider");
        assert_eq!(values[7]["action"], "delete_provider");
        assert_eq!(values[8]["action"], "clear_logs");
    }

    #[test]
    fn backoff_is_exponential_and_capped() {
        assert_eq!(next_backoff_ms(0), 1_000);
        assert_eq!(next_backoff_ms(1), 2_000);
        assert_eq!(next_backoff_ms(2), 4_000);
        assert_eq!(next_backoff_ms(3), 8_000);
        assert_eq!(next_backoff_ms(4), 16_000);
        assert_eq!(next_backoff_ms(5), 30_000);
        assert_eq!(next_backoff_ms(99), 30_000);
    }

    #[test]
    fn action_error_body_keeps_supported_list() {
        let result = parse_action_body(
            400,
            r#"{"error":"invalid action: nope","supported":["rotate_pool","clear_logs"]}"#,
            "nope",
        )
        .unwrap();
        assert!(!result.ok);
        assert!(result.message.contains("invalid action"));
        assert_eq!(result.supported, vec!["rotate_pool", "clear_logs"]);
    }

    #[test]
    fn http_client_gets_snapshot_streams_sse_and_posts_action() {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        // A local stub on an ephemeral loopback port: no live daemon, no
        // fixed test port. It answers exactly the four UI API calls.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let snapshot = PanelSnapshot {
            generated_at_ms: 99,
            app_version: "stub".into(),
            providers: vec![crate::model::ProviderView {
                name: "mock".into(),
                ..Default::default()
            }],
            unavailable: vec!["pool: not wired".into()],
            ..Default::default()
        };
        let snapshot_json = serde_json::to_string(&snapshot).unwrap();
        let server = std::thread::spawn(move || {
            for _ in 0..4 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buf = Vec::new();
                let mut chunk = [0_u8; 2048];
                loop {
                    let n = stream.read(&mut chunk).unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    let Some(head_end) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                        continue;
                    };
                    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                    let len = head
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().ok())?
                        })
                        .unwrap_or(0);
                    if buf.len() >= head_end + 4 + len {
                        break;
                    }
                }
                let head_end = buf.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
                let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                let first_line = head.lines().next().unwrap_or("");
                let path = first_line
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("")
                    .to_owned();
                let has_auth = head
                    .lines()
                    .any(|line| line.eq_ignore_ascii_case("authorization: bearer test-token"));
                let has_cursor = head
                    .lines()
                    .any(|line| line.eq_ignore_ascii_case("last-event-id: 7"));
                let (status, content_type, body) = if path == SNAPSHOT_PATH && !has_auth {
                    (
                        "401 Unauthorized",
                        "application/json",
                        r#"{"error":"missing or invalid bearer token"}"#.to_string(),
                    )
                } else if path == SNAPSHOT_PATH {
                    ("200 OK", "application/json", snapshot_json.clone())
                } else if path == ACTIONS_PATH {
                    assert!(first_line.starts_with("POST "));
                    assert!(has_auth);
                    (
                        "200 OK",
                        "application/json",
                        "{\"ok\":true,\"message\":\"stub action\"}".to_string(),
                    )
                } else if path.starts_with(EVENTS_PATH) {
                    assert!(has_auth);
                    assert!(path.ends_with("?since=7"), "cursor query: {path}");
                    assert!(has_cursor, "Last-Event-ID header");
                    (
                        "200 OK",
                        "text/event-stream",
                        "id: 8\nevent: log\ndata: {\"level\":\"warn\",\"line\":\"stub\"}\n\n"
                            .to_string(),
                    )
                } else {
                    ("404 Not Found", "text/plain", "missing".to_string())
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).unwrap();
                stream.shutdown(std::net::Shutdown::Both).unwrap();
            }
        });

        let api = HttpApi::with_token(&base, "test-token");
        assert_eq!(api.snapshot_http_status().unwrap(), 401);
        let got = api.snapshot().unwrap();
        assert_eq!(got.generated_at_ms, 99);
        assert_eq!(got.unavailable, vec!["pool: not wired"]);
        let mut stream = api.events(Some("7")).unwrap();
        let frame = stream
            .next_timeout(Duration::from_secs(2))
            .expect("sse event");
        assert_eq!(frame.id.as_deref(), Some("8"));
        assert_eq!(frame.name, "log");
        match frame.event {
            UiEvent::Log(entry) => assert_eq!(entry.message, "stub"),
            other => panic!("unexpected event {other:?}"),
        }
        let result = api.action(&UiAction::ReloadBook).unwrap();
        assert!(result.ok);
        assert_eq!(result.message, "stub action");
        server.join().unwrap();
    }
}
