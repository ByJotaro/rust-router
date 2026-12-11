//! Panel SSE contract (docs/CONTRACTS.md 0.6 / 3.2): monotonic `id:` cursors,
//! `since`/`Last-Event-ID` replay, status/request/usage/log frames and a `gap`
//! frame when the bounded replay ring has evicted the requested cursor.
//!
//! Local ports only (29000-29999), unique `D:/OMP_TMP` data roots; the mock
//! upstream is the in-crate provider.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::Router;
use bytes::Bytes;
use http::header::{AUTHORIZATION, CONTENT_TYPE};
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use rr_gateway::ledger::MemoryLedger;
use rr_gateway::mock;
use rr_gateway::ui_api::EVENT_RING_CAP;
use rr_gateway::{Config, Gateway, ProviderConfig, StoreLedger};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const UI_TOKEN: &str = "ui-secret";
const READ_TIMEOUT: Duration = Duration::from_secs(10);

static NEXT_PORT: AtomicU16 = AtomicU16::new(29500);
static NEXT_ROOT: AtomicU64 = AtomicU64::new(0);

async fn spawn(app: Router) -> SocketAddr {
    for _ in 0..200 {
        let port = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
        if port >= 29600 {
            NEXT_PORT.store(29500, Ordering::Relaxed);
            continue;
        }
        if let Ok(listener) = TcpListener::bind(("127.0.0.1", port)).await {
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            return addr;
        }
    }
    panic!("no free test port in 29500-29599");
}

fn unique_root(label: &str) -> PathBuf {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let seq = NEXT_ROOT.fetch_add(1, Ordering::Relaxed);
    let root = PathBuf::from("D:/OMP_TMP").join(format!(
        "rr-gateway-{label}-{}-{stamp}-{seq}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn config(mock_addr: SocketAddr, root: &Path) -> Config {
    Config {
        listen: None,
        admin_token: None,
        ui_token: Some(UI_TOKEN.into()),
        api_keys: Vec::new(),
        virtual_keys: Vec::new(),
        control: Default::default(),
        ui_listen: None,
        data_root: root.display().to_string(),
        providers: vec![ProviderConfig {
            name: "mock".into(),
            base_url: format!("http://{mock_addr}/v1"),
            models: vec!["mock-text".into()],
            api_keys: Vec::new(),
            transport: "direct".into(),
            proxy: None,
            ..ProviderConfig::default()
        }],
        mock: false,
        mock_listen: None,
        ledger: String::new(),
        pool_url: None,
        pool_token: None,
        prices: Default::default(),
        pool_static: Vec::new(),
        ..Default::default()
    }
}

struct Stand {
    gateway: SocketAddr,
    ui: SocketAddr,
    gw: Arc<Gateway>,
    root: PathBuf,
}

impl Drop for Stand {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

async fn stand(label: &str, with_store: bool) -> Stand {
    let mock_addr = spawn(mock::mock_app()).await;
    let root = unique_root(label);
    let cfg = config(mock_addr, &root);
    let gw = if with_store {
        let store = Arc::new(StoreLedger::open_in_memory().unwrap());
        Gateway::new_with_store(cfg, store.clone(), Some(store))
    } else {
        Gateway::new(cfg, Arc::new(MemoryLedger::new()))
    };
    let gateway = spawn(gw.app()).await;
    let ui = spawn(gw.ui_app()).await;
    Stand {
        gateway,
        ui,
        gw,
        root,
    }
}

async fn post_json(
    addr: SocketAddr,
    path: &str,
    token: Option<&str>,
    body: Value,
) -> (StatusCode, Value) {
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let mut builder = Request::builder()
        .method("POST")
        .uri(format!("http://{addr}{path}"))
        .header(CONTENT_TYPE, "application/json");
    if let Some(token) = token {
        builder = builder.header(AUTHORIZATION, format!("Bearer {token}"));
    }
    let resp = tokio::time::timeout(
        Duration::from_secs(30),
        client.request(
            builder
                .body(Full::new(Bytes::from(body.to_string())))
                .unwrap(),
        ),
    )
    .await
    .expect("request timed out")
    .expect("request failed");
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

/// One decoded SSE frame.
#[derive(Debug)]
struct WireEvent {
    id: u64,
    name: String,
    data: Value,
}

struct SseReader {
    stream: TcpStream,
    raw: Vec<u8>,
    body: Vec<u8>,
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

impl SseReader {
    async fn connect(addr: SocketAddr, query: &str, last_event_id: Option<u64>) -> Self {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let mut request = format!(
            "GET /api/v1/ui/events{query} HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer {UI_TOKEN}\r\nAccept: text/event-stream\r\n\r\n"
        );
        if let Some(id) = last_event_id {
            request = request.replace(
                "Accept: text/event-stream\r\n",
                &format!("Accept: text/event-stream\r\nLast-Event-ID: {id}\r\n"),
            );
        }
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut reader = Self {
            stream,
            raw: Vec::new(),
            body: Vec::new(),
        };
        loop {
            if let Some(pos) = find(&reader.raw, b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&reader.raw[..pos]).to_string();
                assert!(head.starts_with("HTTP/1.1 200"), "{head}");
                reader.raw.drain(..pos + 4);
                reader.decode_chunks();
                return reader;
            }
            reader.fill().await;
        }
    }

    async fn fill(&mut self) {
        let mut chunk = [0u8; 16 * 1024];
        let n = tokio::time::timeout(READ_TIMEOUT, self.stream.read(&mut chunk))
            .await
            .expect("SSE read timed out")
            .expect("SSE read failed");
        assert!(n > 0, "SSE stream closed early");
        self.raw.extend_from_slice(&chunk[..n]);
        self.decode_chunks();
    }

    /// Decode complete HTTP/1.1 chunked-body frames (`axum` streams with an
    /// unknown length, so the SSE bytes arrive chunk-framed).
    fn decode_chunks(&mut self) {
        loop {
            let Some(line_end) = find(&self.raw, b"\r\n") else {
                return;
            };
            let line = String::from_utf8_lossy(&self.raw[..line_end]).to_string();
            let size_text = line.split(';').next().unwrap_or("").trim();
            let Ok(size) = usize::from_str_radix(size_text, 16) else {
                return;
            };
            let start = line_end + 2;
            if self.raw.len() < start + size + 2 {
                return;
            }
            self.body.extend_from_slice(&self.raw[start..start + size]);
            self.raw.drain(..start + size + 2);
        }
    }

    async fn next_event(&mut self) -> WireEvent {
        loop {
            if let Some(pos) = find(&self.body, b"\n\n") {
                let block = String::from_utf8_lossy(&self.body[..pos]).to_string();
                self.body.drain(..pos + 2);
                if let Some(event) = parse_block(&block) {
                    return event;
                }
                continue;
            }
            self.fill().await;
        }
    }
}

fn parse_block(block: &str) -> Option<WireEvent> {
    let mut id = None;
    let mut name = None;
    let mut data = String::new();
    for line in block.lines() {
        if line.is_empty() || line.starts_with(':') {
            continue;
        }
        if let Some(value) = line.strip_prefix("id: ") {
            id = Some(value.trim().parse::<u64>().expect("numeric frame id"));
        } else if let Some(value) = line.strip_prefix("event: ") {
            name = Some(value.trim().to_string());
        } else if let Some(value) = line.strip_prefix("data: ") {
            data.push_str(value);
        }
    }
    let name = name?;
    let id = id.unwrap_or_else(|| panic!("frame '{name}' has no id: {block}"));
    let data = serde_json::from_str(&data)
        .unwrap_or_else(|e| panic!("frame '{name}' data is not JSON ({e}): {data}"));
    Some(WireEvent { id, name, data })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sse_connect_has_cursor_and_reports_action_log_request_usage() {
    let stand = stand("sse-basic", true).await;

    let mut sse = SseReader::connect(stand.ui, "", None).await;
    let snapshot = sse.next_event().await;
    assert_eq!(snapshot.name, "snapshot");
    assert_eq!(snapshot.id, 1, "every frame gets a monotonic cursor");
    let status = sse.next_event().await;
    assert_eq!(status.name, "status");
    assert_eq!(status.id, 2);
    assert_eq!(status.data["daemon"], "arouter");
    assert!(
        !status.data["version"]
            .as_str()
            .unwrap_or_default()
            .is_empty(),
        "{:?}",
        status.data
    );

    let mut last_id = status.id;
    let mut check = |event: &WireEvent| {
        assert!(
            event.id > last_id,
            "frame ids must increase: {} after {} ({})",
            event.id,
            last_id,
            event.name
        );
        last_id = event.id;
    };

    // A panel action must surface as a `log` event.
    let (code, result) = post_json(
        stand.ui,
        "/api/v1/ui/actions",
        Some(UI_TOKEN),
        json!({"action": "clear_logs"}),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{result}");
    let mut action_log = None;
    for _ in 0..20 {
        let event = sse.next_event().await;
        check(&event);
        if event.name == "log" {
            let message = event.data["data"]["message"]
                .as_str()
                .or_else(|| event.data["message"].as_str())
                .unwrap_or_default()
                .to_string();
            if message.contains("action result: log ring cleared") {
                action_log = Some(event);
                break;
            }
        }
    }
    assert!(action_log.is_some(), "action did not emit a log event");

    // A completed gateway request must emit `request` (after the ledger write)
    // and the daily `usage` row it updated.
    let (code, body) = post_json(
        stand.gateway,
        "/v1/chat/completions",
        None,
        json!({"model": "mock-text", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{body}");
    assert_eq!(
        body["choices"][0]["message"]["content"],
        "MOCK_OK non-stream"
    );

    let mut request = None;
    let mut usage = None;
    for _ in 0..40 {
        let event = sse.next_event().await;
        check(&event);
        match event.name.as_str() {
            "request" => {
                assert_eq!(event.data["model"], "mock-text", "{:?}", event.data);
                assert_eq!(event.data["requested_model"], "mock-text");
                assert_eq!(event.data["provider"], "mock");
                assert_eq!(event.data["status"], "ok");
                assert_eq!(event.data["http_status"], 200);
                assert_eq!(event.data["path"], "/v1/chat/completions");
                assert_eq!(event.data["prompt"], 10);
                assert_eq!(event.data["completion"], 5);
                assert!(
                    event.data["rid"]
                        .as_str()
                        .unwrap_or_default()
                        .starts_with("gw-"),
                    "{:?}",
                    event.data
                );
                request = Some(event);
            }
            "usage" => {
                let day = event.data["day"].as_str().unwrap_or_default();
                assert_eq!(day.len(), 10, "day is YYYY-MM-DD: {day}");
                assert!(
                    event.data["requests"].as_u64().unwrap_or(0) >= 1,
                    "{:?}",
                    event.data
                );
                assert!(
                    event.data["prompt_tokens"].as_u64().unwrap_or(0) >= 10,
                    "{:?}",
                    event.data
                );
                usage = Some(event);
            }
            _ => {}
        }
        if request.is_some() && usage.is_some() {
            break;
        }
    }
    assert!(request.is_some(), "no request event after a completed turn");
    assert!(usage.is_some(), "no usage event after a completed turn");

    // A provider-table change is a status change; the frame is coalesced to
    // the 1 Hz status ticker instead of firing per request.
    let providers_before = status.data["providers"].as_u64().unwrap_or(0);
    let (code, result) = post_json(
        stand.ui,
        "/api/v1/ui/actions",
        Some(UI_TOKEN),
        json!({
            "action": "upsert_provider",
            "name": "extra",
            "base_url": "http://127.0.0.1:1/v1",
            "models": ["extra-model"],
            "api_keys": [],
            "transport": "direct"
        }),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{result}");
    let mut changed = None;
    for _ in 0..12 {
        let event = tokio::time::timeout(Duration::from_secs(4), sse.next_event())
            .await
            .unwrap_or_else(|_| panic!("no status frame after a provider change"));
        check(&event);
        if event.name == "status" {
            let providers = event.data["providers"].as_u64().unwrap_or(0);
            if providers > providers_before {
                changed = Some(providers);
                break;
            }
        }
    }
    assert_eq!(
        changed,
        Some(providers_before + 1),
        "status did not reflect the new provider table"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sse_reconnect_replays_missed_events_exactly_once() {
    let stand = stand("sse-replay", false).await;

    let mut first = SseReader::connect(stand.ui, "", None).await;
    let snapshot = first.next_event().await;
    assert_eq!(snapshot.name, "snapshot");
    let status = first.next_event().await;
    assert_eq!(status.name, "status");
    let resume_from = status.id;
    drop(first);

    for i in 0..5 {
        stand.gw.log(
            rr_gateway::ui_api::LogLevel::Info,
            "test",
            format!("missed-{i}"),
        );
    }

    // The header must win over `since=0` (contract 0.6).
    let mut second = SseReader::connect(stand.ui, "?since=0", Some(resume_from)).await;
    let mut seen = Vec::new();
    let mut ids = Vec::new();
    for _ in 0..5 {
        let event = second.next_event().await;
        assert_eq!(event.name, "log", "{event:?}");
        seen.push(
            event.data["data"]["message"]
                .as_str()
                .or_else(|| event.data["message"].as_str())
                .unwrap_or_default()
                .to_string(),
        );
        ids.push(event.id);
    }
    assert_eq!(
        ids[0],
        resume_from + 1,
        "replay starts right after the cursor"
    );
    for pair in ids.windows(2) {
        assert!(pair[1] > pair[0], "replay ids increase: {ids:?}");
    }
    let mut unique = seen.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), 5, "each missed event exactly once: {seen:?}");
    for i in 0..5 {
        assert_eq!(
            seen.iter().filter(|m| *m == &format!("missed-{i}")).count(),
            1,
            "{seen:?}"
        );
    }

    // The replay is followed by the fresh initial frames; a new live event
    // then arrives once with its own cursor.
    let mut last_initial = 0;
    for _ in 0..2 {
        let event = second.next_event().await;
        assert!(
            event.name == "snapshot" || event.name == "status",
            "{event:?}"
        );
        assert!(event.id > *ids.last().unwrap());
        last_initial = event.id;
    }
    stand
        .gw
        .log(rr_gateway::ui_api::LogLevel::Info, "test", "live-1");
    let live = second.next_event().await;
    assert_eq!(live.name, "log");
    assert!(
        live.id > last_initial,
        "live frame id {} > {last_initial}",
        live.id
    );
    let live_message = live.data["data"]["message"]
        .as_str()
        .or_else(|| live.data["message"].as_str())
        .unwrap_or_default();
    assert_eq!(live_message, "live-1");
    // No duplicate of the live frame is queued behind it.
    stand
        .gw
        .log(rr_gateway::ui_api::LogLevel::Info, "test", "live-2");
    let next = second.next_event().await;
    assert_eq!(next.name, "log");
    assert!(
        next.data["data"]["message"]
            .as_str()
            .or_else(|| next.data["message"].as_str())
            .unwrap_or_default()
            == "live-2",
        "second live frame follows exactly once: {next:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sse_overflow_emits_gap_then_starts_at_oldest_retained() {
    let stand = stand("sse-gap", false).await;

    let mut first = SseReader::connect(stand.ui, "", None).await;
    let snapshot = first.next_event().await;
    assert_eq!(snapshot.name, "snapshot");
    let status = first.next_event().await;
    assert_eq!(status.name, "status");
    let cursor = status.id;
    drop(first);

    let total = EVENT_RING_CAP + 8;
    for i in 0..total {
        stand.gw.log(
            rr_gateway::ui_api::LogLevel::Info,
            "test",
            format!("fill-{i}"),
        );
    }

    let mut second = SseReader::connect(stand.ui, "", Some(cursor)).await;
    let gap = second.next_event().await;
    assert_eq!(gap.name, "gap", "overflow must announce the lost window");
    assert_eq!(gap.data["dropped_before"], cursor);
    let oldest = gap.data["oldest"].as_u64().unwrap();
    assert_eq!(gap.id + 1, oldest, "gap cursor is the newest evicted id");
    assert!(oldest > cursor + 1, "the gap is real: oldest {oldest}");

    let mut previous = gap.id;
    let mut replayed = 0usize;
    for _ in 0..EVENT_RING_CAP {
        let event = second.next_event().await;
        assert_eq!(event.name, "log", "replay frame {replayed}: {event:?}");
        if replayed == 0 {
            assert_eq!(event.id, oldest, "replay starts at the oldest retained id");
        }
        assert!(
            event.id > previous,
            "replay ids increase: {} after {previous}",
            event.id
        );
        previous = event.id;
        replayed += 1;
    }
    assert_eq!(replayed, EVENT_RING_CAP, "the ring stays bounded");
    let snapshot = second.next_event().await;
    assert_eq!(snapshot.name, "snapshot");
    assert_eq!(snapshot.id, previous + 1);
}
