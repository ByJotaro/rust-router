//! Authenticated UI API for the native panel.
//!
//! The panel contract is owned by `rr-ui::model`; the wire shape is mirrored
//! here (the server must not depend on the egui shell). Keep the derives and
//! serde attributes in lockstep. One additive field (`unavailable`) tells the
//! panel which subsystems are not wired yet instead of faking healthy zeros.
//!
//! Surface (Bearer `admin_token`):
//! * `GET  /api/v1/ui/snapshot`
//! * `GET  /api/v1/ui/events`  (SSE: `UiEvent` JSON in `data:` frames)
//! * `POST /api/v1/ui/actions` (`UiAction` JSON -> `ActionResult` JSON)

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::{to_bytes, Body};
use axum::extract::{Request, State};
use axum::http::header::{ACCEPT, AUTHORIZATION, CACHE_CONTROL, CONNECTION, CONTENT_TYPE};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::{get, post};
use axum::Router as AxumRouter;
use bytes::Bytes;
use futures_util::stream;
use http_body_util::Full;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client as HyperClient;
use hyper_util::rt::TokioExecutor;
use rr_common::LaneState;
use rr_control::{BreakerState, NewKey, QuotaLimits};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::broadcast;

use crate::router::ProviderConfig;
use crate::server::Gateway;

pub const SNAPSHOT_PATH: &str = "/api/v1/ui/snapshot";
pub const EVENTS_PATH: &str = "/api/v1/ui/events";
pub const ACTIONS_PATH: &str = "/api/v1/ui/actions";

/// Newest request-journal rows included in a snapshot. The panel renders the
/// tail; the SSE stream carries live turns.
const REQUEST_HISTORY_LIMIT: u32 = 200;

// ---------------------------------------------------------------------------
// Wire model (mirror of rr-ui::model; keep in sync)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PanelSnapshot {
    pub generated_at_ms: i64,
    pub app_version: String,
    pub gateway: GatewayStats,
    pub pool: PoolView,
    pub providers: Vec<ProviderView>,
    pub keys: Vec<KeyView>,
    pub requests: Vec<RequestRow>,
    pub logs: Vec<LogEntry>,
    pub series: Vec<SeriesPoint>,
    pub settings: SettingsView,
    /// Additive to the panel model: named subsystems this build cannot
    /// report. The panel ignores unknown fields, so this never breaks it.
    pub unavailable: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct GatewayStats {
    pub requests_total: u64,
    pub requests_5m: u64,
    pub errors_5m: u64,
    pub tokens_in: u64,
    pub tokens_out: u64,
    pub cost_cents: u64,
    pub latency_p95_ms: u64,
    pub active_requests: u32,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PoolView {
    pub up: usize,
    pub total: usize,
    pub unique_groups: usize,
    pub acquire_ok: u64,
    pub acquire_fail: u64,
    pub rotate_total: u64,
    pub lanes: Vec<LaneView>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct LaneView {
    pub id: String,
    pub proxy: String,
    pub public_ip: String,
    pub group64: String,
    pub state: LaneState,
    pub score: f64,
    pub last_ok_ms: Option<i64>,
    pub last_error: String,
    pub requests: u64,
}

impl Default for LaneView {
    fn default() -> Self {
        Self {
            id: String::new(),
            proxy: String::new(),
            public_ip: String::new(),
            group64: String::new(),
            state: LaneState::Starting,
            score: 0.0,
            last_ok_ms: None,
            last_error: String::new(),
            requests: 0,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderState {
    #[default]
    Unknown,
    Ok,
    Degraded,
    Down,
    Disabled,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ProviderView {
    pub name: String,
    pub kind: String,
    pub base_url: String,
    pub state: ProviderState,
    pub egress: String,
    pub models: Vec<String>,
    pub keys_total: usize,
    pub keys_healthy: usize,
    pub requests: u64,
    pub errors: u64,
    pub latency_ms: u64,
    pub breaker: String,
    pub breaker_until_s: i64,
    pub breaker_failures: u32,
    pub last_err: String,
    pub disabled_models: Vec<String>,
    pub keys: Vec<ProviderKeyView>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ProviderKeyView {
    pub id: String,
    pub masked: String,
    pub enabled: bool,
    /// True when this key is the provider default: `Router::call` tries it
    /// first. Exactly one key carries the flag while the provider has keys.
    pub default: bool,
    /// Per-key proxy. Empty when the runtime has no per-key proxy hop (the
    /// provider-level gate proxy remains the only applied egress).
    pub proxy: String,
    pub requests: u64,
    pub errors: u64,
    pub last_used_ms: Option<i64>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct KeyView {
    pub name: String,
    pub masked: String,
    pub models: Vec<String>,
    pub revoked: bool,
    pub no_log: bool,
    pub quota_tokens: i64,
    pub quota_reqs: i64,
    pub budget_cents: i64,
    pub usage_tokens: i64,
    pub usage_reqs: i64,
    pub usage_cents: i64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Trace,
    Debug,
    #[default]
    Info,
    Warn,
    Error,
    #[serde(other)]
    Unknown,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct LogEntry {
    pub ts_ms: i64,
    pub level: LogLevel,
    pub target: String,
    pub message: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct SeriesPoint {
    pub ts_ms: i64,
    pub requests: u32,
    pub errors: u32,
    pub pool_up: u32,
    pub tokens: u64,
}

/// One gateway request as the panel's request log sees it (contract 3.2
/// `request`, mirror of `rr_ui::model::RequestRow`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RequestRow {
    pub id: i64,
    /// ISO-8601 when the source has it; live frames carry `ts_ms` instead.
    pub ts: String,
    pub ts_ms: i64,
    pub rid: String,
    pub model: String,
    pub requested_model: String,
    pub provider: String,
    pub lane_id: String,
    pub public_ip: String,
    pub duration_ms: u64,
    pub prompt: u64,
    pub completion: u64,
    pub status: String,
    pub http_status: u16,
    pub error: String,
    pub method: String,
    pub path: String,
}

/// Daemon status frame (contract 3.3, mirror of `rr_ui::model::UiStatus`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct UiStatus {
    pub daemon: String,
    pub version: String,
    pub uptime_s: u64,
    pub gateway: String,
    pub config: String,
    pub hub_configured: bool,
    pub hub_online: bool,
    pub admin_configured: bool,
    pub providers: usize,
    pub models: usize,
    pub keys: usize,
    pub pool: Option<StatusPool>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct StatusPool {
    pub enabled: bool,
    pub backend: String,
    pub api_url: String,
    pub state: String,
    pub epoch: u64,
    pub up: usize,
    pub total: usize,
    pub unique_groups: usize,
}

/// Daily usage row changed (contract 3.2 `usage`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct UsageEvent {
    pub day: String,
    pub requests: u64,
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub cost_cents: u64,
}

/// Replay ring overflow (contract 0.6 `gap`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Gap {
    pub dropped_before: u64,
    pub oldest: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct SettingsView {
    pub data_root: String,
    pub gateway_addr: String,
    pub admin_addr: String,
    pub pool_addr: String,
    pub log_retention_days: u32,
    pub build: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "data", rename_all = "snake_case")]
pub enum UiEvent {
    Snapshot(Box<PanelSnapshot>),
    Gateway(GatewayStats),
    Pool(PoolView),
    Provider(ProviderView),
    Request(RequestRow),
    Log(LogEntry),
    Status(UiStatus),
    Usage(UsageEvent),
    Gap(Gap),
    Notice(Notice),
}

impl UiEvent {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Snapshot(_) => "snapshot",
            Self::Gateway(_) => "gateway",
            Self::Pool(_) => "pool",
            Self::Provider(_) => "provider",
            Self::Request(_) => "request",
            Self::Log(_) => "log",
            Self::Status(_) => "status",
            Self::Usage(_) => "usage",
            Self::Gap(_) => "gap",
            Self::Notice(_) => "notice",
        }
    }

    /// The `data:` payload. Contract 3.2 names the bare wire object for the
    /// status/request/usage/gap frames; the older frames keep the tagged
    /// envelope the panel has always consumed.
    fn payload(&self) -> String {
        match self {
            Self::Status(value) => serde_json::to_string(value),
            Self::Request(value) => serde_json::to_string(value),
            Self::Usage(value) => serde_json::to_string(value),
            Self::Gap(value) => serde_json::to_string(value),
            _ => serde_json::to_string(self),
        }
        .unwrap_or_else(|_| "{}".to_string())
    }
}

/// Replay ring capacity (contract 0.6: bounded, no unbounded memory).
pub const EVENT_RING_CAP: usize = 512;

/// One encoded SSE frame with its durable cursor.
#[derive(Clone, Debug)]
pub struct EventFrame {
    pub id: u64,
    pub name: &'static str,
    pub data: String,
}

impl EventFrame {
    fn new(id: u64, name: &'static str, data: String) -> Self {
        Self { id, name, data }
    }

    fn from_event(id: u64, event: &UiEvent) -> Self {
        Self::new(id, event.name(), event.payload())
    }

    /// `id` is the durable cursor; `data` is exactly one JSON object.
    pub fn encode(&self) -> Bytes {
        Bytes::from(format!(
            "id: {}\nevent: {}\ndata: {}\n\n",
            self.id, self.name, self.data
        ))
    }
}

struct EventRing {
    next_id: u64,
    ring: VecDeque<EventFrame>,
}

/// Monotonic SSE cursor + bounded replay ring + live fan-out.
///
/// Allocation, retention and `subscribe` all happen under one mutex, so a
/// reconnecting client cannot miss a frame between the replay window and the
/// live receiver.
pub struct EventHub {
    state: Mutex<EventRing>,
    tx: broadcast::Sender<EventFrame>,
}

impl Default for EventHub {
    fn default() -> Self {
        Self::new()
    }
}

impl EventHub {
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(EVENT_RING_CAP);
        Self {
            state: Mutex::new(EventRing {
                next_id: 0,
                ring: VecDeque::with_capacity(EVENT_RING_CAP),
            }),
            tx,
        }
    }

    /// Allocate the next id, retain the frame and fan it out live.
    pub fn publish(&self, event: UiEvent) {
        let mut state = lock(&self.state);
        let frame = Self::append(&mut state, &event);
        let _ = self.tx.send(frame);
    }

    fn append(state: &mut EventRing, event: &UiEvent) -> EventFrame {
        state.next_id = state.next_id.saturating_add(1);
        let frame = EventFrame::from_event(state.next_id, event);
        if state.ring.len() >= EVENT_RING_CAP {
            state.ring.pop_front();
        }
        state.ring.push_back(frame.clone());
        frame
    }

    /// Frames to send on connect, in order: optional gap, replay after
    /// `cursor`, then the per-connection initial frames. The live receiver is
    /// subscribed inside the same lock, so ordering stays monotonic.
    ///
    /// A fresh connection (no cursor) starts with the current snapshot/status
    /// and skips the retained backlog: the panel already loaded the snapshot
    /// over HTTP, and replaying 512 old frames before it would delay every
    /// first paint. Reconnects carry a cursor and get the missed frames.
    pub fn connect(
        &self,
        cursor: u64,
        initial: &[UiEvent],
    ) -> (Vec<EventFrame>, broadcast::Receiver<EventFrame>) {
        let mut state = lock(&self.state);
        let mut out = Vec::new();
        if cursor > 0 {
            match state.ring.front().map(|frame| frame.id) {
                Some(oldest) if cursor.saturating_add(1) < oldest => {
                    // The gap frame's id is the newest evicted cursor: the
                    // next replayed frame is `oldest`, so ids stay strictly
                    // increasing and reconnecting with this id resumes cleanly.
                    out.push(EventFrame::new(
                        oldest.saturating_sub(1),
                        "gap",
                        serde_json::to_string(&Gap {
                            dropped_before: cursor,
                            oldest,
                        })
                        .unwrap_or_default(),
                    ));
                }
                None if cursor < state.next_id => out.push(EventFrame::new(
                    state.next_id,
                    "gap",
                    serde_json::to_string(&Gap {
                        dropped_before: cursor,
                        oldest: state.next_id.saturating_add(1),
                    })
                    .unwrap_or_default(),
                )),
                _ => {}
            }
            out.extend(state.ring.iter().filter(|frame| frame.id > cursor).cloned());
        }
        for event in initial {
            out.push(Self::append(&mut state, event));
        }
        let rx = self.tx.subscribe();
        (out, rx)
    }

    /// Oldest retained cursor (or the next id when the ring is empty).
    pub fn oldest_id(&self) -> u64 {
        let state = lock(&self.state);
        state
            .ring
            .front()
            .map(|frame| frame.id)
            .unwrap_or_else(|| state.next_id.saturating_add(1))
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct StatusGate {
    last: Option<UiStatus>,
    at: Option<Instant>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Notice {
    pub level: LogLevel,
    pub message: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum UiAction {
    RotatePool,
    RedrawPool,
    ReloadBook,
    TestProvider {
        name: String,
    },
    RevokeKey {
        name: String,
    },
    SetKeyQuota {
        name: String,
        tokens: i64,
        reqs: i64,
        budget_cents: i64,
    },
    CreateKey {
        name: String,
        models: Vec<String>,
        tokens_per_day: i64,
        requests_per_day: i64,
        no_log: bool,
    },
    UpsertProvider {
        name: String,
        base_url: String,
        #[serde(default)]
        models: Vec<String>,
        #[serde(default)]
        api_keys: Vec<String>,
        #[serde(default)]
        transport: String,
        #[serde(default)]
        proxy: Option<String>,
    },
    DeleteProvider {
        name: String,
    },
    /// Append API keys to a provider pool. `keys` accepts the panel's raw
    /// text too: entries may hold newlines or commas and are split, trimmed
    /// and deduplicated before they reach the config.
    AddProviderKeys {
        #[serde(default)]
        provider: String,
        #[serde(default)]
        keys: Vec<String>,
    },
    /// Include or exclude one pool key without deleting it. The value of a
    /// disabled key is kept in the gateway key sidecar so it can be restored.
    SetProviderKeyEnabled {
        #[serde(default)]
        provider: String,
        #[serde(default)]
        key_id: String,
        #[serde(default)]
        enabled: bool,
    },
    /// Make one key the provider default: it moves to the front of
    /// `api_keys`, which is the order `Router::call` tries keys in.
    SetProviderKeyDefault {
        #[serde(default)]
        provider: String,
        #[serde(default)]
        key_id: String,
    },
    ClearLogs,
}

impl UiAction {
    pub fn name(&self) -> &'static str {
        match self {
            Self::RotatePool => "rotate_pool",
            Self::RedrawPool => "redraw_pool",
            Self::ReloadBook => "reload_book",
            Self::TestProvider { .. } => "test_provider",
            Self::RevokeKey { .. } => "revoke_key",
            Self::SetKeyQuota { .. } => "set_key_quota",
            Self::CreateKey { .. } => "create_key",
            Self::UpsertProvider { .. } => "upsert_provider",
            Self::DeleteProvider { .. } => "delete_provider",
            Self::AddProviderKeys { .. } => "add_provider_keys",
            Self::SetProviderKeyEnabled { .. } => "set_provider_key_enabled",
            Self::SetProviderKeyDefault { .. } => "set_provider_key_default",
            Self::ClearLogs => "clear_logs",
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ActionResult {
    pub ok: bool,
    pub message: String,
    #[serde(default)]
    pub secret: String,
    #[serde(default)]
    pub key_id: String,
}

impl ActionResult {
    pub fn ok(message: impl Into<String>) -> Self {
        Self {
            ok: true,
            message: message.into(),
            secret: String::new(),
            key_id: String::new(),
        }
    }

    pub fn err(message: impl Into<String>) -> Self {
        Self {
            ok: false,
            message: message.into(),
            secret: String::new(),
            key_id: String::new(),
        }
    }
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// Metrics
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct Sample {
    at: Instant,
    latency_ms: u64,
    error: bool,
}

/// Live gateway counters. The rolling window drives the panel's 5-minute
/// numbers and p95; totals only ever grow.
#[derive(Debug)]
pub struct GatewayMetrics {
    requests_total: AtomicU64,
    errors_total: AtomicU64,
    active: AtomicU32,
    tokens_in: AtomicU64,
    tokens_out: AtomicU64,
    samples: Mutex<VecDeque<Sample>>,
    buckets: Mutex<VecDeque<SeriesPoint>>,
}

impl Default for GatewayMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl GatewayMetrics {
    pub fn new() -> Self {
        Self {
            requests_total: AtomicU64::new(0),
            errors_total: AtomicU64::new(0),
            active: AtomicU32::new(0),
            tokens_in: AtomicU64::new(0),
            tokens_out: AtomicU64::new(0),
            samples: Mutex::new(VecDeque::with_capacity(1024)),
            buckets: Mutex::new(VecDeque::with_capacity(64)),
        }
    }

    /// Mark one client request in flight until the returned guard drops.
    pub fn begin(self: &Arc<Self>) -> ActiveGuard {
        self.active.fetch_add(1, Ordering::Relaxed);
        ActiveGuard {
            metrics: self.clone(),
        }
    }

    pub fn record(&self, elapsed: Duration, tokens_in: u64, tokens_out: u64, error: bool) {
        self.requests_total.fetch_add(1, Ordering::Relaxed);
        if error {
            self.errors_total.fetch_add(1, Ordering::Relaxed);
        }
        self.tokens_in.fetch_add(tokens_in, Ordering::Relaxed);
        self.tokens_out.fetch_add(tokens_out, Ordering::Relaxed);

        let latency_ms = elapsed.as_millis().min(u128::from(u64::MAX)) as u64;
        let now = Instant::now();
        {
            let mut samples = lock(&self.samples);
            samples.push_back(Sample {
                at: now,
                latency_ms,
                error,
            });
            while samples.len() > 8192 {
                samples.pop_front();
            }
            while samples
                .front()
                .is_some_and(|s| now.duration_since(s.at) > Duration::from_secs(300))
            {
                samples.pop_front();
            }
        }
        let minute_ms = now_ms() / 60_000 * 60_000;
        {
            let mut buckets = lock(&self.buckets);
            match buckets.back_mut() {
                Some(point) if point.ts_ms == minute_ms => {
                    point.requests = point.requests.saturating_add(1);
                    point.errors = point.errors.saturating_add(u32::from(error));
                    point.tokens = point
                        .tokens
                        .saturating_add(tokens_in.saturating_add(tokens_out));
                }
                _ => buckets.push_back(SeriesPoint {
                    ts_ms: minute_ms,
                    requests: 1,
                    errors: u32::from(error),
                    pool_up: 0,
                    tokens: tokens_in.saturating_add(tokens_out),
                }),
            }
            while buckets.len() > 60 {
                buckets.pop_front();
            }
        }
    }

    pub fn gateway_stats(&self) -> GatewayStats {
        let now = Instant::now();
        let mut requests_5m = 0u64;
        let mut errors_5m = 0u64;
        let mut latencies: Vec<u64> = Vec::new();
        {
            let mut samples = lock(&self.samples);
            while samples
                .front()
                .is_some_and(|s| now.duration_since(s.at) > Duration::from_secs(300))
            {
                samples.pop_front();
            }
            for sample in samples.iter() {
                requests_5m += 1;
                if sample.error {
                    errors_5m += 1;
                }
                latencies.push(sample.latency_ms);
            }
        }
        latencies.sort_unstable();
        let latency_p95_ms = if latencies.is_empty() {
            0
        } else {
            let idx = ((latencies.len() as f64 * 0.95).ceil() as usize)
                .saturating_sub(1)
                .min(latencies.len() - 1);
            latencies[idx]
        };
        GatewayStats {
            requests_total: self.requests_total.load(Ordering::Relaxed),
            requests_5m,
            errors_5m,
            tokens_in: self.tokens_in.load(Ordering::Relaxed),
            tokens_out: self.tokens_out.load(Ordering::Relaxed),
            cost_cents: 0,
            latency_p95_ms,
            active_requests: self.active.load(Ordering::Relaxed),
        }
    }

    pub fn series(&self) -> Vec<SeriesPoint> {
        lock(&self.buckets).iter().cloned().collect()
    }
}

pub struct ActiveGuard {
    metrics: Arc<GatewayMetrics>,
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.metrics.active.fetch_sub(1, Ordering::Relaxed);
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

// ---------------------------------------------------------------------------
// Log ring
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct LogRing {
    cap: usize,
    entries: Mutex<VecDeque<LogEntry>>,
}

impl LogRing {
    pub fn new(cap: usize) -> Self {
        Self {
            cap: cap.max(1),
            entries: Mutex::new(VecDeque::with_capacity(cap)),
        }
    }

    pub fn push(&self, entry: LogEntry) {
        let mut entries = lock(&self.entries);
        entries.push_back(entry);
        while entries.len() > self.cap {
            entries.pop_front();
        }
    }

    pub fn snapshot(&self, limit: usize) -> Vec<LogEntry> {
        let entries = lock(&self.entries);
        let skip = entries.len().saturating_sub(limit);
        entries.iter().skip(skip).cloned().collect()
    }

    pub fn clear(&self) {
        lock(&self.entries).clear();
    }
}

impl Default for LogRing {
    fn default() -> Self {
        Self::new(500)
    }
}

// ---------------------------------------------------------------------------
// Router + handlers
// ---------------------------------------------------------------------------

pub fn router(gw: Arc<Gateway>) -> AxumRouter {
    AxumRouter::new()
        .route(SNAPSHOT_PATH, get(snapshot))
        .route(EVENTS_PATH, get(events))
        .route(ACTIONS_PATH, post(actions))
        .route("/healthz", get(|| async { "ok" }))
        .with_state(gw)
}

async fn snapshot(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(resp) = authorize(&gw, req.headers()) {
        return resp;
    }
    json_response(StatusCode::OK, &gw.snapshot())
}

async fn events(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(resp) = authorize(&gw, req.headers()) {
        return resp;
    }
    let cursor = event_cursor(req.headers(), req.uri().query());
    let status = gw.status();
    gw.note_status(&status);
    let initial = [
        UiEvent::Snapshot(Box::new(gw.snapshot())),
        UiEvent::Status(status),
    ];
    let (pending, rx) = gw.events.connect(cursor, &initial);
    let mut ticker = tokio::time::interval_at(
        tokio::time::Instant::now() + Duration::from_secs(15),
        Duration::from_secs(15),
    );
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut status_ticker = tokio::time::interval_at(
        tokio::time::Instant::now() + Duration::from_secs(1),
        Duration::from_secs(1),
    );
    status_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let state = SseState {
        gw: gw.clone(),
        rx,
        pending: pending.into(),
        last_sent: 0,
        closed: false,
        ticker,
        status_ticker,
    };
    let body = stream::unfold(state, |mut st| async move {
        loop {
            if let Some(frame) = st.pending.pop_front() {
                st.last_sent = frame.id;
                return Some((Ok::<Bytes, std::io::Error>(frame.encode()), st));
            }
            if st.closed {
                return None;
            }
            tokio::select! {
                _ = st.status_ticker.tick() => {
                    // Coalesced status refresh: at most one status frame per
                    // second, and none at all when nothing but uptime moved.
                    st.gw.emit_status_if_changed();
                }
                _ = st.ticker.tick() => {
                    // Proxy keepalive; it deliberately carries no cursor.
                    return Some((Ok(Bytes::from_static(b": keepalive\n\n")), st));
                }
                received = st.rx.recv() => match received {
                    Ok(frame) => {
                        st.last_sent = frame.id;
                        return Some((Ok(frame.encode()), st));
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        // Drain what is still buffered so the gap cursor sits
                        // below every frame we are about to send.
                        let mut drained: VecDeque<EventFrame> = VecDeque::new();
                        loop {
                            match st.rx.try_recv() {
                                Ok(frame) => drained.push_back(frame),
                                Err(broadcast::error::TryRecvError::Empty) => break,
                                Err(broadcast::error::TryRecvError::Closed) => {
                                    st.closed = true;
                                    break;
                                }
                                Err(broadcast::error::TryRecvError::Lagged(_)) => continue,
                            }
                        }
                        let oldest = st.gw.events.oldest_id();
                        let next = drained
                            .front()
                            .map(|frame| frame.id)
                            .unwrap_or(oldest)
                            .max(st.last_sent);
                        let gap = Gap {
                            dropped_before: st.last_sent,
                            oldest,
                        };
                        st.pending = drained;
                        st.last_sent = next.saturating_sub(1).max(st.last_sent);
                        let data = serde_json::to_string(&gap).unwrap_or_default();
                        let frame = EventFrame::new(st.last_sent, "gap", data);
                        return Some((Ok(frame.encode()), st));
                    }
                    Err(broadcast::error::RecvError::Closed) => return None,
                },
            }
        }
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/event-stream")
        .header(CACHE_CONTROL, "no-cache")
        .header(CONNECTION, "keep-alive")
        .header("x-accel-buffering", "no")
        .body(Body::from_stream(body))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

struct SseState {
    gw: Arc<Gateway>,
    rx: broadcast::Receiver<EventFrame>,
    pending: VecDeque<EventFrame>,
    last_sent: u64,
    closed: bool,
    ticker: tokio::time::Interval,
    status_ticker: tokio::time::Interval,
}

/// `since` query or `Last-Event-ID` header; the header wins when both parse
/// (contract 0.6). Invalid/missing cursors start at the oldest retained event.
fn event_cursor(headers: &HeaderMap, query: Option<&str>) -> u64 {
    let header = headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok())
        .and_then(parse_cursor);
    let query = query
        .into_iter()
        .flat_map(|raw| raw.split('&'))
        .find_map(|pair| pair.strip_prefix("since="))
        .and_then(parse_cursor);
    header.or(query).unwrap_or(0)
}

fn parse_cursor(raw: &str) -> Option<u64> {
    raw.trim().parse::<u64>().ok()
}

async fn actions(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(resp) = authorize(&gw, req.headers()) {
        return resp;
    }
    const MAX_ACTION_BODY: usize = 1024 * 1024;
    let body = match to_bytes(req.into_body(), MAX_ACTION_BODY).await {
        Ok(body) => body,
        Err(e) => {
            return json_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                &json!({"error": format!("action body exceeds 1 MiB or could not be read: {e}")}),
            )
        }
    };
    let action: UiAction = match serde_json::from_slice(&body) {
        Ok(action) => action,
        Err(e) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({
                    "error": format!("invalid action: {e}"),
                    "supported": [
                        "rotate_pool", "redraw_pool", "reload_book", "test_provider",
                        "revoke_key", "set_key_quota", "create_key", "upsert_provider",
                        "delete_provider", "add_provider_keys", "set_provider_key_enabled",
                        "set_provider_key_default", "clear_logs"
                    ],
                }),
            )
        }
    };
    let result = gw.run_action(action).await;
    // A known action with no backend is not a silent success: answer 400
    // with an ActionResult the panel renders as a failure. A provider probe
    // that reached upstream and reported a bad status stays a 200 result.
    let status = if result.ok {
        StatusCode::OK
    } else if result.message.starts_with("unknown ")
        || result.message.contains(" unavailable:")
        || result.message.contains("not applied:")
        || result.message.contains("not deleted:")
    {
        StatusCode::BAD_REQUEST
    } else {
        StatusCode::OK
    };
    json_response(status, &result)
}

fn authorize(gw: &Gateway, headers: &HeaderMap) -> Result<(), Response> {
    let Some(expected) = gw.ui_token.as_deref().filter(|t| !t.is_empty()) else {
        return Err(json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            &json!({"error": "admin/UI API disabled: no ui_token configured"}),
        ));
    };
    let got = headers
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim);
    if got.is_some_and(|token| token_matches(expected, token)) {
        Ok(())
    } else {
        Err(json_response(
            StatusCode::UNAUTHORIZED,
            &json!({"error": "missing or invalid bearer token"}),
        ))
    }
}

fn token_matches(expected: &str, got: &str) -> bool {
    let a = expected.as_bytes();
    let b = got.as_bytes();
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn json_response<T: Serialize>(status: StatusCode, value: &T) -> Response {
    let body = serde_json::to_vec(value).unwrap_or_else(|_| b"{\"error\":\"encode\"}".to_vec());
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

// ---------------------------------------------------------------------------
// Snapshot + actions (Gateway methods live here to keep server.rs focused)
// ---------------------------------------------------------------------------

/// Per-provider key management that the provider overlay schema cannot carry:
/// the disabled key values and the explicit default key. `providers.yaml`
/// owns the live (enabled) key list; this sidecar owns the rest and lives
/// next to it in `data_root`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct ProviderKeyState {
    /// Hash id (`ProviderKeyView::id`) of the key the router tries first.
    default_key: String,
    /// Disabled key secrets by hash id. Raw values live only here and in
    /// `providers.yaml`; snapshots expose just [`mask`].
    disabled: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct ProviderKeyOverlay {
    providers: BTreeMap<String, ProviderKeyState>,
}

const PROVIDER_KEY_FILE: &str = "provider_keys.yaml";

/// Serializes read-modify-write of the sidecar; provider writes take their
/// own router lock, so both are only held for the duration of one action.
static PROVIDER_KEY_LOCK: Mutex<()> = Mutex::new(());
/// Sidecar state for gateways without `data_root` (process-only, mirroring
/// the router's in-memory provider table for the same configuration).
static PROVIDER_KEY_MEMORY: Mutex<Option<ProviderKeyOverlay>> = Mutex::new(None);

fn provider_key_id(key: &str) -> String {
    rr_control::hash_secret(key).as_str().to_string()
}

impl Gateway {
    fn provider_key_path(&self) -> Option<std::path::PathBuf> {
        let root = self.data_root.trim();
        (!root.is_empty()).then(|| std::path::Path::new(root).join(PROVIDER_KEY_FILE))
    }

    fn read_provider_key_overlay(&self) -> Result<ProviderKeyOverlay, String> {
        let Some(path) = self.provider_key_path() else {
            return Ok(lock(&PROVIDER_KEY_MEMORY).clone().unwrap_or_default());
        };
        match std::fs::read_to_string(&path) {
            Ok(raw) => serde_yaml::from_str(&raw)
                .map_err(|e| format!("{} is unreadable: {e}", path.display())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(ProviderKeyOverlay::default()),
            Err(e) => Err(format!("read {}: {e}", path.display())),
        }
    }

    fn write_provider_key_overlay(&self, overlay: &ProviderKeyOverlay) -> Result<(), String> {
        let Some(path) = self.provider_key_path() else {
            *lock(&PROVIDER_KEY_MEMORY) = Some(overlay.clone());
            return Ok(());
        };
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("create {}: {e}", parent.display()))?;
        }
        let raw =
            serde_yaml::to_string(overlay).map_err(|e| format!("serialize provider keys: {e}"))?;
        let tmp = path.with_extension(format!("yaml.tmp.{}", std::process::id()));
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options
            .open(&tmp)
            .map_err(|e| format!("write {}: {e}", tmp.display()))?;
        std::io::Write::write_all(&mut file, raw.as_bytes())
            .map_err(|e| format!("write {}: {e}", tmp.display()))?;
        match std::fs::rename(&tmp, &path) {
            Ok(()) => Ok(()),
            Err(rename_err) => {
                // Windows cannot replace an existing file with rename().
                if path.exists() {
                    std::fs::remove_file(&path)
                        .map_err(|e| format!("replace {}: {e}", path.display()))?;
                    std::fs::rename(&tmp, &path)
                        .map_err(|e| format!("write {}: {e}", path.display()))
                } else {
                    let _ = std::fs::remove_file(&tmp);
                    Err(format!("write {}: {rename_err}", path.display()))
                }
            }
        }
    }

    /// Append keys to one provider pool through the normal provider overlay
    /// write path. Adding a value that was previously disabled restores it.
    fn add_provider_keys(&self, provider: &str, keys: Vec<String>) -> ActionResult {
        let name = provider.trim();
        if name.is_empty() {
            return ActionResult::err("provider name is required");
        }
        let mut clean: Vec<String> = Vec::new();
        for raw in keys {
            for piece in raw.split([',', '\n', '\r']) {
                let piece = piece.trim();
                if !piece.is_empty() && !clean.iter().any(|k| k == piece) {
                    clean.push(piece.to_owned());
                }
            }
        }
        if clean.is_empty() {
            return ActionResult::err("no keys to add");
        }
        let _guard = lock(&PROVIDER_KEY_LOCK);
        let Some(mut provider_cfg) = self.router.provider(name) else {
            return ActionResult::err(format!("unknown provider {name:?}"));
        };
        let mut overlay = match self.read_provider_key_overlay() {
            Ok(overlay) => overlay,
            Err(e) => return ActionResult::err(format!("provider keys: {e}")),
        };
        let mut added = 0usize;
        let mut restored = 0usize;
        {
            let entry = overlay.providers.entry(name.to_string()).or_default();
            for secret in clean {
                let id = provider_key_id(&secret);
                if entry.disabled.remove(&id).is_some() {
                    if !provider_cfg
                        .api_keys
                        .iter()
                        .any(|k| k.trim() == secret.as_str())
                    {
                        provider_cfg.api_keys.push(secret);
                    }
                    restored += 1;
                    continue;
                }
                if provider_cfg
                    .api_keys
                    .iter()
                    .any(|k| k.trim() == secret.as_str())
                {
                    continue;
                }
                provider_cfg.api_keys.push(secret);
                added += 1;
            }
        }
        if added == 0 && restored == 0 {
            return ActionResult::ok(format!("{name}: no new keys"));
        }
        if let Err(e) = self.router.upsert_provider(provider_cfg) {
            return ActionResult::err(format!("{name}: keys not applied: {e}"));
        }
        if let Err(e) = self.write_provider_key_overlay(&overlay) {
            return ActionResult::err(format!("{name}: keys applied but state not saved: {e}"));
        }
        let mut message = format!("{name}: added {added}");
        if restored > 0 {
            message.push_str(&format!(", restored {restored}"));
        }
        ActionResult::ok(message)
    }

    /// Include/exclude one pool key. A disabled key leaves `api_keys` (so the
    /// router skips it) but its value stays in the sidecar for re-enabling.
    fn set_provider_key_enabled(
        &self,
        provider: &str,
        key_id: &str,
        enabled: bool,
    ) -> ActionResult {
        let name = provider.trim();
        let key_id = key_id.trim();
        if name.is_empty() || key_id.is_empty() {
            return ActionResult::err("provider and key id are required");
        }
        let _guard = lock(&PROVIDER_KEY_LOCK);
        let Some(mut provider_cfg) = self.router.provider(name) else {
            return ActionResult::err(format!("unknown provider {name:?}"));
        };
        let mut overlay = match self.read_provider_key_overlay() {
            Ok(overlay) => overlay,
            Err(e) => return ActionResult::err(format!("provider keys: {e}")),
        };
        let position = provider_cfg
            .api_keys
            .iter()
            .position(|key| provider_key_id(key) == key_id);
        let changed;
        {
            let entry = overlay.providers.entry(name.to_string()).or_default();
            if enabled {
                if position.is_some() {
                    return ActionResult::ok(format!("{name}: key {key_id} is already enabled"));
                }
                let Some(secret) = entry.disabled.remove(key_id) else {
                    return ActionResult::err(format!("{name}: unknown key {key_id}"));
                };
                provider_cfg.api_keys.push(secret);
                changed = true;
            } else {
                let Some(position) = position else {
                    if entry.disabled.contains_key(key_id) {
                        return ActionResult::ok(format!(
                            "{name}: key {key_id} is already disabled"
                        ));
                    }
                    return ActionResult::err(format!("{name}: unknown key {key_id}"));
                };
                if provider_cfg.api_keys.len() <= 1 {
                    // `upsert_provider` reads an empty key list as "keep the
                    // stored keys", so the last key cannot be disabled.
                    return ActionResult::err(format!(
                        "{name}: cannot disable the last enabled key; add another key first"
                    ));
                }
                let secret = provider_cfg.api_keys.remove(position);
                entry.disabled.insert(key_id.to_owned(), secret);
                if entry.default_key == key_id {
                    entry.default_key = provider_cfg
                        .api_keys
                        .first()
                        .map(|key| provider_key_id(key))
                        .unwrap_or_default();
                }
                changed = true;
            }
        }
        if changed {
            if let Err(e) = self.router.upsert_provider(provider_cfg) {
                return ActionResult::err(format!("{name}: key state not applied: {e}"));
            }
            if let Err(e) = self.write_provider_key_overlay(&overlay) {
                return ActionResult::err(format!("{name}: key state applied but not saved: {e}"));
            }
        }
        let state = if enabled { "enabled" } else { "disabled" };
        ActionResult::ok(format!("{name}: key {key_id} {state}"))
    }

    /// Move one enabled key to the front of `api_keys` and remember it as the
    /// explicit default for the panel's star.
    fn set_provider_key_default(&self, provider: &str, key_id: &str) -> ActionResult {
        let name = provider.trim();
        let key_id = key_id.trim();
        if name.is_empty() || key_id.is_empty() {
            return ActionResult::err("provider and key id are required");
        }
        let _guard = lock(&PROVIDER_KEY_LOCK);
        let Some(mut provider_cfg) = self.router.provider(name) else {
            return ActionResult::err(format!("unknown provider {name:?}"));
        };
        let Some(position) = provider_cfg
            .api_keys
            .iter()
            .position(|key| provider_key_id(key) == key_id)
        else {
            return ActionResult::err(format!("{name}: unknown or disabled key {key_id}"));
        };
        let mut overlay = match self.read_provider_key_overlay() {
            Ok(overlay) => overlay,
            Err(e) => return ActionResult::err(format!("provider keys: {e}")),
        };
        if position != 0 {
            let secret = provider_cfg.api_keys.remove(position);
            provider_cfg.api_keys.insert(0, secret);
            if let Err(e) = self.router.upsert_provider(provider_cfg) {
                return ActionResult::err(format!("{name}: default key not applied: {e}"));
            }
        }
        overlay
            .providers
            .entry(name.to_string())
            .or_default()
            .default_key = key_id.to_owned();
        if let Err(e) = self.write_provider_key_overlay(&overlay) {
            return ActionResult::err(format!("{name}: default applied but not saved: {e}"));
        }
        ActionResult::ok(format!("{name}: key {key_id} is now the default"))
    }

    /// Drop the sidecar record of a provider that no longer exists.
    fn remove_provider_key_state(&self, provider: &str) -> Result<(), String> {
        let _guard = lock(&PROVIDER_KEY_LOCK);
        let mut overlay = self.read_provider_key_overlay()?;
        if overlay.providers.remove(provider).is_none() {
            return Ok(());
        }
        self.write_provider_key_overlay(&overlay)
    }

    pub fn log(&self, level: LogLevel, target: &str, message: impl Into<String>) {
        let message = message.into();
        let entry = LogEntry {
            ts_ms: now_ms(),
            level,
            target: target.to_string(),
            message: message.clone(),
        };
        if let Some(store) = &self.store {
            let kind = match level {
                LogLevel::Trace => "trace",
                LogLevel::Debug => "debug",
                LogLevel::Info => "info",
                LogLevel::Warn => "warn",
                LogLevel::Error => "error",
                LogLevel::Unknown => "unknown",
            };
            store.event(rr_store::NewEvent {
                source: "gateway".into(),
                kind: kind.into(),
                data: json!({"target": target, "message": message}),
                ..Default::default()
            });
        }
        self.logs.push(entry.clone());
        self.events.publish(UiEvent::Log(entry));
    }

    /// Store-backed totals for the panel: persisted requests/tokens/cost,
    /// with the rolling window and latency still measured in-process.
    pub fn gateway_stats(&self) -> GatewayStats {
        let mut stats = self.metrics.gateway_stats();
        if let Some(store) = &self.store {
            if let Some(totals) = store.usage_totals(90) {
                stats.requests_total = totals.requests.max(0) as u64;
                stats.tokens_in = totals.prompt_tokens.max(0) as u64;
                stats.tokens_out = totals.completion_tokens.max(0) as u64;
                stats.cost_cents = totals.cost_cents.max(0) as u64;
            }
        }
        stats
    }

    pub fn emit_stats(&self) {
        self.events.publish(UiEvent::Gateway(self.gateway_stats()));
    }

    /// Contract 3.3 status. `pool` is `None` when the daemon has no pool
    /// transport; nothing is invented for subsystems this build lacks.
    pub fn status(&self) -> UiStatus {
        let config = self.router.config();
        let pool_state = lock(&self.pool_state);
        let has_pool = self.pool.is_some() || !config.pool_static.is_empty();
        let pool = has_pool.then(|| StatusPool {
            enabled: true,
            backend: if config.pool_url.is_some() {
                "warp"
            } else {
                "static"
            }
            .to_string(),
            api_url: config.pool_url.clone().unwrap_or_default(),
            state: if pool_state.warning.is_some() {
                "degraded"
            } else if pool_state.view.total > 0 {
                "ready"
            } else {
                "starting"
            }
            .to_string(),
            epoch: 0,
            up: pool_state.view.up,
            total: pool_state.view.total,
            unique_groups: pool_state.view.unique_groups,
        });
        UiStatus {
            daemon: "arouter".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            uptime_s: self.started.elapsed().as_secs(),
            gateway: config.listen.clone().unwrap_or_default(),
            config: format!(
                "{}/config.yaml",
                self.data_root.trim_end_matches('/').trim_end_matches('\\')
            ),
            hub_configured: false,
            hub_online: false,
            admin_configured: self.admin_token.is_some(),
            providers: self.router.provider_snapshots().len(),
            models: self.router.models().len(),
            keys: self.control.as_ref().map(|c| c.virtual_keys).unwrap_or(0) + self.api_keys.len(),
            pool,
        }
    }

    /// Status changes only: `uptime_s` ticks every second by definition and
    /// must not churn the replay ring with a frame per second. Coalesced to at
    /// most one status frame per second (contract 3.2).
    pub fn emit_status_if_changed(&self) {
        let status = self.status();
        let mut signature = status.clone();
        signature.uptime_s = 0;
        let now = Instant::now();
        {
            let mut gate = lock(&self.status_gate);
            if gate.last.as_ref() == Some(&signature) {
                return;
            }
            if gate
                .at
                .is_some_and(|at| now.duration_since(at) < Duration::from_secs(1))
            {
                return;
            }
            gate.last = Some(signature);
            gate.at = Some(now);
        }
        self.events.publish(UiEvent::Status(status));
    }

    /// The per-connection status frame is the freshest thing the client has;
    /// use it as the baseline only before anything has been announced. If a
    /// change is already pending, the tickers must still publish it to the
    /// other connected clients.
    pub fn note_status(&self, status: &UiStatus) {
        let mut signature = status.clone();
        signature.uptime_s = 0;
        let mut gate = lock(&self.status_gate);
        if gate.last.is_none() {
            gate.last = Some(signature);
            gate.at = Some(Instant::now());
        }
    }

    /// One completed gateway request: the `request` frame, then the daily
    /// `usage` row the same write updated (only when a SQLite ledger is
    /// configured -- a process-only ledger has no durable usage row).
    #[allow(clippy::too_many_arguments)]
    pub fn emit_turn_event(
        &self,
        id: &str,
        requested_model: &str,
        model: &str,
        provider: &str,
        path: &str,
        http_status: u16,
        duration: Duration,
        usage: &crate::stream::Usage,
        error: &str,
    ) {
        let ok = (200..300).contains(&http_status);
        self.events.publish(UiEvent::Request(RequestRow {
            // The durable row id is assigned inside the SQLite ledger and is
            // not exposed here; the frame is emitted after the insert commits,
            // before the panel's next snapshot read. 0 is not a fabricated id.
            id: 0,
            ts: String::new(),
            ts_ms: now_ms(),
            rid: id.to_string(),
            model: if model.is_empty() {
                requested_model.to_string()
            } else {
                model.to_string()
            },
            requested_model: requested_model.to_string(),
            provider: provider.to_string(),
            lane_id: String::new(),
            public_ip: String::new(),
            duration_ms: duration.as_millis().min(u64::MAX as u128) as u64,
            prompt: usage.prompt_tokens.max(0) as u64,
            completion: usage.completion_tokens.max(0) as u64,
            status: if ok { "ok".into() } else { "error".into() },
            http_status,
            error: error.to_string(),
            method: "POST".into(),
            path: path.to_string(),
        }));
        if let Some(store) = &self.store {
            if let Some(day) = store.usage_days(1).pop() {
                self.events.publish(UiEvent::Usage(UsageEvent {
                    day: day.day,
                    requests: day.requests.max(0) as u64,
                    prompt_tokens: day.prompt_tokens.max(0) as u64,
                    completion_tokens: day.completion_tokens.max(0) as u64,
                    cost_cents: day.cost_cents.max(0) as u64,
                }));
            }
        }
        self.emit_status_if_changed();
    }

    /// Refresh the cached pool snapshot and persist the lane rows. A failed
    /// refresh keeps the last good snapshot and marks it stale.
    pub async fn refresh_pool_view(&self) {
        let Some(pool) = &self.pool else {
            return;
        };
        match pool.snapshot().await {
            Ok(out) => {
                let lanes: Vec<rr_common::Lane> =
                    out.view.lanes.iter().map(lane_view_to_common).collect();
                if let Some(store) = &self.store {
                    store.replace_lanes(&lanes, 0);
                }
                let mut state = lock(&self.pool_state);
                state.view = out.view;
                state.warning = out.warning;
                state.configured = true;
            }
            Err(e) => {
                let mut state = lock(&self.pool_state);
                state.warning = Some(format!("pool refresh failed: {e}"));
                state.configured = true;
            }
        }
        self.emit_status_if_changed();
    }

    fn breaker_view(&self, provider: &str) -> (String, i64, u32, String) {
        let Some(control) = &self.control else {
            return ("closed".into(), 0, 0, String::new());
        };
        match control.store.breaker_load(provider) {
            Ok(Some(state)) => {
                let label = match state.state {
                    BreakerState::Closed => "closed",
                    BreakerState::Open => "open",
                    BreakerState::HalfOpen => "half_open",
                };
                (
                    label.into(),
                    state.opened_until_ms.map(|ms| ms / 1000).unwrap_or(0),
                    state.consecutive_failures,
                    state.last_error,
                )
            }
            Ok(None) => ("closed".into(), 0, 0, String::new()),
            Err(e) => ("unknown".into(), 0, 0, e.to_string()),
        }
    }

    pub fn snapshot(&self) -> PanelSnapshot {
        let config = self.router.config();
        let stats = self.gateway_stats();
        let (key_overlay, key_state_error) = match self.read_provider_key_overlay() {
            Ok(overlay) => (overlay, None),
            Err(e) => (
                ProviderKeyOverlay::default(),
                Some(format!("provider keys: {e}")),
            ),
        };
        let usage_by_provider: std::collections::HashMap<String, rr_store::UsageProviderRow> = self
            .store
            .as_ref()
            .map(|s| {
                s.usage_by_provider(90)
                    .into_iter()
                    .map(|row| (row.provider.clone(), row))
                    .collect()
            })
            .unwrap_or_default();
        let mut request_history: Vec<RequestRow> = Vec::new();
        let mut request_error: Option<String> = None;
        if let Some(store) = &self.store {
            match store.request_logs(REQUEST_HISTORY_LIMIT) {
                Ok(rows) => request_history = rows.into_iter().map(request_row).collect(),
                Err(e) => request_error = Some(e.to_string()),
            }
        } else {
            request_error = Some("SQLite ledger is not configured".into());
        }
        let mut latest_error_by_provider: HashMap<String, String> = HashMap::new();
        for row in &request_history {
            if !row.error.is_empty() {
                latest_error_by_provider
                    .entry(row.provider.clone())
                    .or_insert_with(|| row.error.clone());
            }
        }
        let providers = self
            .router
            .provider_snapshots()
            .into_iter()
            .map(|p| {
                let key_entry = key_overlay.providers.get(&p.name);
                let mut keys: Vec<ProviderKeyView> = p
                    .keys
                    .into_iter()
                    .map(|k| {
                        let id = k.id;
                        let default = key_entry.is_some_and(|entry| {
                            !entry.default_key.is_empty() && entry.default_key == id
                        });
                        ProviderKeyView {
                            id,
                            masked: k.masked,
                            enabled: k.enabled,
                            default,
                            proxy: String::new(),
                            requests: k.requests,
                            errors: k.errors,
                            last_used_ms: k.last_used_ms,
                        }
                    })
                    .collect();
                if let Some(entry) = key_entry {
                    for (id, secret) in &entry.disabled {
                        keys.push(ProviderKeyView {
                            id: id.clone(),
                            masked: mask(secret),
                            enabled: false,
                            default: false,
                            proxy: String::new(),
                            requests: 0,
                            errors: 0,
                            last_used_ms: None,
                        });
                    }
                }
                let keys_total = keys.len();
                let keys_healthy = keys.iter().filter(|k| k.enabled).count();
                let persisted = usage_by_provider.get(&p.name);
                let requests = persisted
                    .map(|r| r.requests.max(0) as u64)
                    .unwrap_or(0)
                    .max(p.requests);
                let errors = persisted
                    .map(|r| r.errors.max(0) as u64)
                    .unwrap_or(0)
                    .max(p.errors);
                let state = if requests == 0 {
                    ProviderState::Unknown
                } else if errors > 0 {
                    ProviderState::Degraded
                } else {
                    ProviderState::Ok
                };
                let cfg = self.router.provider(&p.name);
                let egress = match &cfg {
                    Some(c) if c.uses_gate() && c.proxy.is_some() => "gate:proxy",
                    Some(c) if c.uses_gate() => "gate:pool",
                    _ => "direct",
                };
                let disabled_models = cfg
                    .as_ref()
                    .map(|c| c.disabled_models.clone())
                    .unwrap_or_default();
                let (breaker, breaker_until_s, breaker_failures, breaker_last_err) =
                    self.breaker_view(&p.name);
                let last_err = if breaker_last_err.is_empty() {
                    latest_error_by_provider
                        .get(&p.name)
                        .cloned()
                        .unwrap_or_default()
                } else {
                    breaker_last_err
                };
                ProviderView {
                    name: p.name,
                    kind: "openai".into(),
                    base_url: p.base_url,
                    state,
                    egress: egress.into(),
                    models: p.models,
                    keys_total,
                    keys_healthy,
                    requests,
                    errors,
                    latency_ms: p.latency_ms,
                    breaker,
                    breaker_until_s,
                    breaker_failures,
                    last_err,
                    disabled_models,
                    keys,
                }
            })
            .collect();
        // The Keys screen shows virtual keys only. Static `admin_token`s are
        // process configuration, have no quota/usage/revoke lifecycle, and
        // must not masquerade as unlimited virtual keys in the panel.
        let mut keys: Vec<KeyView> = Vec::new();
        let mut keys_unavailable = self.control.is_none();
        if let Some(control) = &self.control {
            match control.store.key_list() {
                Ok(records) => {
                    for record in records {
                        let snap = control.quota.snapshot(&record).ok();
                        let hash = record.key_hash.as_str();
                        let masked = if hash.len() >= 8 {
                            format!("sk-rr-{}…{}", &hash[..4], &hash[hash.len() - 4..])
                        } else {
                            format!("sk-rr-{hash}")
                        };
                        keys.push(KeyView {
                            name: record.name,
                            masked,
                            models: record.models,
                            revoked: record.disabled,
                            no_log: record.no_log,
                            quota_tokens: record
                                .quota
                                .tokens_per_day
                                .and_then(|v| i64::try_from(v).ok())
                                .unwrap_or(0),
                            quota_reqs: record
                                .quota
                                .requests_per_day
                                .and_then(|v| i64::try_from(v).ok())
                                .unwrap_or(0),
                            budget_cents: record.budget_cents,
                            usage_tokens: snap
                                .as_ref()
                                .map(|s| s.tokens_used.saturating_add(s.tokens_reserved))
                                .and_then(|v| i64::try_from(v).ok())
                                .unwrap_or(0),
                            usage_reqs: snap
                                .as_ref()
                                .and_then(|s| i64::try_from(s.requests).ok())
                                .unwrap_or(0),
                            usage_cents: record.spent_cents,
                        });
                    }
                }
                Err(e) => {
                    keys_unavailable = true;
                    tracing::warn!(error = %e, "ui snapshot: virtual key list failed");
                }
            }
        }
        let pool_state = lock(&self.pool_state);
        let pool = pool_state.view.clone();
        let mut unavailable = Vec::new();
        if let Some(error) = key_state_error {
            unavailable.push(error);
        }
        if self.store.is_none() {
            unavailable
                .push("store: SQLite ledger is not configured; totals are process-only".into());
        }
        if keys_unavailable {
            unavailable.push("keys: virtual-key control plane is not configured".into());
        }
        if let Some(error) = request_error {
            unavailable.push(format!("requests: {error}"));
        }
        if !pool_state.configured {
            unavailable.push("pool: no pool API or static lanes configured".into());
        } else if let Some(warning) = &pool_state.warning {
            unavailable.push(format!("pool: {warning}"));
        }
        drop(pool_state);
        unavailable.push("book: no reloadable book store in this build".into());
        if config.prices.is_empty() {
            unavailable.push("cost: no price table configured".into());
        }
        if let Some(warning) = self.router.provider_warning() {
            unavailable.push(warning);
        }
        let mut series = self.metrics.series();
        if let Some(store) = &self.store {
            let days = store.usage_days(7);
            if days.iter().any(|d| d.requests > 0) {
                let n = days.len();
                let now = now_ms();
                series = days
                    .iter()
                    .enumerate()
                    .map(|(i, d)| SeriesPoint {
                        ts_ms: now - (n.saturating_sub(1 + i) as i64) * 86_400_000,
                        requests: d.requests.max(0) as u32,
                        errors: d.errors.max(0) as u32,
                        pool_up: pool.up as u32,
                        tokens: (d.prompt_tokens + d.completion_tokens).max(0) as u64,
                    })
                    .collect();
            }
        }
        PanelSnapshot {
            generated_at_ms: now_ms(),
            app_version: format!("arouter {}", env!("CARGO_PKG_VERSION")),
            gateway: stats,
            pool,
            providers,
            keys,
            requests: request_history,
            logs: self.logs.snapshot(200),
            series,
            settings: SettingsView {
                data_root: self.data_root.clone(),
                gateway_addr: config.listen.clone().unwrap_or_default(),
                admin_addr: self.ui_listen.clone().unwrap_or_default(),
                pool_addr: config.pool_url.clone().unwrap_or_else(|| {
                    if config.pool_static.is_empty() {
                        String::new()
                    } else {
                        "static".into()
                    }
                }),
                log_retention_days: 7,
                build: format!(
                    "arouter {} ({})",
                    env!("CARGO_PKG_VERSION"),
                    std::env::consts::OS
                ),
            },
            unavailable,
        }
    }

    pub async fn run_action(&self, action: UiAction) -> ActionResult {
        let result = match action {
            UiAction::RotatePool => match &self.pool {
                Some(pool) => match pool.rotate().await {
                    Ok(()) => {
                        self.refresh_pool_view().await;
                        ActionResult::ok("pool rotate requested")
                    }
                    Err(e) => ActionResult::err(format!("pool rotate failed: {e}")),
                },
                None => ActionResult::err("pool unavailable: no pool API configured"),
            },
            UiAction::RedrawPool => match &self.pool {
                Some(pool) => match pool.redraw(None).await {
                    Ok(()) => {
                        self.refresh_pool_view().await;
                        ActionResult::ok("pool redraw requested")
                    }
                    Err(e) => ActionResult::err(format!("pool redraw failed: {e}")),
                },
                None => ActionResult::err("pool unavailable: no pool API configured"),
            },
            UiAction::ReloadBook => {
                ActionResult::err("book unavailable: no reloadable book store in this build")
            }
            UiAction::TestProvider { name } => self.test_provider(&name).await,
            UiAction::RevokeKey { name } => self.revoke_key(&name),
            UiAction::SetKeyQuota {
                name,
                tokens,
                reqs,
                budget_cents,
            } => self.set_key_quota(&name, tokens, reqs, budget_cents),
            UiAction::CreateKey {
                name,
                models,
                tokens_per_day,
                requests_per_day,
                no_log,
            } => self.create_key(&name, models, tokens_per_day, requests_per_day, no_log),
            UiAction::ClearLogs => {
                self.logs.clear();
                ActionResult::ok("log ring cleared")
            }
            UiAction::UpsertProvider {
                name,
                base_url,
                models,
                api_keys,
                transport,
                proxy,
            } => {
                let provider = ProviderConfig {
                    name,
                    base_url,
                    models,
                    api_keys,
                    transport,
                    proxy,
                    ..ProviderConfig::default()
                };
                match self.router.upsert_provider(provider) {
                    Ok(()) => ActionResult::ok("provider saved and applied"),
                    Err(e) => ActionResult::err(format!("provider not applied: {e}")),
                }
            }
            UiAction::DeleteProvider { name } => match self.router.delete_provider(&name) {
                Ok(()) => match self.remove_provider_key_state(&name) {
                    Ok(()) => ActionResult::ok("provider deleted and applied"),
                    Err(e) => ActionResult::ok(format!(
                        "provider deleted and applied; key sidecar not cleaned: {e}"
                    )),
                },
                Err(e) => ActionResult::err(format!("provider not deleted: {e}")),
            },
            UiAction::AddProviderKeys { provider, keys } => self.add_provider_keys(&provider, keys),
            UiAction::SetProviderKeyEnabled {
                provider,
                key_id,
                enabled,
            } => self.set_provider_key_enabled(&provider, &key_id, enabled),
            UiAction::SetProviderKeyDefault { provider, key_id } => {
                self.set_provider_key_default(&provider, &key_id)
            }
        };
        self.log(
            if result.ok {
                LogLevel::Info
            } else {
                LogLevel::Warn
            },
            "ui",
            format!("action result: {}", result.message),
        );
        self.emit_stats();
        // Provider/key/pool actions are the status-changing surface: check the
        // status once here instead of on every completed request.
        self.emit_status_if_changed();
        result
    }

    fn revoke_key(&self, name: &str) -> ActionResult {
        if let Some(control) = &self.control {
            if let Ok(records) = control.store.key_list() {
                if let Some(mut record) = records.into_iter().find(|r| r.name == name) {
                    record.disabled = true;
                    return match control.store.key_put(record) {
                        Ok(()) => ActionResult::ok(format!("{name} revoked")),
                        Err(e) => ActionResult::err(format!("{name} revoke failed: {e}")),
                    };
                }
            }
        }
        ActionResult::err(format!(
            "unknown virtual key {name:?}; static admin tokens have no revoke lifecycle"
        ))
    }

    fn set_key_quota(&self, name: &str, tokens: i64, reqs: i64, budget_cents: i64) -> ActionResult {
        let Some(control) = &self.control else {
            return ActionResult::err("quota unavailable: control plane is disabled");
        };
        let records = match control.store.key_list() {
            Ok(records) => records,
            Err(e) => return ActionResult::err(format!("key list failed: {e}")),
        };
        let Some(mut record) = records.into_iter().find(|r| r.name == name) else {
            return ActionResult::err(format!("unknown virtual key {name:?}"));
        };
        record.quota = QuotaLimits {
            requests_per_day: (reqs > 0).then_some(reqs as u64),
            tokens_per_day: (tokens > 0).then_some(tokens as u64),
            max_concurrency: record.quota.max_concurrency,
        };
        record.budget_cents = budget_cents.max(0);
        match control.store.key_put(record) {
            Ok(()) => ActionResult::ok(format!("quota for {name} applied")),
            Err(e) => ActionResult::err(format!("quota for {name} not applied: {e}")),
        }
    }

    fn create_key(
        &self,
        name: &str,
        models: Vec<String>,
        tokens_per_day: i64,
        requests_per_day: i64,
        no_log: bool,
    ) -> ActionResult {
        let Some(control) = &self.control else {
            return ActionResult::err("key creation unavailable: control plane is disabled");
        };
        if name.trim().is_empty() {
            return ActionResult::err("key name is required");
        }
        let spec = NewKey {
            name: name.trim().to_owned(),
            models: models
                .into_iter()
                .map(|m| m.trim().to_owned())
                .filter(|m| !m.is_empty())
                .collect(),
            quota: QuotaLimits {
                requests_per_day: (requests_per_day > 0).then_some(requests_per_day as u64),
                tokens_per_day: (tokens_per_day > 0).then_some(tokens_per_day as u64),
                max_concurrency: None,
            },
            no_log,
            ..NewKey::default()
        };
        match control.keys.issue(spec) {
            Ok(issued) => ActionResult {
                ok: true,
                message: format!(
                    "key {} created; copy the secret now, it is not stored",
                    issued.record.id
                ),
                secret: issued.secret,
                key_id: issued.record.id.as_str().to_owned(),
            },
            Err(e) => ActionResult::err(format!("key creation failed: {e}")),
        }
    }

    async fn test_provider(&self, name: &str) -> ActionResult {
        let Some(provider) = self.router.provider(name) else {
            return ActionResult::err(format!("unknown provider {name:?}"));
        };
        let url = format!("{}/models", provider.base_url.trim_end_matches('/'));
        let Ok(uri) = url.parse::<http::Uri>() else {
            return ActionResult::err(format!("provider {name} has an invalid base_url"));
        };
        let mut builder = http::Request::builder()
            .method(http::Method::GET)
            .uri(uri)
            .header(ACCEPT, "application/json");
        if let Some(key) = provider.api_keys.first() {
            builder = builder.header(AUTHORIZATION, format!("Bearer {key}"));
        }
        let Ok(req) = builder.body(Full::new(Bytes::new())) else {
            return ActionResult::err(format!("could not build a probe for {name}"));
        };
        match tokio::time::timeout(Duration::from_secs(10), self.client.request(req)).await {
            Ok(Ok(resp)) => {
                let status = resp.status().as_u16();
                if (200..300).contains(&status) {
                    ActionResult::ok(format!("{name}: upstream /models returned HTTP {status}"))
                } else {
                    ActionResult::err(format!("{name}: upstream /models returned HTTP {status}"))
                }
            }
            Ok(Err(e)) => ActionResult::err(format!("{name}: transport error: {e}")),
            Err(_) => ActionResult::err(format!("{name}: probe timed out after 10s")),
        }
    }
}

fn request_row(row: rr_store::RequestRow) -> RequestRow {
    RequestRow {
        id: row.id,
        ts_ms: rr_store::clock::unix_ms_from_ts(&row.ts).unwrap_or(0),
        ts: row.ts,
        rid: row.rid,
        model: row.model,
        requested_model: row.requested_model,
        provider: row.provider,
        lane_id: row.lane_id,
        public_ip: row.public_ip,
        duration_ms: row.duration_ms.max(0) as u64,
        prompt: row.prompt_tokens.max(0) as u64,
        completion: row.completion_tokens.max(0) as u64,
        status: row.status,
        http_status: u16::try_from(row.http_status).unwrap_or(0),
        error: row.error,
        method: row.method,
        path: row.path,
    }
}

pub fn mask(token: &str) -> String {
    let chars: Vec<char> = token.chars().collect();
    if chars.len() <= 8 {
        return "••••".into();
    }
    let head: String = chars[..4].iter().collect();
    let tail: String = chars[chars.len() - 4..].iter().collect();
    format!("{head}…{tail}")
}

fn lane_view_to_common(lane: &LaneView) -> rr_common::Lane {
    rr_common::Lane {
        id: lane.id.clone(),
        proxy: lane.proxy.clone(),
        public_ip: (!lane.public_ip.is_empty()).then(|| lane.public_ip.clone()),
        group64: (!lane.group64.is_empty()).then(|| lane.group64.clone()),
        state: lane.state,
        score: lane.score,
        last_ok_ms: lane.last_ok_ms,
        last_error: (!lane.last_error.is_empty()).then(|| lane.last_error.clone()),
    }
}

pub fn new_http_client() -> HyperClient<HttpConnector, Full<Bytes>> {
    HyperClient::builder(TokioExecutor::new()).build_http()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_compare_is_exact() {
        assert!(token_matches("abc123", "abc123"));
        assert!(!token_matches("abc123", "abc124"));
        assert!(!token_matches("abc123", "abc12"));
        assert!(!token_matches("abc123", "abc1234"));
        assert!(!token_matches("abc123", ""));
    }

    #[test]
    fn mask_never_reveals_the_whole_token() {
        assert_eq!(mask("short"), "••••");
        let masked = mask("abcdefghijklmnop");
        assert_ne!(masked, "abcdefghijklmnop");
        assert!(masked.starts_with("abcd"));
        assert!(masked.ends_with("mnop"));
    }

    #[test]
    fn metrics_roll_up_totals_window_p95_and_active() {
        let metrics = Arc::new(GatewayMetrics::new());
        let guard = metrics.begin();
        assert_eq!(metrics.gateway_stats().active_requests, 1);
        drop(guard);
        metrics.record(Duration::from_millis(10), 10, 5, false);
        metrics.record(Duration::from_millis(20), 20, 10, false);
        metrics.record(Duration::from_millis(1000), 1, 1, true);
        let stats = metrics.gateway_stats();
        assert_eq!(stats.requests_total, 3);
        assert_eq!(stats.requests_5m, 3);
        assert_eq!(stats.errors_5m, 1);
        assert_eq!(stats.tokens_in, 31);
        assert_eq!(stats.tokens_out, 16);
        assert_eq!(stats.latency_p95_ms, 1000);
        assert_eq!(stats.active_requests, 0);
        let series = metrics.series();
        assert_eq!(series.len(), 1);
        assert_eq!(series[0].requests, 3);
        assert_eq!(series[0].errors, 1);
        assert_eq!(series[0].tokens, 47);
    }

    #[test]
    fn unknown_action_reports_the_supported_set() {
        let err = serde_json::from_str::<UiAction>(r#"{"action":"nope"}"#)
            .unwrap_err()
            .to_string();
        assert!(err.contains("unknown variant"), "{err}");
        assert!(err.contains("rotate_pool"), "{err}");
        assert!(err.contains("clear_logs"), "{err}");
    }
    #[test]
    fn snapshot_lists_only_virtual_keys_and_static_tokens_are_not_revocable() {
        use crate::router::{Config, VirtualKeyConfig};

        let cfg = Config {
            api_keys: vec!["static-admin-secret".into()],
            virtual_keys: vec![VirtualKeyConfig {
                name: "client-a".into(),
                secret: "sk-rr-virtual-secret".into(),
                models: Vec::new(),
                requests_per_day: Some(100),
                tokens_per_day: Some(10_000),
                max_concurrency: None,
                budget_cents: 0,
            }],
            ..Config::default()
        };
        let gateway = Gateway::new(cfg, Arc::new(crate::ledger::NoopLedger));
        let snapshot = gateway.snapshot();
        assert_eq!(snapshot.keys.len(), 1, "{:?}", snapshot.keys);
        assert_eq!(snapshot.keys[0].name, "client-a");
        assert!(
            !snapshot.keys.iter().any(|key| key.name.starts_with("key-")),
            "static admin tokens must not masquerade as virtual keys"
        );

        let refused = gateway.revoke_key("key-1");
        assert!(!refused.ok);
        assert!(refused.message.contains("unknown virtual key"));

        let budget = gateway.set_key_quota("client-a", 10, 10, 1);
        assert!(
            budget.ok,
            "the durable per-key cost budget is enforced: {budget:?}"
        );
        assert_eq!(gateway.snapshot().keys[0].budget_cents, 1);
        let quota = gateway.set_key_quota("client-a", 20, 3, 0);
        assert!(quota.ok, "{quota:?}");
        let snapshot = gateway.snapshot();
        assert_eq!(snapshot.keys[0].quota_tokens, 20);
        assert_eq!(snapshot.keys[0].quota_reqs, 3);
    }
    #[test]
    fn provider_snapshot_reports_the_live_breaker_and_disabled_models() {
        use crate::router::{Config, ProviderConfig};

        let cfg = Config {
            providers: vec![ProviderConfig {
                name: "p".into(),
                base_url: "https://example.com/v1".into(),
                models: vec!["m".into()],
                disabled_models: vec!["hidden".into()],
                ..ProviderConfig::default()
            }],
            virtual_keys: vec![crate::router::VirtualKeyConfig {
                name: "client".into(),
                secret: "sk-rr-control".into(),
                models: Vec::new(),
                requests_per_day: None,
                tokens_per_day: None,
                max_concurrency: None,
                budget_cents: 0,
            }],
            ..Config::default()
        };
        let gateway = Gateway::new(cfg, Arc::new(crate::ledger::NoopLedger));
        let control = gateway.control.as_ref().expect("control plane");
        control
            .store
            .breaker_save(&rr_control::BreakerSnapshot {
                provider: "p".into(),
                state: BreakerState::Open,
                failures: 5,
                successes: 0,
                consecutive_failures: 4,
                opened_until_ms: Some(1_800_000_000_000),
                last_error: "upstream 503".into(),
                updated_ms: 0,
            })
            .unwrap();
        let snapshot = gateway.snapshot();
        let provider = &snapshot.providers[0];
        assert_eq!(provider.breaker, "open");
        assert_eq!(provider.breaker_until_s, 1_800_000_000);
        assert_eq!(provider.breaker_failures, 4);
        assert_eq!(provider.last_err, "upstream 503");
        assert_eq!(provider.disabled_models, vec!["hidden".to_owned()]);
    }

    #[tokio::test]
    async fn provider_key_pool_actions_survive_a_snapshot_round_trip() {
        use crate::router::{Config, ProviderConfig};

        let dir = std::env::temp_dir().join("rust-router-tests").join(format!(
            "provider-key-pool-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = Config {
            data_root: dir.to_string_lossy().into_owned(),
            providers: vec![ProviderConfig {
                name: "p".into(),
                base_url: "https://example.com/v1".into(),
                api_keys: vec!["sk-a".into(), "sk-b".into()],
                ..ProviderConfig::default()
            }],
            ..Config::default()
        };
        let gateway = Gateway::new(cfg.clone(), Arc::new(crate::ledger::NoopLedger));
        let b = provider_key_id("sk-b");
        let c = provider_key_id("sk-c");
        let parsed: UiAction = serde_json::from_str(
            r#"{"action":"set_provider_key_default","provider":"p","key_id":"abc"}"#,
        )
        .expect("new action wire");
        assert_eq!(parsed.name(), "set_provider_key_default");
        let old: UiAction =
            serde_json::from_str(r#"{"action":"clear_logs"}"#).expect("old action wire");
        assert_eq!(old.name(), "clear_logs");

        let added = gateway
            .run_action(UiAction::AddProviderKeys {
                provider: "p".into(),
                keys: vec!["sk-c\nsk-a".into()],
            })
            .await;
        assert!(added.ok, "{added:?}");
        assert_eq!(
            gateway.router.provider("p").unwrap().api_keys,
            vec!["sk-a".to_string(), "sk-b".to_string(), "sk-c".to_string()]
        );

        let disabled = gateway
            .run_action(UiAction::SetProviderKeyEnabled {
                provider: "p".into(),
                key_id: b.clone(),
                enabled: false,
            })
            .await;
        assert!(disabled.ok, "{disabled:?}");
        assert_eq!(
            gateway.router.provider("p").unwrap().api_keys,
            vec!["sk-a".to_string(), "sk-c".to_string()],
            "a disabled key must leave the live rotation list"
        );
        let reenabled = gateway
            .run_action(UiAction::SetProviderKeyEnabled {
                provider: "p".into(),
                key_id: b.clone(),
                enabled: true,
            })
            .await;
        assert!(reenabled.ok, "{reenabled:?}");
        assert!(
            gateway
                .router
                .provider("p")
                .unwrap()
                .api_keys
                .iter()
                .any(|key| key == "sk-b"),
            "a disabled key must be restorable without re-entering its value"
        );
        let disabled_again = gateway
            .run_action(UiAction::SetProviderKeyEnabled {
                provider: "p".into(),
                key_id: b.clone(),
                enabled: false,
            })
            .await;
        assert!(disabled_again.ok, "{disabled_again:?}");

        let default = gateway
            .run_action(UiAction::SetProviderKeyDefault {
                provider: "p".into(),
                key_id: c.clone(),
            })
            .await;
        assert!(default.ok, "{default:?}");
        assert_eq!(
            gateway
                .router
                .provider("p")
                .unwrap()
                .api_keys
                .first()
                .map(String::as_str),
            Some("sk-c"),
            "the router tries the default key first"
        );

        let snapshot = gateway.snapshot();
        let provider = &snapshot.providers[0];
        assert_eq!(provider.keys_total, 3);
        assert_eq!(provider.keys_healthy, 2);
        assert!(provider
            .keys
            .iter()
            .any(|key| key.id == c && key.enabled && key.default));
        assert!(provider.keys.iter().any(|key| key.id == b && !key.enabled));

        // The panel wire model round-trips the additive fields and keeps
        // parsing rows written before they existed.
        let wire = serde_json::to_string(&snapshot).unwrap();
        let parsed: PanelSnapshot = serde_json::from_str(&wire).unwrap();
        assert_eq!(parsed.providers[0].keys, provider.keys);
        let old_row: ProviderKeyView =
            serde_json::from_str(r#"{"id":"h","masked":"sk-…x","enabled":true}"#).unwrap();
        assert!(!old_row.default && old_row.proxy.is_empty());

        // Restart on the same data root: providers.yaml carries the live
        // order, provider_keys.yaml the disabled key and the default hash.
        let restarted = Gateway::new(cfg, Arc::new(crate::ledger::NoopLedger));
        let restarted_snapshot = restarted.snapshot();
        let keys = &restarted_snapshot.providers[0].keys;
        assert_eq!(restarted_snapshot.providers[0].keys_total, 3);
        assert_eq!(restarted_snapshot.providers[0].keys_healthy, 2);
        assert_eq!(
            restarted
                .router
                .provider("p")
                .unwrap()
                .api_keys
                .first()
                .map(String::as_str),
            Some("sk-c")
        );
        assert!(keys.iter().any(|key| key.id == b && !key.enabled));
        assert!(keys.iter().any(|key| key.id == c && key.default));
        assert!(keys
            .iter()
            .any(|key| key.id == provider_key_id("sk-a") && key.enabled));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
