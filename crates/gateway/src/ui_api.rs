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

use std::collections::VecDeque;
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
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::broadcast;

use crate::server::Gateway;

pub const SNAPSHOT_PATH: &str = "/api/v1/ui/snapshot";
pub const EVENTS_PATH: &str = "/api/v1/ui/events";
pub const ACTIONS_PATH: &str = "/api/v1/ui/actions";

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
    pub keys: Vec<ProviderKeyView>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ProviderKeyView {
    pub id: String,
    pub masked: String,
    pub enabled: bool,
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
    Snapshot(PanelSnapshot),
    Gateway(GatewayStats),
    Pool(PoolView),
    Provider(ProviderView),
    Log(LogEntry),
    Notice(Notice),
}

impl UiEvent {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Snapshot(_) => "snapshot",
            Self::Gateway(_) => "gateway",
            Self::Pool(_) => "pool",
            Self::Provider(_) => "provider",
            Self::Log(_) => "log",
            Self::Notice(_) => "notice",
        }
    }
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
    TestProvider { name: String },
    RevokeKey { name: String },
    SetKeyQuota { name: String, tokens: i64, reqs: i64, budget_cents: i64 },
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
            Self::ClearLogs => "clear_logs",
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ActionResult {
    pub ok: bool,
    pub message: String,
}

impl ActionResult {
    pub fn ok(message: impl Into<String>) -> Self {
        Self {
            ok: true,
            message: message.into(),
        }
    }

    pub fn err(message: impl Into<String>) -> Self {
        Self {
            ok: false,
            message: message.into(),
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
    let rx = gw.subscribe_events();
    let initial = UiEvent::Snapshot(gw.snapshot());
    let mut ticker = tokio::time::interval_at(
        tokio::time::Instant::now() + Duration::from_secs(15),
        Duration::from_secs(15),
    );
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let body = stream::unfold(
        (rx, Some(initial), ticker),
        |(mut rx, mut initial, mut ticker)| async move {
            if let Some(event) = initial.take() {
                return Some((Ok::<Bytes, std::io::Error>(sse_frame(&event)), (rx, initial, ticker)));
            }
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        return Some((Ok(Bytes::from_static(b": keepalive\n\n")), (rx, initial, ticker)));
                    }
                    received = rx.recv() => match received {
                        Ok(event) => {
                            return Some((Ok(sse_frame(&event)), (rx, initial, ticker)));
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => return None,
                    },
                }
            }
        },
    );
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/event-stream")
        .header(CACHE_CONTROL, "no-cache")
        .header(CONNECTION, "keep-alive")
        .header("x-accel-buffering", "no")
        .body(Body::from_stream(body))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

async fn actions(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(resp) = authorize(&gw, req.headers()) {
        return resp;
    }
    let body = match to_bytes(req.into_body(), usize::MAX).await {
        Ok(body) => body,
        Err(e) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({"error": format!("failed to read action body: {e}")}),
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
                        "revoke_key", "set_key_quota", "clear_logs"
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

fn sse_frame(event: &UiEvent) -> Bytes {
    let data = serde_json::to_string(event).unwrap_or_else(|_| "{}".to_string());
    Bytes::from(format!("event: {}\ndata: {data}\n\n", event.name()))
}

// ---------------------------------------------------------------------------
// Snapshot + actions (Gateway methods live here to keep server.rs focused)
// ---------------------------------------------------------------------------

impl Gateway {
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
        let _ = self.events.send(UiEvent::Log(entry));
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
        let _ = self.events.send(UiEvent::Gateway(self.gateway_stats()));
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
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<UiEvent> {
        self.events.subscribe()
    }

    pub fn snapshot(&self) -> PanelSnapshot {
        let config = self.router.config();
        let stats = self.gateway_stats();
        let usage_by_provider: std::collections::HashMap<String, rr_store::UsageProviderRow> =
            self.store
                .as_ref()
                .map(|s| {
                    s.usage_by_provider(90)
                        .into_iter()
                        .map(|row| (row.provider.clone(), row))
                        .collect()
                })
                .unwrap_or_default();
        let providers = self
            .router
            .provider_snapshots()
            .into_iter()
            .map(|p| {
                let keys_total = p.keys.len();
                let keys_healthy = p.keys.iter().filter(|k| k.enabled).count();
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
                let cfg = config.providers.iter().find(|c| c.name == p.name);
                let egress = match cfg {
                    Some(c) if c.uses_gate() && c.proxy.is_some() => "gate:proxy",
                    Some(c) if c.uses_gate() => "gate:pool",
                    _ => "direct",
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
                    keys: p
                        .keys
                        .into_iter()
                        .map(|k| ProviderKeyView {
                            id: k.id,
                            masked: k.masked,
                            enabled: k.enabled,
                            requests: 0,
                            errors: 0,
                            last_used_ms: None,
                        })
                        .collect(),
                }
            })
            .collect();
        let revoked = lock(&self.revoked_keys);
        let keys = self
            .api_keys
            .iter()
            .enumerate()
            .map(|(i, token)| KeyView {
                name: format!("key-{}", i + 1),
                masked: mask(token),
                models: Vec::new(),
                revoked: revoked.contains(token),
                no_log: false,
                quota_tokens: 0,
                quota_reqs: 0,
                budget_cents: 0,
                usage_tokens: 0,
                usage_reqs: 0,
                usage_cents: 0,
            })
            .collect();
        drop(revoked);
        let pool_state = lock(&self.pool_state);
        let pool = pool_state.view.clone();
        let mut unavailable = Vec::new();
        if self.store.is_none() {
            unavailable.push(
                "store: SQLite ledger is not configured; totals are process-only".into(),
            );
        }
        if !pool_state.configured {
            unavailable.push("pool: no pool API or static lanes configured".into());
        } else if let Some(warning) = &pool_state.warning {
            unavailable.push(format!("pool: {warning}"));
        }
        drop(pool_state);
        unavailable.push("book: no reloadable book store in this build".into());
        unavailable
            .push("key_usage: per-key request/token accounting is not tracked".into());
        unavailable.push("quota_enforcement: set_key_quota values are not enforced".into());
        unavailable.push("cost: no price table configured".into());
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
            logs: self.logs.snapshot(200),
            series,
            settings: SettingsView {
                data_root: self.data_root.clone(),
                gateway_addr: config.listen.clone().unwrap_or_default(),
                admin_addr: self.ui_listen.clone().unwrap_or_default(),
                pool_addr: config
                    .pool_url
                    .clone()
                    .unwrap_or_else(|| {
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
            UiAction::SetKeyQuota { name, .. } => ActionResult::err(format!(
                "quota for {name} not applied: quota enforcement is not implemented in this build"
            )),
            UiAction::ClearLogs => {
                self.logs.clear();
                ActionResult::ok("log ring cleared")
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
        result
    }

    fn revoke_key(&self, name: &str) -> ActionResult {
        let index = name
            .strip_prefix("key-")
            .and_then(|s| s.parse::<usize>().ok())
            .and_then(|n| n.checked_sub(1));
        let Some(index) = index else {
            return ActionResult::err(format!(
                "unknown key {name:?}; keys are named key-1..key-N"
            ));
        };
        let Some(token) = self.api_keys.get(index) else {
            return ActionResult::err(format!("unknown key {name:?}"));
        };
        lock(&self.revoked_keys).insert(token.clone());
        ActionResult::ok(format!("{name} revoked"))
    }

    async fn test_provider(&self, name: &str) -> ActionResult {
        let Some(provider) = self
            .router
            .config()
            .providers
            .iter()
            .find(|p| p.name == name)
        else {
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
}
