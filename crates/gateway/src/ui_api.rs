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
use futures_util::StreamExt;
use http_body_util::Full;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client as HyperClient;
use hyper_util::rt::TokioExecutor;
use rr_common::LaneState;
use rr_control::{BreakerState, NewKey, QuotaLimits};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::broadcast;

use crate::provider_input::ProviderInput;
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
    /// Recent normalized egress events (oldest first, like the request tail).
    pub egress: Vec<EgressEventView>,
    /// Durable usage totals: 90 days + today.
    pub usage: UsageSnapshot,
    /// Durable daily rows (oldest first) for the home chart and heatmap.
    pub usage_days: Vec<UsageDayView>,
    /// Top models over the same 90-day window for the home section.
    pub usage_models: Vec<UsageModelView>,
    /// Manual-bypass identity/sweep state in the panel's wire shape.
    pub bypass: serde_json::Value,
    /// Cached on-demand healthcheck rows; empty until a `healthcheck` action
    /// ran. `health_checked_at_ms=0` marks "never checked".
    pub health: Vec<ChannelHealth>,
    pub health_checked_at_ms: i64,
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
    /// See `rr_common::Lane::gate_status`.
    pub gate_status: u16,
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
            gate_status: 0,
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
    /// Routing tier (`free`, `cheap`, …) shown under the provider name.
    pub tier: String,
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
    /// Live provider settings the detail screen edits. Snapshot values are the
    /// applied ones, not the last saved YAML: a rejected live apply stays
    /// visible as a difference.
    pub auth_mode: String,
    pub transport: String,
    pub proxy: String,
    pub user_agent: String,
    pub responses_api: bool,
    pub responses_models: Vec<String>,
    pub timeout_s: u64,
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
    /// Seconds until the key's cooldown ends; 0 when healthy.
    pub backoff_secs: i64,
    /// Consecutive upstream failures recorded by the key-health tracker.
    pub failures: u32,
    /// `enabled && no active backoff`. With `health_available=false` this is
    /// just the config flag, not an observed verdict.
    pub healthy: bool,
    /// True after [`record_key_result`] has seen this key in this process.
    pub health_available: bool,
    /// Per-key quota in tokens when the runtime knows one. This build has no
    /// per-key quota source, so it stays `None` (JSON null), never guessed.
    pub quota: Option<i64>,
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
/// `request`, mirror of `rr_ui::model::RequestRow`). The journal fields match
/// the Go `RequestLogView`; the request-inspector screen renders all of them.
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
    pub account: String,
    pub connection_id: String,
    pub lane_id: String,
    pub group64: String,
    pub public_ip: String,
    pub duration_ms: u64,
    pub waited_ms: i64,
    pub attempts: i64,
    pub retry_ms: i64,
    pub ttfb_ms: i64,
    pub prompt: u64,
    pub completion: u64,
    pub cache_read: u64,
    pub cache_write: u64,
    pub reasoning: u64,
    pub compressed: u64,
    pub cost_cents: i64,
    pub status: String,
    pub http_status: u16,
    pub error: String,
    pub proxy: String,
    pub method: String,
    pub path: String,
    pub combo_name: String,
    pub combo_step_id: String,
    pub combo_path: Vec<String>,
}

/// One normalized egress/proxy event (Go `ProxiesLogView` plus the fields the
/// Rust event journal carries).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct EgressEventView {
    pub id: i64,
    pub ts: String,
    pub ts_ms: i64,
    pub kind: String,
    pub proxy: String,
    pub ip: String,
    pub provider: String,
    pub status: i64,
    pub ok: bool,
    pub message: String,
    /// `None` when the producer did not measure a latency; never invented.
    pub latency_ms: Option<i64>,
}

/// Usage counters shared by the snapshot and the analytics actions.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct UsageTotals {
    pub requests: i64,
    pub errors: i64,
    pub prompt: i64,
    pub completion: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub reasoning: i64,
    pub compressed: i64,
    pub cost_cents: i64,
}

impl UsageTotals {
    fn from_day(row: &rr_store::UsageDayRow) -> Self {
        Self {
            requests: row.requests,
            errors: row.errors,
            prompt: row.prompt_tokens,
            completion: row.completion_tokens,
            cache_read: row.cache_read,
            cache_write: row.cache_write,
            reasoning: row.reasoning,
            compressed: row.compressed,
            cost_cents: row.cost_cents,
        }
    }
}

/// The "usage light" block every snapshot carries: a 90-day total plus
/// today's row, both read from the durable rollup. `available=false` means no
/// SQLite ledger is attached (the zeros are not a measured quiet day).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct UsageSnapshot {
    pub available: bool,
    pub totals_90d: UsageTotals,
    pub today: UsageTotals,
}

/// One day in the daily-usage series (Go `DailyPointView`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct DailyUsagePoint {
    pub day: String,
    pub requests: i64,
    pub prompt: i64,
    pub completion: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub reasoning: i64,
    pub cost_cents: i64,
}

/// Go `DailyUsageView` wire shape for the `daily_usage` action.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct UsageDayView {
    pub day: String,
    pub requests: i64,
    pub errors: i64,
    pub prompt: i64,
    pub completion: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub reasoning: i64,
    pub cost_cents: i64,
}

impl UsageDayView {
    fn from_row(row: &rr_store::UsageDayRow) -> Self {
        Self {
            day: row.day.clone(),
            requests: row.requests,
            errors: row.errors,
            prompt: row.prompt_tokens,
            completion: row.completion_tokens,
            cache_read: row.cache_read,
            cache_write: row.cache_write,
            reasoning: row.reasoning,
            cost_cents: row.cost_cents,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct UsageModelView {
    pub model: String,
    pub provider: String,
    pub requests: i64,
    pub errors: i64,
    pub prompt: i64,
    pub completion: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub reasoning: i64,
    /// The panel's wire name for `UsageModelRow::total_tokens`.
    pub total: i64,
    pub last_used: String,
    pub cost_cents: i64,
}

impl UsageModelView {
    fn from_row(row: rr_store::UsageModelRow) -> Self {
        Self {
            model: row.model,
            provider: row.provider,
            requests: row.requests,
            errors: row.errors,
            prompt: row.prompt_tokens,
            completion: row.completion_tokens,
            cache_read: row.cache_read,
            cache_write: row.cache_write,
            reasoning: row.reasoning,
            total: row.total_tokens,
            last_used: row.last_used,
            cost_cents: row.cost_cents,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct DailyUsageView {
    /// True when a SQLite rollup answered the query.
    pub available: bool,
    /// Number of active days in the returned series.
    pub days: u32,
    pub requests: i64,
    pub prompt: i64,
    pub completion: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub reasoning: i64,
    pub cost_cents: i64,
    pub series: Vec<DailyUsagePoint>,
}

/// One channel's on-demand health result (Go `ChannelHealth`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ChannelHealth {
    pub name: String,
    #[serde(rename = "type")]
    pub channel_type: String,
    pub endpoint: String,
    /// `direct` | `static` | `pool`.
    pub route: String,
    /// True when the route's transport exists in this process.
    pub transport_ready: bool,
    pub latency_ms: i64,
    pub http: u16,
    pub ok: bool,
    pub last_err: String,
}

/// Key health as tracked from request outcomes. Wiring request results into
/// `record_key_result` is the router's caller's job (see report); the state
/// itself is honest: `available=false` means nothing was recorded yet.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct KeyHealthView {
    pub provider: String,
    pub key_id: String,
    pub available: bool,
    pub healthy: bool,
    pub backoff_secs: i64,
    pub backoff_level: u32,
    pub failures: u32,
    pub requests: u64,
    pub errors: u64,
    pub last_status: u16,
    pub last_error: String,
    pub last_result_ms: i64,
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
    /// Config-import warnings (unknown/unimplemented Go keys).
    pub config_warnings: Vec<String>,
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
    UpsertProvider(crate::provider_input::ProviderInput),
    DeleteProvider {
        name: String,
    },
    /// Pull the provider's model catalog from upstream and union it with the
    /// local list (Go `SyncModels`). `prune` keeps only upstream ids plus
    /// disabled entries.
    #[serde(alias = "model_sync")]
    SyncProviderModels {
        #[serde(default)]
        provider: String,
        #[serde(default)]
        prune: bool,
    },
    /// One bounded chat completion through the live router.
    ModelTest {
        #[serde(default)]
        provider: String,
        #[serde(default)]
        model: String,
        #[serde(default)]
        prompt: String,
        #[serde(default)]
        max_tokens: u32,
    },
    /// Add/remove one model from `disabled_models` and persist it.
    #[serde(alias = "set_model_disabled")]
    SetModelEnabled {
        #[serde(default)]
        provider: String,
        #[serde(default)]
        model: String,
        #[serde(default)]
        enabled: Option<bool>,
        /// Our provisional spelling: `disabled=true` disables the model.
        #[serde(default)]
        disabled: Option<bool>,
    },
    /// Replace one model's reasoning effort; `effort: ""` removes it.
    SetModelReasoning {
        #[serde(default)]
        provider: String,
        #[serde(default)]
        model: String,
        #[serde(default)]
        effort: String,
    },
    /// Redacted YAML of the original config file.
    ConfigGet,
    /// Merge a redacted YAML edit into the original config file.
    #[serde(rename = "save_config", alias = "config_save")]
    ConfigSave {
        #[serde(default)]
        config: String,
    },
    /// The Go GUI is truthful here: the daemon does not hot-reload globals.
    ReloadConfig,
    /// Probe one pool key with a minimal chat through a provider-pinned router.
    TestKey {
        #[serde(default)]
        provider: String,
        #[serde(default)]
        key_id: String,
        #[serde(default)]
        model: String,
    },
    /// Enable/disable one virtual key without deleting it.
    SetKeyEnabled {
        #[serde(default)]
        name: String,
        #[serde(default)]
        enabled: bool,
    },
    /// Redraw one pool lane (`proxy` is the lane id); empty redraws all.
    RedrawLane {
        #[serde(default)]
        proxy: String,
    },
    ComboList,
    ComboSave {
        #[serde(default)]
        combo: crate::combos::ComboView,
        /// Flattened editor form: accepted when `combo` is absent.
        #[serde(default)]
        id: String,
        #[serde(default)]
        name: String,
        #[serde(default)]
        model: String,
        #[serde(default)]
        steps: Vec<rr_store::ComboStep>,
    },
    ComboDelete {
        #[serde(default)]
        id: String,
    },
    ComboTest {
        #[serde(default)]
        id: String,
        #[serde(default)]
        model: String,
        #[serde(default)]
        steps: Vec<rr_store::ComboStep>,
        #[serde(default)]
        prompt: String,
        #[serde(default)]
        max_tokens: u32,
        #[serde(default = "default_stop_on_error")]
        stop_on_error: bool,
    },
    BypassCatalog,
    BypassState,
    BypassRun {
        #[serde(default)]
        fresh: u32,
        #[serde(default)]
        model: String,
        #[serde(default)]
        all_params: bool,
    },
    BypassApply {
        #[serde(default)]
        id: String,
    },
    BypassReset,
    /// Open the DeepAI desktop sign-in, capture the loopback code, exchange it
    /// for an api-key and add it to `deepai-code` (Go `DeepAILogin`).
    DeepAILogin {
        #[serde(default)]
        provider: String,
    },
    /// Bring the WARP data plane up through wrouter. `server` is the optional
    /// wrouter server id; an empty value lets the daemon pick.
    ProxyConnect {
        #[serde(default)]
        server: String,
    },
    /// Tear the WARP data plane down (Go GUI `ProxyDisconnect`).
    ProxyDisconnect,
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
    /// Paginated/filtered journal read. `since` accepts RFC3339, a bare
    /// `YYYY-MM-DD`, or unix seconds/ms.
    QueryRequests {
        #[serde(default)]
        limit: u32,
        #[serde(default)]
        offset: u32,
        #[serde(default)]
        model: String,
        #[serde(default)]
        status: String,
        #[serde(default)]
        since: String,
        #[serde(default)]
        q: String,
    },
    /// One full journal row for the inspector.
    RequestDetail {
        #[serde(default)]
        id: i64,
    },
    /// Serialize the request or egress journal as CSV/JSON.
    ExportLogs {
        #[serde(default)]
        kind: String,
        #[serde(default)]
        format: String,
        #[serde(default)]
        limit: u32,
        #[serde(default)]
        model: String,
        #[serde(default)]
        status: String,
        #[serde(default)]
        since: String,
        #[serde(default)]
        q: String,
    },
    /// Recent normalized egress events.
    QueryEgress {
        #[serde(default)]
        limit: u32,
        #[serde(default)]
        since: String,
    },
    /// Per-model/provider/day analytics over 90 or 365 days.
    UsageAnalytics {
        #[serde(default)]
        days: u32,
    },
    DailyUsage {
        #[serde(default)]
        days: u32,
    },
    /// Probe one provider (or sweep all) with a bounded GET /models.
    Healthcheck {
        #[serde(default)]
        provider: String,
    },
    /// Clear a journal. Empty `kind` is the legacy log-ring clear; `request`
    /// and `proxies` clear the durable journals.
    ClearLogs {
        #[serde(default)]
        kind: String,
    },
}

fn default_stop_on_error() -> bool {
    true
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
            Self::UpsertProvider(_) => "upsert_provider",
            Self::DeleteProvider { .. } => "delete_provider",
            Self::SyncProviderModels { .. } => "sync_provider_models",
            Self::ModelTest { .. } => "model_test",
            Self::SetModelEnabled { .. } => "set_model_enabled",
            Self::SetModelReasoning { .. } => "set_model_reasoning",
            Self::ConfigGet => "config_get",
            Self::ConfigSave { .. } => "save_config",
            Self::ReloadConfig => "reload_config",
            Self::TestKey { .. } => "test_key",
            Self::SetKeyEnabled { .. } => "set_key_enabled",
            Self::RedrawLane { .. } => "redraw_lane",
            Self::ComboList => "combo_list",
            Self::ComboSave { .. } => "combo_save",
            Self::ComboDelete { .. } => "combo_delete",
            Self::ComboTest { .. } => "combo_test",
            Self::BypassCatalog => "bypass_catalog",
            Self::BypassState => "bypass_state",
            Self::BypassRun { .. } => "bypass_run",
            Self::BypassApply { .. } => "bypass_apply",
            Self::BypassReset => "bypass_reset",
            Self::DeepAILogin { .. } => "deepai_login",
            Self::ProxyConnect { .. } => "proxy_connect",
            Self::ProxyDisconnect => "proxy_disconnect",
            Self::AddProviderKeys { .. } => "add_provider_keys",
            Self::SetProviderKeyEnabled { .. } => "set_provider_key_enabled",
            Self::SetProviderKeyDefault { .. } => "set_provider_key_default",
            Self::QueryRequests { .. } => "query_requests",
            Self::RequestDetail { .. } => "request_detail",
            Self::ExportLogs { .. } => "export_logs",
            Self::QueryEgress { .. } => "query_egress",
            Self::UsageAnalytics { .. } => "usage_analytics",
            Self::DailyUsage { .. } => "daily_usage",
            Self::Healthcheck { .. } => "healthcheck",
            Self::ClearLogs { .. } => "clear_logs",
        }
    }

    /// Full struct update for tests that only exercise the nested `combo`.
    #[cfg(test)]
    pub(crate) fn combo_save(combo: crate::combos::ComboView) -> Self {
        Self::ComboSave {
            combo,
            id: String::new(),
            name: String::new(),
            model: String::new(),
            steps: Vec::new(),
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
    /// Action-specific payload: query rows, export content, analytics, health
    /// rows. `null` for actions that only report success. Additive: old
    /// clients that ignore unknown JSON fields keep working unchanged.
    #[serde(default)]
    pub data: serde_json::Value,
}

impl ActionResult {
    pub fn ok(message: impl Into<String>) -> Self {
        Self {
            ok: true,
            message: message.into(),
            secret: String::new(),
            key_id: String::new(),
            data: serde_json::Value::Null,
        }
    }

    pub fn err(message: impl Into<String>) -> Self {
        Self {
            ok: false,
            message: message.into(),
            secret: String::new(),
            key_id: String::new(),
            data: serde_json::Value::Null,
        }
    }

    /// Attach the action's structured payload to a result.
    pub fn with_data(mut self, data: serde_json::Value) -> Self {
        self.data = data;
        self
    }
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// Provider-key health tracker
// ---------------------------------------------------------------------------

/// First cooldown after a 401/429 without `Retry-After`, then doubled per
/// consecutive failure up to the cap (Go pool defaults).
const KEY_BACKOFF_BASE_SECS: i64 = 60;
const KEY_BACKOFF_MAX_SECS: i64 = 3600;
/// 5xx answers disable a key only after this many consecutive failures.
const KEY_DISABLE_AFTER: u32 = 3;
const KEY_5XX_COOLDOWN_SECS: i64 = 60;

#[derive(Clone, Debug, Default)]
struct KeyHealthEntry {
    failures: u32,
    backoff_level: u32,
    backoff_until_ms: i64,
    requests: u64,
    errors: u64,
    last_status: u16,
    last_error: String,
    last_result_ms: i64,
}

/// Process-global key-health book. Router selection is intentionally NOT
/// changed here: the data plane calls [`record_key_result`] after an upstream
/// answer, and the panel reads the state through the snapshot/actions.
static KEY_HEALTH: Mutex<Option<HashMap<String, KeyHealthEntry>>> = Mutex::new(None);

fn key_health_key(provider: &str, key_id: &str) -> String {
    format!("{provider}\u{1f}{key_id}")
}

fn retry_after_secs(raw: &str) -> Option<i64> {
    let secs = raw.trim().parse::<i64>().ok()?;
    Some(secs.clamp(0, KEY_BACKOFF_MAX_SECS))
}

fn key_error_text(status: u16) -> String {
    match status {
        401 => "unauthorized".into(),
        429 => "rate limited".into(),
        s if s >= 500 => format!("upstream {s}"),
        s => format!("HTTP {s}"),
    }
}

/// Record one upstream outcome for a provider key. `key` is the raw secret
/// (only its hash is retained). 401/429 apply exponential backoff (or the
/// upstream `Retry-After` seconds when present); 5xx disables the key after
/// three consecutive failures; any 2xx clears failures and backoff; other 4xx
/// answers are request problems and do not penalise the key (Go parity).
pub fn record_key_result(provider: &str, key: &str, status: u16, retry_after: Option<&str>) {
    record_key_result_at(provider, key, status, retry_after, now_ms());
}

/// Deterministic variant used by tests and offline replays.
pub fn record_key_result_at(
    provider: &str,
    key: &str,
    status: u16,
    retry_after: Option<&str>,
    now: i64,
) {
    let provider = provider.trim();
    if provider.is_empty() || key.is_empty() {
        return;
    }
    let key_id = provider_key_id(key);
    let mut guard = lock(&KEY_HEALTH);
    let map = guard.get_or_insert_with(HashMap::new);
    let entry = map.entry(key_health_key(provider, &key_id)).or_default();
    entry.requests = entry.requests.saturating_add(1);
    entry.last_status = status;
    entry.last_result_ms = now;
    if (200..300).contains(&status) {
        entry.failures = 0;
        entry.backoff_level = 0;
        entry.backoff_until_ms = 0;
        entry.last_error.clear();
        return;
    }
    entry.errors = entry.errors.saturating_add(1);
    entry.last_error = key_error_text(status);
    if status == 401 || status == 429 {
        entry.failures = entry.failures.saturating_add(1);
        entry.backoff_level = entry.backoff_level.saturating_add(1);
        let secs = retry_after.and_then(retry_after_secs).unwrap_or_else(|| {
            let shift = entry.backoff_level.saturating_sub(1).min(6);
            (KEY_BACKOFF_BASE_SECS.saturating_mul(1i64 << shift)).min(KEY_BACKOFF_MAX_SECS)
        });
        entry.backoff_until_ms = now.saturating_add(secs.saturating_mul(1000));
    } else if status >= 500 && entry.failures.saturating_add(1) >= KEY_DISABLE_AFTER {
        entry.failures = entry.failures.saturating_add(1);
        entry.backoff_until_ms = now.saturating_add(KEY_5XX_COOLDOWN_SECS * 1000);
    } else if status >= 500 {
        entry.failures = entry.failures.saturating_add(1);
    }
}

/// Current state for one key id (`ProviderKeyView::id`, the secret hash).
pub fn key_health_state(provider: &str, key_id: &str) -> Option<KeyHealthView> {
    key_health_state_at(provider, key_id, now_ms())
}

pub fn key_health_state_at(provider: &str, key_id: &str, now: i64) -> Option<KeyHealthView> {
    let guard = lock(&KEY_HEALTH);
    let entry = guard
        .as_ref()
        .and_then(|map| map.get(&key_health_key(provider.trim(), key_id.trim())))?;
    let active = now < entry.backoff_until_ms;
    let backoff_secs = if active {
        ((entry.backoff_until_ms - now) + 999) / 1000
    } else {
        0
    };
    Some(KeyHealthView {
        provider: provider.trim().to_string(),
        key_id: key_id.trim().to_string(),
        available: true,
        healthy: !active,
        backoff_secs,
        backoff_level: if active { entry.backoff_level } else { 0 },
        failures: if active { entry.failures } else { 0 },
        requests: entry.requests,
        errors: entry.errors,
        last_status: entry.last_status,
        last_error: entry.last_error.clone(),
        last_result_ms: entry.last_result_ms,
    })
}

/// All tracked keys for one provider (sorted by key id for stable output).
pub fn key_health_rows(provider: &str) -> Vec<KeyHealthView> {
    let provider = provider.trim();
    let ids: Vec<String> = {
        let guard = lock(&KEY_HEALTH);
        guard
            .as_ref()
            .map(|map| {
                map.keys()
                    .filter_map(|key| {
                        key.split_once('\u{1f}')
                            .filter(|(p, _)| *p == provider)
                            .map(|(_, id)| id.to_string())
                    })
                    .collect()
            })
            .unwrap_or_default()
    };
    let mut rows: Vec<KeyHealthView> = ids
        .into_iter()
        .filter_map(|id| key_health_state(provider, &id))
        .collect();
    rows.sort_by(|a, b| a.key_id.cmp(&b.key_id));
    rows
}

/// Drop all tracked key state (tests and an explicit operator reset).
pub fn reset_key_health() {
    *lock(&KEY_HEALTH) = None;
}

// ---------------------------------------------------------------------------
// Egress event journal + on-demand health cache
// ---------------------------------------------------------------------------

/// One egress/proxy outcome to append to the durable event journal. The router
/// and pool call [`Gateway::record_egress_event`] when a lane is used, rotated
/// or refused; the panel reads the normalized rows back through the snapshot
/// and `query_egress`.
#[derive(Clone, Debug, Default)]
pub struct NewEgressEvent {
    pub kind: String,
    pub proxy: String,
    pub ip: String,
    pub provider: String,
    /// HTTP/transport status when one exists; 0 when the event is not an
    /// HTTP answer.
    pub status: i64,
    pub ok: Option<bool>,
    pub message: String,
    pub latency_ms: Option<i64>,
}

impl Gateway {
    pub fn record_egress_event(&self, event: NewEgressEvent) {
        let Some(store) = &self.store else {
            return;
        };
        let mut data = serde_json::Map::new();
        data.insert("proxy".into(), json!(event.proxy));
        data.insert("ip".into(), json!(event.ip));
        data.insert("provider".into(), json!(event.provider));
        data.insert("status".into(), json!(event.status));
        if let Some(ok) = event.ok {
            data.insert("ok".into(), json!(ok));
        }
        data.insert("message".into(), json!(event.message));
        if let Some(latency) = event.latency_ms {
            data.insert("latency_ms".into(), json!(latency));
        }
        store.event(rr_store::NewEvent {
            source: "proxy".into(),
            kind: if event.kind.trim().is_empty() {
                "proxy_event".into()
            } else {
                event.kind
            },
            lane_id: event.ip,
            data: serde_json::Value::Object(data),
            ..Default::default()
        });
    }
}

const HEALTH_TTL: Duration = Duration::from_secs(30);
const HEALTH_TIMEOUT: Duration = Duration::from_secs(5);
const HEALTH_CONCURRENCY: usize = 4;

#[derive(Clone, Debug)]
struct CachedHealth {
    at: Instant,
    checked_at_ms: i64,
    row: ChannelHealth,
}

/// Health rows keyed by `provider name + base_url`, so a config edit starts a
/// fresh row. The cache is process-global like the Go GUI's `healthCache`.
static HEALTH_CACHE: Mutex<Option<HashMap<String, CachedHealth>>> = Mutex::new(None);
/// One sweep at a time: a second tab/action never multiplies upstream probes.
static HEALTH_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn health_cache_key(name: &str, base_url: &str) -> String {
    format!("{name}\u{1f}{base_url}")
}

impl Gateway {
    fn health_route(&self, provider: &ProviderConfig) -> (&'static str, bool) {
        if provider.uses_gate() {
            if self.pool.is_some() {
                ("pool", true)
            } else if provider.proxy.is_some() {
                ("static", true)
            } else {
                ("pool", false)
            }
        } else if provider.proxy.is_some() {
            ("static", true)
        } else {
            ("direct", true)
        }
    }

    /// Cached health rows for the currently configured providers. Never
    /// probes: a snapshot costs no network. `checked_at_ms` is the newest
    /// cache timestamp, 0 when no check has run.
    fn cached_health_rows(&self) -> (Vec<ChannelHealth>, i64) {
        let mut out = Vec::new();
        let mut newest = 0i64;
        {
            let guard = lock(&HEALTH_CACHE);
            let Some(cache) = guard.as_ref() else {
                return (out, newest);
            };
            for provider in self.router.provider_snapshots() {
                let key = health_cache_key(&provider.name, &provider.base_url);
                if let Some(hit) = cache.get(&key) {
                    newest = newest.max(hit.checked_at_ms);
                    out.push(hit.row.clone());
                }
            }
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        (out, newest)
    }

    /// Probe `provider` or sweep every configured provider. Results are
    /// cached for 30 s; a provider-scoped call only refreshes that row.
    /// Returns `(rows, all_from_cache)`.
    pub async fn healthcheck(
        &self,
        provider: Option<&str>,
    ) -> Result<(Vec<ChannelHealth>, bool), String> {
        let selected: Vec<(String, ProviderConfig)> =
            match provider.map(str::trim).filter(|p| !p.is_empty()) {
                Some(name) => {
                    let cfg = self
                        .router
                        .provider(name)
                        .ok_or_else(|| format!("unknown provider {name:?}"))?;
                    vec![(cfg.name.clone(), cfg)]
                }
                None => self
                    .router
                    .provider_snapshots()
                    .into_iter()
                    .filter_map(|snapshot| {
                        let cfg = self.router.provider(&snapshot.name)?;
                        Some((cfg.name.clone(), cfg))
                    })
                    .collect(),
            };
        if selected.is_empty() {
            return Ok((Vec::new(), true));
        }
        let _guard = HEALTH_LOCK.lock().await;
        let now = Instant::now();
        let mut rows: Vec<ChannelHealth> = Vec::with_capacity(selected.len());
        let mut stale: Vec<(String, ProviderConfig, String)> = Vec::new();
        {
            let cache = lock(&HEALTH_CACHE);
            for (name, cfg) in &selected {
                let key = health_cache_key(name, &cfg.base_url);
                match cache.as_ref().and_then(|map| map.get(&key)) {
                    Some(hit) if now.duration_since(hit.at) < HEALTH_TTL => {
                        rows.push(hit.row.clone())
                    }
                    _ => stale.push((name.clone(), cfg.clone(), key)),
                }
            }
        }
        let all_cached = stale.is_empty();
        if !stale.is_empty() {
            let probes = stream::iter(stale.into_iter().map(|(name, cfg, key)| async move {
                let row = self.probe_provider_health(&name, &cfg).await;
                (key, row)
            }));
            let results: Vec<(String, ChannelHealth)> =
                probes.buffer_unordered(HEALTH_CONCURRENCY).collect().await;
            let mut cache = lock(&HEALTH_CACHE);
            let map = cache.get_or_insert_with(HashMap::new);
            let checked_at = now_ms();
            for (key, row) in results {
                rows.push(row.clone());
                map.insert(
                    key,
                    CachedHealth {
                        at: Instant::now(),
                        checked_at_ms: checked_at,
                        row,
                    },
                );
            }
        }
        rows.sort_by(|a, b| a.name.cmp(&b.name));
        Ok((rows, all_cached))
    }

    async fn probe_provider_health(&self, name: &str, provider: &ProviderConfig) -> ChannelHealth {
        let (route, ready) = self.health_route(provider);
        let mut row = ChannelHealth {
            name: name.to_string(),
            channel_type: "provider".into(),
            endpoint: provider.base_url.clone(),
            route: route.into(),
            transport_ready: ready,
            ..Default::default()
        };
        let base = provider.base_url.trim_end_matches('/');
        let started = Instant::now();
        let status = match self.probe_get(&format!("{base}/models"), provider).await {
            Ok(status) => Some(status),
            Err(_) => {
                // Network-level failure: the bare base is the Go fallback. An
                // HTTP answer from /models is never retried on `/`.
                self.probe_get(base, provider).await.ok()
            }
        };
        row.latency_ms = started.elapsed().as_millis().min(i64::MAX as u128) as i64;
        match status {
            Some(status) => {
                row.http = status;
                row.ok = status < 400;
                if !row.ok {
                    row.last_err = format!("HTTP {status}");
                }
            }
            None => row.last_err = format!("{name}: transport error/timeout"),
        }
        row
    }

    async fn probe_get(&self, url: &str, provider: &ProviderConfig) -> Result<u16, String> {
        let uri = url
            .parse::<http::Uri>()
            .map_err(|e| format!("invalid probe url {url}: {e}"))?;
        let mut builder = http::Request::builder()
            .method(http::Method::GET)
            .uri(uri)
            .header(ACCEPT, "application/json")
            .header("user-agent", "ai-router-gui/health");
        if provider.auth_mode.eq_ignore_ascii_case("public") {
            builder = builder.header(AUTHORIZATION, "Bearer public");
        } else if !provider.auth_mode.eq_ignore_ascii_case("none") {
            if let Some(key) = provider.api_keys.first() {
                builder = builder.header(AUTHORIZATION, format!("Bearer {key}"));
            }
        }
        let req = builder
            .body(Full::new(Bytes::new()))
            .map_err(|e| format!("build probe: {e}"))?;
        match tokio::time::timeout(HEALTH_TIMEOUT, self.client.request(req)).await {
            Ok(Ok(resp)) => Ok(resp.status().as_u16()),
            Ok(Err(e)) => Err(e.to_string()),
            Err(_) => Err("probe timed out".into()),
        }
    }
}

/// Normalize one stored event row into the panel's egress shape. Missing
/// fields stay empty/null; nothing is inferred beyond `ok=false` when neither
/// `ok` nor a status was recorded.
pub fn egress_event_view(row: rr_store::EventRow) -> EgressEventView {
    fn text(data: &serde_json::Value, keys: &[&str]) -> String {
        keys.iter()
            .find_map(|key| data.get(*key).and_then(serde_json::Value::as_str))
            .unwrap_or_default()
            .to_string()
    }
    let status = row
        .data
        .get("status")
        .and_then(serde_json::Value::as_i64)
        .or_else(|| {
            row.data
                .get("http_status")
                .and_then(serde_json::Value::as_i64)
        })
        .unwrap_or(0);
    let ok = row
        .data
        .get("ok")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    EgressEventView {
        id: row.id,
        ts_ms: rr_store::clock::unix_ms_from_ts(&row.ts).unwrap_or(0),
        ts: row.ts,
        kind: row.kind,
        proxy: text(&row.data, &["proxy", "proxy_url", "channel"]),
        ip: {
            let ip = text(&row.data, &["ip", "public_ip", "virtual_ip"]);
            if ip.is_empty() {
                row.lane_id
            } else {
                ip
            }
        },
        provider: text(&row.data, &["provider"]),
        status,
        ok,
        message: text(&row.data, &["message", "error", "action"]),
        latency_ms: row
            .data
            .get("latency_ms")
            .and_then(serde_json::Value::as_i64),
    }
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
                        "set_provider_key_default", "query_requests", "request_detail",
                        "export_logs", "query_egress", "usage_analytics", "daily_usage",
                        "healthcheck", "clear_logs"
                    ],
                }),
            )
        }
    };
    // Probes report the upstream verdict as data: a 500 from the provider is
    // still a completed probe and must stay HTTP 200 for the panel.
    let probe = matches!(
        &action,
        UiAction::Healthcheck { .. }
            | UiAction::ModelTest { .. }
            | UiAction::TestKey { .. }
            | UiAction::ComboTest { .. }
            | UiAction::TestProvider { .. }
    );
    let result = gw.run_action(action).await;
    // A failed mutation/read is a rejected action: 400 with the ActionResult
    // the panel renders. Validation failures must not look like success.
    let status = if result.ok || probe {
        StatusCode::OK
    } else {
        StatusCode::BAD_REQUEST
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

    /// Go `DeepAILogin`: browser sign-in, loopback code capture, exchange and
    /// key append. The loopback listener and exchange are blocking, so they
    /// run on a blocking worker; the action worker stays free for other calls.
    pub(crate) async fn deepai_login_action(&self, provider: &str) -> ActionResult {
        let name = if provider.trim().is_empty() {
            crate::deepai::PROVIDER.to_string()
        } else {
            provider.trim().to_string()
        };
        let mint = self
            .deepai_mint
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        let minted = match tokio::task::spawn_blocking(move || match mint {
            Some(mint) => mint(),
            None => crate::deepai::login(&crate::deepai::open_browser),
        })
        .await
        {
            Ok(Ok(minted)) => minted,
            Ok(Err(err)) => return ActionResult::err(format!("DeepAI sign-in: {err}")),
            Err(err) => return ActionResult::err(format!("DeepAI sign-in task failed: {err}")),
        };
        if self.router.provider(&name).is_none() {
            let mut headers = BTreeMap::new();
            for (key, value) in crate::deepai::provider_headers() {
                headers.insert(key.to_string(), value);
            }
            let cfg = ProviderConfig {
                name: name.clone(),
                base_url: "https://api.deepai.org/deepai_code".into(),
                models: crate::deepai::MODELS
                    .iter()
                    .map(|id| id.to_string())
                    .collect(),
                transport: "direct".into(),
                auth_mode: "api-key".into(),
                headers,
                timeout_s: 300,
                ..ProviderConfig::default()
            };
            if let Err(err) = self.router.upsert_provider(cfg) {
                return ActionResult::err(format!(
                    "DeepAI key minted but provider {name:?} was not created: {err}"
                ));
            }
        }
        let added = self.add_provider_keys(&name, vec![minted.api_key.clone()]);
        if !added.ok {
            return added;
        }
        let masked = if minted.api_key.len() > 12 {
            format!(
                "{}…{}",
                &minted.api_key[..8],
                &minted.api_key[minted.api_key.len() - 4..]
            )
        } else {
            "***".to_string()
        };
        let user = if minted.username.is_empty() {
            String::new()
        } else {
            format!(" ({})", minted.username)
        };
        ActionResult::ok(format!(
            "{name}: key {masked} added{user}; {}",
            added.message
        ))
        .with_data(json!({
            "provider": name,
            "username": minted.username,
            "key": masked,
        }))
    }

    /// Connect the WARP data plane through the configured wrouter API. The Go
    /// GUI exposes `ProxyConnect`/`ProxyDisconnect` (`internal/gui/proxy.go:
    /// 204-224`); the panel action and the admin route share this body.
    pub(crate) async fn proxy_connect_action(&self, server: &str) -> ActionResult {
        let Some(pool) = self.pool.clone() else {
            return ActionResult::err(
                "proxy control requires a configured pool API: set pool.url to the wrouter daemon",
            );
        };
        match pool.connect_proxy(server.trim()).await {
            Ok(status) => {
                let body = json!({"status": status, "server": server.trim()});
                ActionResult::ok(format!("proxy connect: {status}")).with_data(body)
            }
            Err(err) => ActionResult::err(format!("proxy connect: {err}")),
        }
    }

    /// Disconnect the WARP data plane through the configured wrouter API.
    pub(crate) async fn proxy_disconnect_action(&self) -> ActionResult {
        let Some(pool) = self.pool.clone() else {
            return ActionResult::err(
                "proxy control requires a configured pool API: set pool.url to the wrouter daemon",
            );
        };
        match pool.disconnect_proxy().await {
            Ok(status) => ActionResult::ok(format!("proxy disconnect: {status}"))
                .with_data(json!({"status": status})),
            Err(err) => ActionResult::err(format!("proxy disconnect: {err}")),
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
            config_warnings: config.config_warnings.clone(),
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
            account: String::new(),
            connection_id: String::new(),
            lane_id: String::new(),
            group64: String::new(),
            public_ip: String::new(),
            duration_ms: duration.as_millis().min(u64::MAX as u128) as u64,
            waited_ms: 0,
            attempts: 0,
            retry_ms: 0,
            ttfb_ms: 0,
            prompt: usage.prompt_tokens.max(0) as u64,
            completion: usage.completion_tokens.max(0) as u64,
            cache_read: usage.cache_read.max(0) as u64,
            cache_write: usage.cache_write.max(0) as u64,
            reasoning: usage.reasoning.max(0) as u64,
            compressed: usage.compressed.max(0) as u64,
            cost_cents: 0,
            status: if ok { "ok".into() } else { "error".into() },
            http_status,
            error: error.to_string(),
            proxy: String::new(),
            method: "POST".into(),
            path: path.to_string(),
            combo_name: String::new(),
            combo_step_id: String::new(),
            combo_path: Vec::new(),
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

    /// Refresh the cached pool snapshot. A failed refresh keeps the last good
    /// snapshot and marks it stale. `PoolState` is the panel's source of
    /// truth; this runs every few seconds, so it must not touch SQLite.
    pub async fn refresh_pool_view(&self) {
        let Some(pool) = &self.pool else {
            return;
        };
        match pool.snapshot().await {
            Ok(out) => {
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
        // Durable side blocks: egress events, usage light, cached health.
        let (egress, egress_error): (Vec<EgressEventView>, Option<String>) = match &self.store {
            Some(store) => match store.egress_events(REQUEST_HISTORY_LIMIT, None) {
                Ok(rows) => (rows.into_iter().map(egress_event_view).collect(), None),
                Err(e) => (Vec::new(), Some(e.to_string())),
            },
            None => (Vec::new(), None),
        };
        let mut usage = UsageSnapshot::default();
        if let Some(store) = &self.store {
            usage.available = true;
            if let Some(totals) = store.usage_totals(90) {
                usage.totals_90d = UsageTotals::from_day(&totals);
            }
            if let Some(today) = store.usage_days(1).last() {
                usage.today = UsageTotals::from_day(today);
            }
        }
        // The panel's home screen draws its chart, heatmap and top-model
        // sparks from these two blocks. Without them a live panel falls back
        // to "no daily data" even when the ledger has a full rollup.
        let usage_days: Vec<UsageDayView> = self
            .store
            .as_ref()
            .map(|store| {
                store
                    // The home calendar spans eight months; the lighter 90-day
                    // rollup would leave every month before October empty.
                    .usage_days(365)
                    .iter()
                    .map(UsageDayView::from_row)
                    .collect()
            })
            .unwrap_or_default();
        let usage_models: Vec<UsageModelView> = self
            .store
            .as_ref()
            .and_then(|store| store.usage_by_model(90).ok())
            .unwrap_or_default()
            .into_iter()
            .map(UsageModelView::from_row)
            .collect();
        let (health, health_checked_at_ms) = self.cached_health_rows();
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
                        let health = key_health_state(&p.name, &id);
                        ProviderKeyView {
                            id,
                            masked: k.masked,
                            enabled: k.enabled,
                            default,
                            proxy: String::new(),
                            requests: k.requests,
                            errors: k.errors,
                            last_used_ms: k.last_used_ms,
                            backoff_secs: health.as_ref().map(|h| h.backoff_secs).unwrap_or(0),
                            failures: health.as_ref().map(|h| h.failures).unwrap_or(0),
                            healthy: k.enabled
                                && health.as_ref().map(|h| h.healthy).unwrap_or(true),
                            health_available: health.is_some(),
                            quota: None,
                        }
                    })
                    .collect();
                if let Some(entry) = key_entry {
                    for (id, secret) in &entry.disabled {
                        let health = key_health_state(&p.name, id);
                        keys.push(ProviderKeyView {
                            id: id.clone(),
                            masked: mask(secret),
                            enabled: false,
                            default: false,
                            proxy: String::new(),
                            requests: 0,
                            errors: 0,
                            last_used_ms: None,
                            backoff_secs: health.as_ref().map(|h| h.backoff_secs).unwrap_or(0),
                            failures: health.as_ref().map(|h| h.failures).unwrap_or(0),
                            healthy: false,
                            health_available: health.is_some(),
                            quota: None,
                        });
                    }
                }
                let keys_total = keys.len();
                let keys_healthy = keys.iter().filter(|k| k.healthy).count();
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
                let auth_mode = cfg
                    .as_ref()
                    .map(|c| c.auth_mode.clone())
                    .unwrap_or_default();
                let transport = cfg
                    .as_ref()
                    .map(|c| c.transport.clone())
                    .unwrap_or_default();
                let proxy = cfg
                    .as_ref()
                    .and_then(|c| c.proxy.clone())
                    .unwrap_or_default();
                let user_agent = cfg
                    .as_ref()
                    .map(|c| c.user_agent.clone())
                    .unwrap_or_default();
                let responses_api = cfg.as_ref().is_some_and(|c| c.responses_api);
                let responses_models = cfg
                    .as_ref()
                    .map(|c| c.responses_models.clone())
                    .unwrap_or_default();
                let timeout_s = cfg.as_ref().map(|c| c.timeout_s).unwrap_or(0);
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
                    tier: p.tier.clone(),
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
                    auth_mode,
                    transport,
                    proxy,
                    user_agent,
                    responses_api,
                    responses_models,
                    timeout_s,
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
        if let Some(error) = egress_error {
            unavailable.push(format!("egress: {error}"));
        }
        if !pool_state.configured {
            unavailable.push("pool: no pool API or static lanes configured".into());
        } else if let Some(warning) = &pool_state.warning {
            unavailable.push(format!("pool: {warning}"));
        }
        drop(pool_state);
        if self.pool.is_none() {
            // With a live wrouter, ReloadBook refreshes the pool snapshot; a
            // static list or no pool has nothing live to re-read.
            unavailable
                .push("book: no live pool API; /admin/reload-book reports reloaded:false".into());
        }
        if config.prices.is_empty() {
            unavailable.push("cost: no price table configured".into());
        }
        for warning in &config.config_warnings {
            unavailable.push(format!("config: {warning}"));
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
            egress,
            usage,
            usage_days,
            usage_models,
            bypass: self.bypass_ui_state(),
            health,
            health_checked_at_ms,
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

    fn query_requests_action(
        &self,
        limit: u32,
        offset: u32,
        model: String,
        status: String,
        since: String,
        q: String,
    ) -> ActionResult {
        let Some(store) = &self.store else {
            return ActionResult::err("store unavailable: SQLite ledger is not configured");
        };
        let limit = limit.clamp(1, 500);
        let query = rr_store::RequestQuery {
            limit,
            offset,
            model,
            status,
            since: (!since.trim().is_empty()).then_some(since),
            q,
        };
        match store.query_requests(&query) {
            Ok(rows) => {
                let count = rows.len();
                let rows: Vec<RequestRow> = rows.into_iter().map(request_row).collect();
                ActionResult::ok(format!("{count} request rows")).with_data(json!({
                    "rows": rows,
                    "count": count,
                    "limit": limit,
                    "offset": offset,
                    "next_offset": if count == limit as usize { offset.saturating_add(limit) } else { 0 },
                }))
            }
            Err(e) => ActionResult::err(format!("request query failed: {e}")),
        }
    }

    fn request_detail_action(&self, id: i64) -> ActionResult {
        if id <= 0 {
            return ActionResult::err("request id must be positive");
        }
        let Some(store) = &self.store else {
            return ActionResult::err("store unavailable: SQLite ledger is not configured");
        };
        match store.request_by_id(id) {
            Ok(Some(row)) => {
                let row = request_row(row);
                ActionResult::ok(format!("request {id}")).with_data(json!({ "row": row }))
            }
            Ok(None) => ActionResult::err(format!("request {id} not found")),
            Err(e) => ActionResult::err(format!("request detail failed: {e}")),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn export_logs_action(
        &self,
        kind: &str,
        format: &str,
        limit: u32,
        model: String,
        status: String,
        since: String,
        q: String,
    ) -> ActionResult {
        let Some(store) = &self.store else {
            return ActionResult::err("store unavailable: SQLite ledger is not configured");
        };
        let kind = kind.trim().to_ascii_lowercase();
        let kind = if kind.is_empty() {
            "request".to_string()
        } else {
            kind
        };
        let format = format.trim().to_ascii_lowercase();
        let format = if format.is_empty() {
            "json".to_string()
        } else {
            format
        };
        if format != "csv" && format != "json" {
            return ActionResult::err("format must be csv or json");
        }
        let limit = if limit == 0 {
            5000
        } else {
            limit.clamp(1, 5000)
        };
        match kind.as_str() {
            "request" | "requests" => {
                let filtered = !model.trim().is_empty()
                    || !status.trim().is_empty()
                    || !since.trim().is_empty()
                    || !q.trim().is_empty();
                let rows = if filtered {
                    let query = rr_store::RequestQuery {
                        limit,
                        offset: 0,
                        model,
                        status,
                        since: (!since.trim().is_empty()).then_some(since),
                        q,
                    };
                    match store.query_requests(&query) {
                        Ok(mut rows) => {
                            rows.reverse();
                            rows
                        }
                        Err(e) => return ActionResult::err(format!("export failed: {e}")),
                    }
                } else {
                    match store.export_requests(limit) {
                        Ok(rows) => rows,
                        Err(e) => return ActionResult::err(format!("export failed: {e}")),
                    }
                };
                let rows: Vec<RequestRow> = rows.into_iter().map(request_row).collect();
                let (content, content_type) = if format == "csv" {
                    (request_csv(&rows), "text/csv; charset=utf-8".to_string())
                } else {
                    match serde_json::to_string_pretty(&rows) {
                        Ok(content) => (content, "application/json".to_string()),
                        Err(e) => return ActionResult::err(format!("export encode failed: {e}")),
                    }
                };
                let count = rows.len();
                let filename = format!("requests.{format}");
                ActionResult::ok(format!("exported {count} request rows as {format}")).with_data(
                    json!({
                        "kind": "request",
                        "format": format,
                        "content_type": content_type,
                        "filename": filename,
                        "count": count,
                        "content": content,
                    }),
                )
            }
            "proxies" | "proxy" | "egress" => {
                let rows = match store
                    .egress_events(limit, (!since.trim().is_empty()).then_some(since.as_str()))
                {
                    Ok(rows) => rows,
                    Err(e) => return ActionResult::err(format!("export failed: {e}")),
                };
                let rows: Vec<EgressEventView> = rows.into_iter().map(egress_event_view).collect();
                let (content, content_type) = if format == "csv" {
                    (egress_csv(&rows), "text/csv; charset=utf-8".to_string())
                } else {
                    match serde_json::to_string_pretty(&rows) {
                        Ok(content) => (content, "application/json".to_string()),
                        Err(e) => return ActionResult::err(format!("export encode failed: {e}")),
                    }
                };
                let count = rows.len();
                let filename = format!("proxies.{format}");
                ActionResult::ok(format!("exported {count} egress rows as {format}")).with_data(
                    json!({
                        "kind": "proxies",
                        "format": format,
                        "content_type": content_type,
                        "filename": filename,
                        "count": count,
                        "content": content,
                    }),
                )
            }
            other => ActionResult::err(format!("unknown log kind {other:?}")),
        }
    }

    fn query_egress_action(&self, limit: u32, since: String) -> ActionResult {
        let Some(store) = &self.store else {
            return ActionResult::err("store unavailable: SQLite ledger is not configured");
        };
        let limit = limit.clamp(1, 500);
        match store.egress_events(limit, (!since.trim().is_empty()).then_some(since.as_str())) {
            Ok(mut rows) => {
                // Newest first for the screen; the snapshot keeps chronology.
                rows.reverse();
                let count = rows.len();
                let rows: Vec<EgressEventView> = rows.into_iter().map(egress_event_view).collect();
                ActionResult::ok(format!("{count} egress rows")).with_data(json!({
                    "rows": rows,
                    "count": count,
                    "limit": limit,
                }))
            }
            Err(e) => ActionResult::err(format!("egress query failed: {e}")),
        }
    }

    fn usage_analytics_action(&self, days: u32) -> ActionResult {
        let Some(store) = &self.store else {
            return ActionResult::err("store unavailable: SQLite ledger is not configured");
        };
        let days = if days == 0 { 90 } else { days.clamp(1, 730) };
        let totals = match store.usage_totals(days) {
            Some(row) => UsageTotals::from_day(&row),
            None => return ActionResult::err("usage query failed"),
        };
        let by_model = match store.usage_by_model(days) {
            Ok(rows) => rows,
            Err(e) => return ActionResult::err(format!("usage query failed: {e}")),
        };
        let by_provider = store.usage_by_provider(days);
        let days_rows = store.usage_days(days);
        let day_models = match store.usage_day_models(days) {
            Ok(rows) => rows,
            Err(e) => return ActionResult::err(format!("usage query failed: {e}")),
        };
        let series: Vec<DailyUsagePoint> = days_rows
            .iter()
            .map(|row| DailyUsagePoint {
                day: row.day.clone(),
                requests: row.requests,
                prompt: row.prompt_tokens,
                completion: row.completion_tokens,
                cache_read: row.cache_read,
                cache_write: row.cache_write,
                reasoning: row.reasoning,
                cost_cents: row.cost_cents,
            })
            .collect();
        let models: Vec<serde_json::Value> = by_model
            .iter()
            .map(|row| {
                json!({
                    "model": row.model,
                    "provider": row.provider,
                    "requests": row.requests,
                    "errors": row.errors,
                    "prompt": row.prompt_tokens,
                    "completion": row.completion_tokens,
                    "cache_read": row.cache_read,
                    "cache_write": row.cache_write,
                    "reasoning": row.reasoning,
                    "total": row.total_tokens,
                    "last_used": row.last_used,
                    "cost_cents": row.cost_cents,
                })
            })
            .collect();
        let providers: Vec<serde_json::Value> = by_provider
            .iter()
            .map(|row| {
                json!({
                    "provider": row.provider,
                    "requests": row.requests,
                    "errors": row.errors,
                    "prompt": row.prompt_tokens,
                    "completion": row.completion_tokens,
                    "cache_read": row.cache_read,
                    "cache_write": row.cache_write,
                    "reasoning": row.reasoning,
                    "total": row.total_tokens,
                    "last_used": row.last_used,
                    "cost_cents": row.cost_cents,
                })
            })
            .collect();
        let per_day: Vec<serde_json::Value> = day_models
            .iter()
            .map(|row| {
                json!({
                    "day": row.day,
                    "model": row.model,
                    "provider": row.provider,
                    "requests": row.requests,
                    "errors": row.errors,
                    "prompt": row.prompt_tokens,
                    "completion": row.completion_tokens,
                    "cache_read": row.cache_read,
                    "cache_write": row.cache_write,
                    "reasoning": row.reasoning,
                    "cost_cents": row.cost_cents,
                })
            })
            .collect();
        let count = models.len();
        ActionResult::ok(format!("usage analytics: {days} days, {count} models")).with_data(json!({
            "days": days,
            "totals": totals,
            "by_model": models,
            "by_provider": providers,
            "series": series,
            "per_day_model": per_day,
        }))
    }

    fn daily_usage_action(&self, days: u32) -> ActionResult {
        let Some(store) = &self.store else {
            return ActionResult::err("store unavailable: SQLite ledger is not configured");
        };
        let days = if days == 0 { 90 } else { days.clamp(1, 730) };
        let rows = store.usage_days(days);
        let mut view = DailyUsageView {
            available: true,
            days: rows.len() as u32,
            series: Vec::with_capacity(rows.len()),
            ..Default::default()
        };
        for row in &rows {
            view.requests += row.requests;
            view.prompt += row.prompt_tokens;
            view.completion += row.completion_tokens;
            view.cache_read += row.cache_read;
            view.cache_write += row.cache_write;
            view.reasoning += row.reasoning;
            view.cost_cents += row.cost_cents;
            view.series.push(DailyUsagePoint {
                day: row.day.clone(),
                requests: row.requests,
                prompt: row.prompt_tokens,
                completion: row.completion_tokens,
                cache_read: row.cache_read,
                cache_write: row.cache_write,
                reasoning: row.reasoning,
                cost_cents: row.cost_cents,
            });
        }
        let active = view.days;
        ActionResult::ok(format!("daily usage: {active} active days")).with_data(json!(view))
    }

    async fn healthcheck_action(&self, provider: String) -> ActionResult {
        let provider = provider.trim();
        let selected = (!provider.is_empty()).then_some(provider);
        match self.healthcheck(selected).await {
            Ok((rows, cached)) => {
                let count = rows.len();
                ActionResult::ok(format!(
                    "{count} provider rows ({}), checked",
                    if cached { "cached" } else { "live" }
                ))
                .with_data(json!({
                    "rows": rows,
                    "count": count,
                    "cached": cached,
                    "checked_at_ms": now_ms(),
                }))
            }
            Err(e) => ActionResult::err(e),
        }
    }

    fn clear_logs_action(&self, kind: &str) -> ActionResult {
        let kind = kind.trim().to_ascii_lowercase();
        match kind.as_str() {
            "" | "log" | "logs" => {
                self.logs.clear();
                ActionResult::ok("log ring cleared")
            }
            "request" | "requests" => {
                let Some(store) = &self.store else {
                    return ActionResult::err("store unavailable: SQLite ledger is not configured");
                };
                match store.clear_requests() {
                    Ok(n) => ActionResult::ok(format!("cleared {n} request rows"))
                        .with_data(json!({ "kind": "request", "cleared": n })),
                    Err(e) => ActionResult::err(format!("request journal clear failed: {e}")),
                }
            }
            "proxies" | "proxy" | "egress" => {
                let Some(store) = &self.store else {
                    return ActionResult::err("store unavailable: SQLite ledger is not configured");
                };
                match store.clear_egress_events() {
                    Ok(n) => ActionResult::ok(format!("cleared {n} egress rows"))
                        .with_data(json!({ "kind": "proxies", "cleared": n })),
                    Err(e) => ActionResult::err(format!("egress journal clear failed: {e}")),
                }
            }
            other => ActionResult::err(format!("unknown log kind {other:?}")),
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
            UiAction::RedrawLane { proxy } => self.redraw_lane_action(&proxy).await,
            UiAction::ReloadBook => {
                if self.pool.is_none() {
                    // No file-backed book exists in Rust; a static lane list
                    // is configuration, not a live pool. Report that state as
                    // an honest non-error, matching `/admin/reload-book`.
                    let (configured, total) = {
                        let state = lock(&self.pool_state);
                        (state.configured, state.view.total)
                    };
                    let detail = if configured {
                        format!(
                            "no live pool API: {total} static lane(s) configured; liveness is not probed"
                        )
                    } else {
                        "no pool configured".to_string()
                    };
                    return ActionResult::ok("no live pool to refresh").with_data(json!({
                        "reloaded": false,
                        "lanes": null,
                        "detail": detail,
                    }));
                }
                match self.refresh_live_pool().await {
                    Ok(lanes) => ActionResult::ok(format!("pool refreshed: {lanes} up lane(s)"))
                        .with_data(json!({"reloaded": true, "lanes": lanes})),
                    Err(err) => ActionResult::err(format!("pool refresh failed: {err}")),
                }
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
            UiAction::QueryRequests {
                limit,
                offset,
                model,
                status,
                since,
                q,
            } => self.query_requests_action(limit, offset, model, status, since, q),
            UiAction::RequestDetail { id } => self.request_detail_action(id),
            UiAction::ExportLogs {
                kind,
                format,
                limit,
                model,
                status,
                since,
                q,
            } => self.export_logs_action(&kind, &format, limit, model, status, since, q),
            UiAction::QueryEgress { limit, since } => self.query_egress_action(limit, since),
            UiAction::UsageAnalytics { days } => self.usage_analytics_action(days),
            UiAction::DailyUsage { days } => self.daily_usage_action(days),
            UiAction::Healthcheck { provider } => self.healthcheck_action(provider).await,
            UiAction::ClearLogs { kind } => self.clear_logs_action(&kind),
            UiAction::UpsertProvider(input) => self.upsert_provider_action(input),
            UiAction::DeleteProvider { name } => match self.router.delete_provider(&name) {
                Ok(()) => match self.remove_provider_key_state(&name) {
                    Ok(()) => ActionResult::ok("provider deleted and applied"),
                    Err(e) => ActionResult::ok(format!(
                        "provider deleted and applied; key sidecar not cleaned: {e}"
                    )),
                },
                Err(e) => ActionResult::err(format!("provider not deleted: {e}")),
            },
            UiAction::SyncProviderModels { provider, prune } => {
                self.model_sync_action(&provider, prune).await
            }
            UiAction::ModelTest {
                provider,
                model,
                prompt,
                max_tokens,
            } => {
                self.model_test_action(&provider, &model, &prompt, max_tokens)
                    .await
            }
            UiAction::SetModelEnabled {
                provider,
                model,
                enabled,
                disabled,
            } => {
                let disabled = disabled
                    .or_else(|| enabled.map(|enabled| !enabled))
                    .unwrap_or(true);
                self.set_model_disabled_action(&provider, &model, disabled)
            }
            UiAction::SetModelReasoning {
                provider,
                model,
                effort,
            } => self.set_model_reasoning_action(&provider, &model, &effort),
            UiAction::ConfigGet => self.config_get_action(),
            UiAction::ConfigSave { config } => self.config_save_action(&config),
            UiAction::ReloadConfig => ActionResult::err(
                "reload_config is not supported: restart arouter to apply global settings",
            ),
            UiAction::ComboList => self.combo_list_action(),
            UiAction::ComboSave {
                combo,
                id,
                name,
                model,
                steps,
            } => {
                let combo = if combo.name.trim().is_empty() && !name.trim().is_empty() {
                    crate::combos::ComboView {
                        id,
                        name,
                        model,
                        steps,
                        ..crate::combos::ComboView::default()
                    }
                } else {
                    combo
                };
                self.combo_save_action(combo)
            }
            UiAction::ComboDelete { id } => self.combo_delete_action(&id),
            UiAction::ComboTest {
                id,
                model,
                steps,
                prompt,
                max_tokens,
                stop_on_error,
            } => {
                self.combo_test_action(&id, &model, steps, &prompt, max_tokens, stop_on_error)
                    .await
            }
            UiAction::BypassCatalog => self.bypass_catalog_action(),
            UiAction::BypassState => self.bypass_state_action(),
            UiAction::BypassRun {
                fresh,
                model,
                all_params,
            } => self.bypass_run_action(fresh, &model, all_params),
            UiAction::BypassApply { id } => self.bypass_apply_action(&id),
            UiAction::BypassReset => self.bypass_reset_action(),
            UiAction::DeepAILogin { provider } => self.deepai_login_action(&provider).await,
            UiAction::ProxyConnect { server } => self.proxy_connect_action(&server).await,
            UiAction::ProxyDisconnect => self.proxy_disconnect_action().await,
            UiAction::AddProviderKeys { provider, keys } => self.add_provider_keys(&provider, keys),
            UiAction::TestKey {
                provider,
                key_id,
                model,
            } => self.test_key_action(&provider, &key_id, &model).await,
            UiAction::SetKeyEnabled { name, enabled } => {
                self.set_key_enabled_action(&name, enabled)
            }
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
                data: serde_json::Value::Null,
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

    async fn redraw_lane_action(&self, proxy: &str) -> ActionResult {
        let Some(pool) = &self.pool else {
            return ActionResult::err("pool unavailable: no pool API configured");
        };
        let proxy = proxy.trim();
        let target = (!proxy.is_empty()).then_some(proxy);
        match tokio::time::timeout(Duration::from_secs(30), pool.redraw(target)).await {
            Ok(Ok(())) => {
                self.refresh_pool_view().await;
                ActionResult::ok(if proxy.is_empty() {
                    "pool redraw requested"
                } else {
                    "lane redraw requested"
                })
                .with_data(json!({ "proxy": proxy }))
            }
            Ok(Err(e)) => ActionResult::err(format!("lane redraw failed: {e}")),
            Err(_) => ActionResult::err("lane redraw timed out after 30s"),
        }
    }

    fn set_key_enabled_action(&self, name: &str, enabled: bool) -> ActionResult {
        let Some(control) = &self.control else {
            return ActionResult::err("key lifecycle unavailable: control plane is disabled");
        };
        let name = name.trim();
        if name.is_empty() {
            return ActionResult::err("key name is required");
        }
        let records = match control.store.key_list() {
            Ok(records) => records,
            Err(e) => return ActionResult::err(format!("key list failed: {e}")),
        };
        let Some(mut record) = records.into_iter().find(|record| record.name == name) else {
            return ActionResult::err(format!("unknown virtual key {name:?}"));
        };
        record.disabled = !enabled;
        match control.store.key_put(record) {
            Ok(()) => ActionResult::ok(format!(
                "{name} {}",
                if enabled { "enabled" } else { "disabled" }
            ))
            .with_data(json!({ "name": name, "enabled": enabled })),
            Err(e) => ActionResult::err(format!("{name}: key update failed: {e}")),
        }
    }

    /// Probe one provider key: resolve its hash to the stored secret, build an
    /// isolated router containing only that provider and key, and send the
    /// same minimal chat completion the combo dry run uses. No live provider
    /// is mutated and no quota plane is bypassed.
    async fn test_key_action(
        &self,
        provider_name: &str,
        key_id: &str,
        model: &str,
    ) -> ActionResult {
        let provider_name = provider_name.trim();
        let Some(provider) = self.router.provider(provider_name) else {
            return ActionResult::err(format!("unknown provider {provider_name:?}"));
        };
        let key_id = key_id.trim();
        let Some(key) = provider
            .api_keys
            .iter()
            .find(|key| provider_key_id(key) == key_id)
            .cloned()
        else {
            return ActionResult::err(format!(
                "provider {provider_name:?} has no key with id {key_id:?}"
            ));
        };
        let model =
            if !model.trim().is_empty() {
                model.trim().to_string()
            } else {
                match provider.models.iter().find(|model| {
                    model.as_str() != "*" && !provider.disabled_models.contains(model)
                }) {
                    Some(model) => model.clone(),
                    None => {
                        return ActionResult::err(format!(
                            "provider {provider_name:?} has no explicit model to probe"
                        ))
                    }
                }
            };
        let mut pinned = provider.clone();
        pinned.api_keys = vec![key.clone()];
        pinned.models = vec![model.clone()];
        pinned.disabled_models.clear();
        let config = crate::router::Config {
            providers: vec![pinned],
            // An isolated router: no overlay, no live router replacement.
            data_root: String::new(),
            mock: true,
            ..crate::router::Config::default()
        };
        let router = crate::router::Router::new(config, Arc::new(crate::ledger::NoopLedger));
        let body = serde_json::to_vec(&json!({
            "model": model,
            "messages": [{"role": "user", "content": "ping"}],
            "max_tokens": 1,
            "stream": false,
        }))
        .unwrap_or_default();
        let started = Instant::now();
        let call = tokio::time::timeout(
            Duration::from_secs(60),
            router.call("ui-key-test", &model, Bytes::from(body), false),
        )
        .await;
        let (status, body, error, retry_after) = match call {
            Err(_) => (
                0u16,
                Bytes::new(),
                "key test timed out after 60s".into(),
                None,
            ),
            Ok(Err(e)) => (0, Bytes::new(), e.to_string(), None),
            Ok(Ok(response)) => {
                let status = response.status;
                let retry_after = response.retry_after.clone();
                let body =
                    match tokio::time::timeout(Duration::from_secs(30), response.body.collect())
                        .await
                    {
                        Err(_) => Bytes::new(),
                        Ok(Ok(bytes)) => bytes,
                        Ok(Err(_)) => Bytes::new(),
                    };
                let error = if (200..300).contains(&status) {
                    String::new()
                } else {
                    String::from_utf8_lossy(&body)
                        .trim()
                        .chars()
                        .take(200)
                        .collect()
                };
                (status, body, error, retry_after)
            }
        };
        record_key_result(provider_name, &key, status, retry_after.as_deref());
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
        let preview: String = parsed
            .get("choices")
            .and_then(serde_json::Value::as_array)
            .and_then(|choices| choices.first())
            .and_then(|choice| choice.get("message"))
            .and_then(|message| message.get("content"))
            .map(|content| match content {
                serde_json::Value::String(text) => text.clone(),
                other => other.to_string(),
            })
            .unwrap_or_default()
            .chars()
            .take(120)
            .collect();
        let ok = (200..300).contains(&status);
        let data = json!({
            "provider": provider_name,
            "key_id": key_id,
            "model": model,
            "status": status,
            "ok": ok,
            "ms": started.elapsed().as_millis() as u64,
            "content_preview": preview,
            "error": error,
        });
        if ok {
            ActionResult::ok(format!(
                "{provider_name}: key {key_id} answered HTTP {status}"
            ))
            .with_data(data)
        } else if status == 0 {
            ActionResult::err(format!("{provider_name}: key probe failed: {error}")).with_data(data)
        } else {
            ActionResult::err(format!("{provider_name}: key probe returned HTTP {status}"))
                .with_data(data)
        }
    }

    fn save_provider_yaml(
        &self,
        provider: &ProviderConfig,
        update: &crate::config_edit::ProviderYamlUpdate,
    ) -> Result<Option<std::path::PathBuf>, String> {
        let Some(path) = self.config_path() else {
            return Ok(None);
        };
        if !crate::config_edit::provider_exists(&path, &provider.name)? {
            let full = crate::config_edit::ProviderYamlUpdate {
                name: provider.name.clone(),
                base_url: Some(provider.base_url.clone()),
                provider_type: Some("openai-compatible".into()),
                models: Some(provider.models.clone()),
                api_keys: Some(provider.api_keys.clone()),
                transport_mode: Some(crate::provider_input::provider_transport_for_yaml(provider)),
                proxy_url: provider.proxy.clone(),
                auth_mode: (!provider.auth_mode.trim().is_empty())
                    .then(|| provider.auth_mode.clone()),
                user_agent: (!provider.user_agent.trim().is_empty())
                    .then(|| provider.user_agent.clone()),
                headers: (!provider.headers.is_empty()).then(|| provider.headers.clone()),
                timeout_s: (provider.timeout_s > 0).then_some(provider.timeout_s),
                responses_api: Some(provider.responses_api),
                responses_models: Some(provider.responses_models.clone()),
                disabled_models: Some(provider.disabled_models.clone()),
                model_reasoning: Some(provider.model_reasoning.clone()),
                ..crate::config_edit::ProviderYamlUpdate::default()
            };
            crate::config_edit::upsert_provider_yaml(&path, &full)?;
        }
        crate::config_edit::upsert_provider_yaml(&path, update)?;
        Ok(Some(path))
    }

    fn config_get_action(&self) -> ActionResult {
        let Some(path) = self.config_path() else {
            return ActionResult::err(
                "config unavailable: the gateway was not started from a config file",
            );
        };
        match crate::config_edit::redacted_yaml(&path) {
            Ok(config) => {
                let text = config.clone();
                ActionResult::ok("config loaded").with_data(json!({
                    "config": text,
                    "path": path.to_string_lossy(),
                }))
            }
            Err(e) => ActionResult::err(format!("config read failed: {e}")),
        }
    }

    fn config_save_action(&self, config: &str) -> ActionResult {
        if config.trim().is_empty() {
            return ActionResult::err("config is empty");
        }
        let Some(path) = self.config_path() else {
            return ActionResult::err(
                "config unavailable: the gateway was not started from a config file",
            );
        };
        match crate::config_edit::save_redacted_yaml(&path, config) {
            Ok(notice) => {
                let message = notice;
                ActionResult::ok(message).with_data(json!({
                    "path": path.to_string_lossy(),
                    "applied": false,
                }))
            }
            Err(e) => ActionResult::err(format!("config save failed: {e}")),
        }
    }

    fn upsert_provider_action(&self, input: ProviderInput) -> ActionResult {
        let name = match ProviderInput::validate_name(&input.name) {
            Ok(name) => name.to_string(),
            Err(e) => return ActionResult::err(e),
        };
        let existing = self.router.provider(&name);
        let is_new = existing.is_none();
        let merged = match input.merge(existing.as_ref()) {
            Ok(merged) => merged,
            Err(e) => return ActionResult::err(format!("provider not applied: {e}")),
        };
        let yaml = input.yaml_update(&merged, is_new);
        let persisted_path = match self.save_provider_yaml(&merged, &yaml) {
            Ok(path) => path,
            Err(e) => return ActionResult::err(format!("provider not saved: {e}")),
        };
        if let Err(e) = self.router.upsert_provider(merged.clone()) {
            return ActionResult::err(format!("provider not applied live: {e}"));
        }
        let mut warnings = Vec::new();
        if !is_new {
            if input.disabled_models.as_ref().is_some_and(Vec::is_empty) {
                warnings.push(
                    "live router keeps the previous disabled-model list when it is empty; restart applies the cleared list".to_string(),
                );
            }
            if input.key_swap.is_some() || input.error_policy.is_some() {
                warnings.push(
                    "key_swap/error_policy are persisted to YAML; the Rust runtime applies them on restart".to_string(),
                );
            }
        }
        ActionResult::ok(format!("provider {name} saved and applied")).with_data(json!({
            "name": name,
            "base_url": merged.base_url,
            "models": merged.models,
            "transport": merged.transport,
            "proxy": merged.proxy,
            "auth_mode": merged.auth_mode,
            "timeout_s": merged.timeout_s,
            "persisted": persisted_path.is_some(),
            "config_path": persisted_path.map(|path| path.to_string_lossy().into_owned()),
            "warnings": warnings,
        }))
    }

    async fn model_sync_action(&self, provider_name: &str, prune: bool) -> ActionResult {
        let name = provider_name.trim();
        if name.is_empty() {
            return ActionResult::err("provider is required");
        }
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
            .header(ACCEPT, "application/json")
            .header(
                "user-agent",
                if provider.user_agent.trim().is_empty() {
                    "ai-router-gui/model-sync"
                } else {
                    provider.user_agent.trim()
                },
            );
        for (header, value) in &provider.headers {
            builder = builder.header(header.as_str(), value.as_str());
        }
        let auth_mode = provider.auth_mode.trim().to_ascii_lowercase();
        let key = provider.api_keys.first();
        if auth_mode == "public" {
            builder = builder.header(AUTHORIZATION, "Bearer public");
        } else if auth_mode == "api-key" {
            if let Some(key) = key {
                builder = builder.header("api-key", key.as_str());
            }
        } else if auth_mode != "none" {
            if let Some(key) = key {
                builder = builder.header(AUTHORIZATION, format!("Bearer {key}"));
            }
        }
        let Ok(req) = builder.body(Full::new(Bytes::new())) else {
            return ActionResult::err(format!("could not build a /models probe for {name}"));
        };
        let response =
            match tokio::time::timeout(Duration::from_secs(15), self.client.request(req)).await {
                Ok(Ok(response)) => response,
                Ok(Err(e)) => return ActionResult::err(format!("{name}: transport error: {e}")),
                Err(_) => return ActionResult::err(format!("{name}: /models timed out after 15s")),
            };
        let status = response.status();
        let bytes = match tokio::time::timeout(
            Duration::from_secs(15),
            to_bytes(Body::new(response.into_body()), 2 * 1024 * 1024),
        )
        .await
        {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(e)) => return ActionResult::err(format!("{name}: body error: {e}")),
            Err(_) => return ActionResult::err(format!("{name}: /models body timed out")),
        };
        if !status.is_success() {
            return ActionResult::err(format!(
                "{name}: upstream /models returned HTTP {}",
                status.as_u16()
            ));
        }
        #[derive(Deserialize)]
        struct ModelList {
            #[serde(default)]
            data: Vec<ModelEntry>,
        }
        #[derive(Deserialize)]
        struct ModelEntry {
            #[serde(default)]
            id: String,
        }
        let parsed: ModelList = match serde_json::from_slice(&bytes) {
            Ok(parsed) => parsed,
            Err(e) => return ActionResult::err(format!("{name}: invalid /models response: {e}")),
        };
        let mut upstream: Vec<String> = Vec::new();
        for entry in parsed.data {
            let id = entry.id.trim();
            if !id.is_empty() && !upstream.iter().any(|seen| seen == id) {
                upstream.push(id.to_string());
            }
        }
        if upstream.is_empty() {
            return ActionResult::err(format!("{name}: /models returned no models"));
        }
        let current = provider.models.clone();
        let mut final_models: Vec<String> = Vec::new();
        let disabled = &provider.disabled_models;
        if prune {
            for model in &current {
                if (upstream.iter().any(|id| id == model)
                    || disabled.iter().any(|off| off == model))
                    && !final_models.iter().any(|seen| seen == model)
                {
                    final_models.push(model.clone());
                }
            }
        } else {
            for model in &current {
                if !final_models.iter().any(|seen| seen == model) {
                    final_models.push(model.clone());
                }
            }
        }
        for model in &upstream {
            if !final_models.iter().any(|seen| seen == model) {
                final_models.push(model.clone());
            }
        }
        let added = final_models
            .iter()
            .filter(|model| !current.iter().any(|old| old == *model))
            .count();
        let removed = current
            .iter()
            .filter(|model| !final_models.iter().any(|new| new == *model))
            .count();
        let mut next = provider.clone();
        next.models = final_models.clone();
        if let Err(e) = self.router.upsert_provider(next) {
            return ActionResult::err(format!("{name}: models not applied: {e}"));
        }
        let persist = self.save_provider_yaml(
            &provider,
            &crate::config_edit::ProviderYamlUpdate {
                name: name.to_string(),
                models: Some(final_models.clone()),
                ..crate::config_edit::ProviderYamlUpdate::default()
            },
        );
        let (persisted, persisted_error) = match persist {
            Ok(path) => (path.is_some(), None),
            Err(e) => (false, Some(e)),
        };
        let count = final_models.len();
        let mut result = ActionResult::ok(format!(
            "{name}: {count} models (added {added}, removed {removed})"
        ))
        .with_data(json!({
            "provider": name,
            "models": final_models,
            "upstream": upstream,
            "added": added,
            "removed": removed,
            "persisted": persisted,
        }));
        if let Some(error) = persisted_error {
            result.ok = false;
            result.message = format!("{name}: models applied live; config not saved: {error}");
            if let Some(data) = result.data.as_object_mut() {
                data.insert("persist_error".into(), json!(error));
            }
        }
        result
    }

    async fn model_test_action(
        &self,
        provider_name: &str,
        model: &str,
        prompt: &str,
        max_tokens: u32,
    ) -> ActionResult {
        let model = model.trim();
        if model.is_empty() {
            return ActionResult::err("model is required");
        }
        let provider_name = provider_name.trim();
        if !provider_name.is_empty() {
            let Some(provider) = self.router.provider(provider_name) else {
                return ActionResult::err(format!("unknown provider {provider_name:?}"));
            };
            if !provider.allows(model) {
                return ActionResult::err(format!(
                    "model {model:?} is not served by provider {provider_name:?}"
                ));
            }
        }
        let prompt = if prompt.trim().is_empty() {
            "ping"
        } else {
            prompt.trim()
        };
        let max_tokens = max_tokens.clamp(1, 512);
        let body = serde_json::to_vec(&json!({
            "model": model,
            "messages": [{"role": "user", "content": prompt}],
            "max_tokens": max_tokens,
            "stream": false,
        }))
        .unwrap_or_default();
        let started = Instant::now();
        let call = tokio::time::timeout(
            Duration::from_secs(90),
            self.router
                .call("ui-model-test", model, Bytes::from(body), false),
        )
        .await;
        let response = match call {
            Err(_) => return ActionResult::err("model test timed out after 90s"),
            Ok(Err(e)) => return ActionResult::err(format!("model test failed: {e}")),
            Ok(Ok(response)) => response,
        };
        let status = response.status;
        let actual_provider = response.provider.clone();
        let actual_model = response.model.clone();
        let body =
            match tokio::time::timeout(Duration::from_secs(30), response.body.collect()).await {
                Err(_) => return ActionResult::err("model test body timed out"),
                Ok(Err(e)) => return ActionResult::err(format!("model test body: {e}")),
                Ok(Ok(bytes)) => bytes,
            };
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
        let preview = parsed
            .get("choices")
            .and_then(serde_json::Value::as_array)
            .and_then(|choices| choices.first())
            .and_then(|choice| choice.get("message"))
            .and_then(|message| message.get("content"))
            .map(|content| match content {
                serde_json::Value::String(text) => text.clone(),
                other => other.to_string(),
            })
            .unwrap_or_default();
        let preview: String = preview.chars().take(200).collect();
        let usage = parsed
            .get("usage")
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        let ms = started.elapsed().as_millis() as u64;
        let ok = (200..300).contains(&status);
        let error = if ok {
            String::new()
        } else {
            String::from_utf8_lossy(&body)
                .trim()
                .chars()
                .take(200)
                .collect()
        };
        let data = json!({
            "provider": actual_provider,
            "requested_provider": provider_name,
            "model": actual_model,
            "requested_model": model,
            "status": status,
            "ok": ok,
            "ms": ms,
            "content_preview": preview,
            "usage": usage,
            "error": error,
        });
        if ok {
            ActionResult::ok(format!(
                "{actual_provider}/{actual_model}: HTTP {status} in {ms} ms"
            ))
            .with_data(data)
        } else {
            ActionResult::err(format!("model test returned HTTP {status}")).with_data(data)
        }
    }

    fn set_model_disabled_action(
        &self,
        provider: &str,
        model: &str,
        disabled: bool,
    ) -> ActionResult {
        let provider = provider.trim();
        let model = model.trim();
        if provider.is_empty() || model.is_empty() {
            return ActionResult::err("provider and model are required");
        }
        let Some(current) = self.router.provider(provider) else {
            return ActionResult::err(format!("unknown provider {provider:?}"));
        };
        let mut models = current.disabled_models.clone();
        if disabled {
            if !models.iter().any(|item| item == model) {
                models.push(model.to_string());
            }
        } else {
            models.retain(|item| item != model);
        }
        let persist = self.save_provider_yaml(
            &current,
            &crate::config_edit::ProviderYamlUpdate {
                name: provider.to_string(),
                disabled_models: Some(models.clone()),
                ..crate::config_edit::ProviderYamlUpdate::default()
            },
        );
        let (persisted, persist_error) = match persist {
            Ok(path) => (path.is_some(), None),
            Err(e) => (false, Some(e)),
        };
        let mut next = current.clone();
        next.disabled_models = models.clone();
        let live_result = self.router.upsert_provider(next);
        let live_applied = live_result.is_ok()
            && self
                .router
                .provider(provider)
                .is_some_and(|live| live.disabled_models == models);
        let data = json!({
            "provider": provider,
            "model": model,
            "disabled": disabled,
            "disabled_models": models,
            "persisted": persisted,
            "live_applied": live_applied,
        });
        if let Err(e) = live_result {
            return ActionResult::err(format!("model list not applied live: {e}")).with_data(data);
        }
        if !live_applied && models.is_empty() {
            let message = if persisted {
                "the model list is saved to config, but the live router keeps the last disabled model until restart"
            } else {
                "cannot clear the last disabled model on the live router without a config path/restart"
            };
            return ActionResult::err(message).with_data(data);
        }
        if let Some(error) = persist_error {
            return ActionResult::err(format!(
                "live model list changed; config not saved: {error}"
            ))
            .with_data(data);
        }
        ActionResult::ok(if disabled {
            format!("{provider}/{model} disabled")
        } else {
            format!("{provider}/{model} enabled")
        })
        .with_data(data)
    }

    fn set_model_reasoning_action(
        &self,
        provider: &str,
        model: &str,
        effort: &str,
    ) -> ActionResult {
        let provider = provider.trim();
        let model = model.trim();
        if provider.is_empty() || model.is_empty() {
            return ActionResult::err("provider and model are required");
        }
        let Some(current) = self.router.provider(provider) else {
            return ActionResult::err(format!("unknown provider {provider:?}"));
        };
        let mut reasoning = current.model_reasoning.clone();
        if effort.trim().is_empty() {
            reasoning.remove(model);
        } else {
            reasoning.insert(model.to_string(), effort.trim().to_string());
        }
        let persist = self.save_provider_yaml(
            &current,
            &crate::config_edit::ProviderYamlUpdate {
                name: provider.to_string(),
                model_reasoning: Some(reasoning.clone()),
                ..crate::config_edit::ProviderYamlUpdate::default()
            },
        );
        let (persisted, persist_error) = match persist {
            Ok(path) => (path.is_some(), None),
            Err(e) => (false, Some(e)),
        };
        let mut next = current.clone();
        next.model_reasoning = reasoning.clone();
        let live_result = self.router.upsert_provider(next);
        let live_applied = live_result.is_ok()
            && self
                .router
                .provider(provider)
                .is_some_and(|live| live.model_reasoning == reasoning);
        let data = json!({
            "provider": provider,
            "model": model,
            "effort": effort.trim(),
            "model_reasoning": reasoning,
            "persisted": persisted,
            "live_applied": live_applied,
        });
        if let Err(e) = live_result {
            return ActionResult::err(format!("reasoning not applied live: {e}")).with_data(data);
        }
        if !live_applied && reasoning.is_empty() {
            let message = if persisted {
                "reasoning is saved to config, but the live router keeps the previous map until restart"
            } else {
                "cannot clear the live reasoning map without a config path/restart"
            };
            return ActionResult::err(message).with_data(data);
        }
        if let Some(error) = persist_error {
            return ActionResult::err(format!("live reasoning changed; config not saved: {error}"))
                .with_data(data);
        }
        ActionResult::ok(format!(
            "{provider}/{model}: reasoning {}",
            if effort.trim().is_empty() {
                "cleared"
            } else {
                effort.trim()
            }
        ))
        .with_data(data)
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
        account: row.account,
        connection_id: row.connection_id,
        lane_id: row.lane_id,
        group64: row.group64,
        public_ip: row.public_ip,
        duration_ms: row.duration_ms.max(0) as u64,
        waited_ms: row.waited_ms,
        attempts: row.attempts,
        retry_ms: row.retry_ms,
        ttfb_ms: row.ttfb_ms,
        prompt: row.prompt_tokens.max(0) as u64,
        completion: row.completion_tokens.max(0) as u64,
        cache_read: row.cache_read.max(0) as u64,
        cache_write: row.cache_write.max(0) as u64,
        reasoning: row.reasoning.max(0) as u64,
        compressed: row.compressed.max(0) as u64,
        cost_cents: row.cost_cents,
        status: row.status,
        http_status: u16::try_from(row.http_status).unwrap_or(0),
        error: row.error,
        proxy: row.proxy,
        method: row.method,
        path: row.path,
        combo_name: row.combo_name,
        combo_step_id: row.combo_step_id,
        combo_path: row.combo_path,
    }
}

fn csv_escape(field: &str) -> String {
    if field.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", field.replace('"', "\"\""))
    } else {
        field.to_string()
    }
}

fn csv_write_row<'a>(out: &mut String, fields: impl Iterator<Item = &'a str>) {
    let mut first = true;
    for field in fields {
        if !first {
            out.push(',');
        }
        out.push_str(&csv_escape(field));
        first = false;
    }
    out.push('\n');
}

fn csv_document(header: &[&str], rows: impl Iterator<Item = Vec<String>>) -> String {
    let mut out = String::new();
    csv_write_row(&mut out, header.iter().copied());
    for row in rows {
        csv_write_row(&mut out, row.iter().map(String::as_str));
    }
    out
}

fn request_csv(rows: &[RequestRow]) -> String {
    const HEADER: &[&str] = &[
        "id",
        "ts",
        "rid",
        "model",
        "requested_model",
        "provider",
        "account",
        "lane_id",
        "group64",
        "public_ip",
        "status",
        "http_status",
        "duration_ms",
        "waited_ms",
        "attempts",
        "retry_ms",
        "prompt_tokens",
        "completion_tokens",
        "cache_read",
        "cache_write",
        "reasoning",
        "cost_cents",
        "error",
        "proxy",
        "method",
        "path",
        "combo_name",
        "combo_step_id",
    ];
    csv_document(
        HEADER,
        rows.iter().map(|row| {
            vec![
                row.id.to_string(),
                row.ts.clone(),
                row.rid.clone(),
                row.model.clone(),
                row.requested_model.clone(),
                row.provider.clone(),
                row.account.clone(),
                row.lane_id.clone(),
                row.group64.clone(),
                row.public_ip.clone(),
                row.status.clone(),
                row.http_status.to_string(),
                row.duration_ms.to_string(),
                row.waited_ms.to_string(),
                row.attempts.to_string(),
                row.retry_ms.to_string(),
                row.prompt.to_string(),
                row.completion.to_string(),
                row.cache_read.to_string(),
                row.cache_write.to_string(),
                row.reasoning.to_string(),
                row.cost_cents.to_string(),
                row.error.clone(),
                row.proxy.clone(),
                row.method.clone(),
                row.path.clone(),
                row.combo_name.clone(),
                row.combo_step_id.clone(),
            ]
        }),
    )
}

fn egress_csv(rows: &[EgressEventView]) -> String {
    const HEADER: &[&str] = &[
        "id",
        "ts",
        "kind",
        "proxy",
        "ip",
        "provider",
        "status",
        "ok",
        "latency_ms",
        "message",
    ];
    csv_document(
        HEADER,
        rows.iter().map(|row| {
            vec![
                row.id.to_string(),
                row.ts.clone(),
                row.kind.clone(),
                row.proxy.clone(),
                row.ip.clone(),
                row.provider.clone(),
                row.status.to_string(),
                row.ok.to_string(),
                row.latency_ms.map(|v| v.to_string()).unwrap_or_default(),
                row.message.clone(),
            ]
        }),
    )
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

pub(crate) fn lane_view_to_common(lane: &LaneView) -> rr_common::Lane {
    rr_common::Lane {
        id: lane.id.clone(),
        proxy: lane.proxy.clone(),
        public_ip: (!lane.public_ip.is_empty()).then(|| lane.public_ip.clone()),
        group64: (!lane.group64.is_empty()).then(|| lane.group64.clone()),
        state: lane.state,
        score: lane.score,
        last_ok_ms: lane.last_ok_ms,
        last_error: (!lane.last_error.is_empty()).then(|| lane.last_error.clone()),
        gate_status: lane.gate_status,
    }
}

pub fn new_http_client() -> HyperClient<HttpConnector, Full<Bytes>> {
    HyperClient::builder(TokioExecutor::new()).build_http()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StoreLedger;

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

    #[tokio::test]
    async fn flushed_totals_feed_gateway_stats_and_snapshot() {
        let (gw, store, dir) = operator_gateway("ui-totals");
        seed_turn(&store, "t1", "m1", 200, "lane-a", 0);
        seed_turn(&store, "t2", "m1", 500, "lane-b", 0);

        let stats = gw.gateway_stats();
        assert_eq!(stats.requests_total, 2);
        assert_eq!(stats.errors_5m, 0, "5m errors are in-process");
        assert_eq!(stats.tokens_in, 10, "successful turn only");
        assert_eq!(stats.tokens_out, 5);

        let snap = gw.snapshot();
        assert_eq!(snap.gateway.requests_total, 2);
        assert_eq!(snap.gateway.tokens_in, 10);
        assert_eq!(snap.gateway.tokens_out, 5);
        assert_eq!(snap.requests.len(), 2);
        let _ = std::fs::remove_dir_all(&dir);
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

    use crate::ledger::{Ledger, RequestRecord, ResponseRecord, UpstreamRecord};
    use serde_json::{json, Value};

    static KEY_HEALTH_TEST_LOCK: Mutex<()> = Mutex::new(());

    fn unique_root(label: &str) -> std::path::PathBuf {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir()
            .join("rust-router-tests")
            .join(format!("{label}-{}-{stamp}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn seed_turn(
        store: &StoreLedger,
        id: &str,
        model: &str,
        status: u16,
        lane: &str,
        waited_ms: i64,
    ) {
        store.request(RequestRecord {
            id: id.into(),
            rid: None,
            method: "POST".into(),
            path: "/v1/chat/completions".into(),
            model: model.into(),
            stream: false,
            body: Bytes::new(),
        });
        store.upstream(
            id,
            UpstreamRecord {
                provider: "prov".into(),
                url: "http://127.0.0.1:19100/v1/chat/completions".into(),
                model: model.into(),
                attempt: 0,
                headers: Vec::new(),
                body: Bytes::new(),
                proxy: Some("http://127.0.0.1:8118".into()),
                lane_id: Some(lane.into()),
                public_ip: Some("198.51.100.4".into()),
                group64: Some("2001:db8:1:2::/64".into()),
                wait_ms: waited_ms,
                retry_ms: 0,
                account: Some("acct-7".into()),
                combo_name: None,
                combo_path: None,
            },
        );
        store.response(
            id,
            ResponseRecord {
                status,
                headers: Vec::new(),
                streamed: false,
                body: Bytes::new(),
            },
        );
        if (200..300).contains(&status) {
            store.usage(
                id,
                &crate::stream::Usage {
                    prompt_tokens: 10,
                    completion_tokens: 5,
                    cache_read: 2,
                    cache_write: 1,
                    reasoning: 3,
                    compressed: 0,
                    total_tokens: 15,
                },
            );
        }
        // The ledger writes through its async queue; tests need a read-after-
        // write barrier before they assert on totals or rows.
        store.flush();
    }

    fn operator_gateway(label: &str) -> (Arc<Gateway>, Arc<StoreLedger>, std::path::PathBuf) {
        let dir = unique_root(label);
        let store = Arc::new(StoreLedger::open(dir.join("arouter.db")).unwrap());
        let cfg = crate::router::Config {
            ui_token: Some("ui-test".into()),
            data_root: dir.display().to_string(),
            providers: vec![crate::router::ProviderConfig {
                name: "prov".into(),
                base_url: "https://example.com/v1".into(),
                models: vec!["m".into()],
                ..Default::default()
            }],
            ..Default::default()
        };
        let gw = Gateway::new_with_store(cfg, store.clone(), Some(store.clone()));
        (gw, store, dir)
    }

    #[test]
    fn action_payload_is_additive_and_old_wire_still_parses() {
        let old: ActionResult = serde_json::from_str(r#"{"ok":true,"message":"legacy"}"#).unwrap();
        assert_eq!(old.data, Value::Null);
        let wire = serde_json::to_value(&old).unwrap();
        assert_eq!(wire["data"], Value::Null);
        assert_eq!(wire["message"], "legacy");

        let legacy_action: UiAction = serde_json::from_str(r#"{"action":"clear_logs"}"#).unwrap();
        assert_eq!(legacy_action.name(), "clear_logs");
        assert_eq!(
            legacy_action,
            UiAction::ClearLogs {
                kind: String::new()
            }
        );
        let query: UiAction =
            serde_json::from_str(r#"{"action":"query_requests","limit":10}"#).unwrap();
        assert_eq!(
            query,
            UiAction::QueryRequests {
                limit: 10,
                offset: 0,
                model: String::new(),
                status: String::new(),
                since: String::new(),
                q: String::new(),
            }
        );
        let detail: UiAction =
            serde_json::from_str(r#"{"action":"request_detail","id":7}"#).unwrap();
        assert_eq!(detail, UiAction::RequestDetail { id: 7 });
    }

    #[tokio::test]
    async fn journal_actions_query_detail_export_and_clear() {
        let (gw, store, dir) = operator_gateway("ui-journal");
        seed_turn(&store, "r1", "m1", 200, "lane-a", 12);
        seed_turn(&store, "r2", "m1", 500, "lane-b", 0);
        seed_turn(&store, "r3", "m2", 200, "lane-c", 30);

        let page = gw
            .run_action(UiAction::QueryRequests {
                limit: 2,
                offset: 1,
                model: String::new(),
                status: String::new(),
                since: String::new(),
                q: String::new(),
            })
            .await;
        assert!(page.ok, "{page:?}");
        assert_eq!(page.data["count"], 2);
        assert_eq!(page.data["limit"], 2);
        assert_eq!(page.data["offset"], 1);
        let rows = page.data["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["lane_id"], "lane-b");
        assert_eq!(rows[0]["account"], "acct-7");
        assert_eq!(rows[0]["public_ip"], "198.51.100.4");
        assert_eq!(rows[0]["group64"], "2001:db8:1:2::/64");
        assert_eq!(rows[0]["attempts"], 1);
        assert_eq!(rows[0]["waited_ms"], 0);
        let id = rows[0]["id"].as_i64().unwrap();

        let filtered = gw
            .run_action(UiAction::QueryRequests {
                limit: 50,
                offset: 0,
                model: "m1".into(),
                status: "error".into(),
                since: String::new(),
                q: String::new(),
            })
            .await;
        assert!(filtered.ok, "{filtered:?}");
        assert_eq!(filtered.data["count"], 1);
        assert_eq!(filtered.data["rows"][0]["http_status"], 500);

        let detail = gw.run_action(UiAction::RequestDetail { id }).await;
        assert!(detail.ok, "{detail:?}");
        assert_eq!(detail.data["row"]["id"], id);
        assert_eq!(detail.data["row"]["lane_id"], "lane-b");
        let missing = gw.run_action(UiAction::RequestDetail { id: 999_999 }).await;
        assert!(!missing.ok);

        let csv = gw
            .run_action(UiAction::ExportLogs {
                kind: "request".into(),
                format: "csv".into(),
                limit: 10,
                model: String::new(),
                status: String::new(),
                since: String::new(),
                q: String::new(),
            })
            .await;
        assert!(csv.ok, "{csv:?}");
        assert_eq!(csv.data["format"], "csv");
        assert_eq!(csv.data["count"], 3);
        let body = csv.data["content"].as_str().unwrap();
        assert!(body.starts_with("id,ts,rid"), "{body}");
        assert!(body.contains("lane-a") && body.contains("lane-c"));

        let json_export = gw
            .run_action(UiAction::ExportLogs {
                kind: "request".into(),
                format: "json".into(),
                limit: 2,
                model: String::new(),
                status: String::new(),
                since: String::new(),
                q: String::new(),
            })
            .await;
        assert!(json_export.ok);
        let exported: Vec<Value> =
            serde_json::from_str(json_export.data["content"].as_str().unwrap()).unwrap();
        assert_eq!(exported.len(), 2);

        let bad_format = gw
            .run_action(UiAction::ExportLogs {
                kind: "request".into(),
                format: "xml".into(),
                limit: 10,
                model: String::new(),
                status: String::new(),
                since: String::new(),
                q: String::new(),
            })
            .await;
        assert!(!bad_format.ok, "format is validated");

        let cleared = gw
            .run_action(UiAction::ClearLogs {
                kind: "request".into(),
            })
            .await;
        assert!(cleared.ok, "{cleared:?}");
        assert_eq!(cleared.data["cleared"], 3);
        assert!(store.request_logs(10).unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn analytics_and_snapshot_report_usage_egress_and_telemetry() {
        let (gw, store, dir) = operator_gateway("ui-analytics");
        seed_turn(&store, "r1", "m1", 200, "lane-a", 8);
        seed_turn(&store, "r2", "m1", 500, "lane-b", 0);
        store.event(rr_store::NewEvent {
            source: "proxy".into(),
            kind: "proxy_test".into(),
            lane_id: "198.51.100.4".into(),
            data: json!({
                "proxy": "http://127.0.0.1:8118",
                "ip": "198.51.100.4",
                "provider": "prov",
                "status": 200,
                "ok": true,
                "message": "connect ok",
                "latency_ms": 21
            }),
            ..Default::default()
        });
        store.flush();

        let analytics = gw.run_action(UiAction::UsageAnalytics { days: 90 }).await;
        assert!(analytics.ok, "{analytics:?}");
        assert_eq!(analytics.data["days"], 90);
        assert_eq!(analytics.data["totals"]["requests"], 2);
        assert_eq!(analytics.data["totals"]["errors"], 1);
        assert_eq!(analytics.data["totals"]["prompt"], 10);
        assert_eq!(analytics.data["totals"]["completion"], 5);
        assert_eq!(analytics.data["totals"]["cache_read"], 2);
        assert_eq!(analytics.data["by_model"][0]["model"], "m1");
        assert_eq!(analytics.data["by_model"][0]["requests"], 2);
        assert_eq!(analytics.data["by_model"][0]["prompt"], 10);
        assert_eq!(analytics.data["by_provider"][0]["provider"], "prov");
        assert!(analytics.data["by_model"][0]["last_used"].is_string());
        assert_eq!(analytics.data["series"].as_array().unwrap().len(), 1);
        assert_eq!(analytics.data["per_day_model"].as_array().unwrap().len(), 1);

        let custom = gw.run_action(UiAction::UsageAnalytics { days: 30 }).await;
        assert!(custom.ok, "any 1..730 window is supported: {custom:?}");
        assert_eq!(custom.data["days"], 30);
        let clamped = gw.run_action(UiAction::UsageAnalytics { days: 5000 }).await;
        assert!(clamped.ok, "{clamped:?}");
        assert_eq!(clamped.data["days"], 730);

        let daily = gw.run_action(UiAction::DailyUsage { days: 90 }).await;
        assert!(daily.ok, "{daily:?}");
        assert_eq!(daily.data["available"], true);
        assert_eq!(daily.data["requests"], 2);
        assert_eq!(daily.data["series"].as_array().unwrap().len(), 1);

        let egress = gw
            .run_action(UiAction::QueryEgress {
                limit: 10,
                since: String::new(),
            })
            .await;
        assert!(egress.ok, "{egress:?}");
        assert_eq!(egress.data["count"], 1);
        assert_eq!(egress.data["rows"][0]["kind"], "proxy_test");
        assert_eq!(egress.data["rows"][0]["ok"], true);
        assert_eq!(egress.data["rows"][0]["latency_ms"], 21);

        let snapshot = gw.snapshot();
        assert!(snapshot.usage.available);
        assert_eq!(snapshot.usage.totals_90d.requests, 2);
        assert_eq!(snapshot.usage.today.requests, 2);
        assert_eq!(snapshot.usage_days.len(), 1);
        assert_eq!(snapshot.usage_days[0].requests, 2);
        assert_eq!(snapshot.usage_days[0].prompt, 10);
        assert_eq!(snapshot.usage_models.len(), 1);
        assert_eq!(snapshot.usage_models[0].model, "m1");
        assert_eq!(snapshot.usage_models[0].total, 15);
        assert_eq!(snapshot.egress.len(), 1);
        assert_eq!(snapshot.egress[0].proxy, "http://127.0.0.1:8118");
        let request = &snapshot.requests[0];
        assert_eq!(request.account, "acct-7");
        assert_eq!(request.lane_id, "lane-b");
        assert_eq!(request.waited_ms, 0);
        assert!(!snapshot.health.is_empty() || snapshot.health_checked_at_ms == 0);

        let proxies_csv = gw
            .run_action(UiAction::ExportLogs {
                kind: "proxies".into(),
                format: "csv".into(),
                limit: 10,
                model: String::new(),
                status: String::new(),
                since: String::new(),
                q: String::new(),
            })
            .await;
        assert!(proxies_csv.ok, "{proxies_csv:?}");
        assert!(proxies_csv.data["content"]
            .as_str()
            .unwrap()
            .starts_with("id,ts,kind,proxy"));

        let cleared = gw
            .run_action(UiAction::ClearLogs {
                kind: "proxies".into(),
            })
            .await;
        assert!(cleared.ok);
        assert_eq!(cleared.data["cleared"], 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn key_health_backoff_respects_retry_after_and_recovers() {
        let _guard = KEY_HEALTH_TEST_LOCK.lock().unwrap();
        reset_key_health();
        let provider = "p-key-health";
        let key = "sk-key-health-1";
        let key_id = provider_key_id(key);
        let t0 = 1_000_000_000_000i64;

        record_key_result_at(provider, key, 429, Some("5"), t0);
        let cooling = key_health_state_at(provider, &key_id, t0 + 1_000).unwrap();
        assert!(cooling.available);
        assert!(!cooling.healthy);
        assert_eq!(cooling.backoff_secs, 4);
        assert_eq!(cooling.failures, 1);
        assert_eq!(cooling.backoff_level, 1);
        assert_eq!(cooling.requests, 1);
        assert_eq!(cooling.errors, 1);
        assert_eq!(cooling.last_status, 429);

        // Expiry recovers without a success answer (the key is usable again).
        let recovered = key_health_state_at(provider, &key_id, t0 + 5_001).unwrap();
        assert!(recovered.healthy);
        assert_eq!(recovered.backoff_secs, 0);
        assert_eq!(recovered.failures, 0);

        // A second 429 without Retry-After doubles the base cooldown.
        record_key_result_at(provider, key, 429, None, t0 + 10_000);
        let doubled = key_health_state_at(provider, &key_id, t0 + 10_001).unwrap();
        assert_eq!(doubled.backoff_secs, 120);
        assert_eq!(doubled.backoff_level, 2);
        assert_eq!(doubled.requests, 2);

        // Any 2xx clears failures/backoff.
        record_key_result_at(provider, key, 200, None, t0 + 200_000);
        let healthy = key_health_state_at(provider, &key_id, t0 + 200_001).unwrap();
        assert!(healthy.healthy);
        assert_eq!(healthy.backoff_secs, 0);
        assert_eq!(healthy.failures, 0);
        assert_eq!(healthy.backoff_level, 0);
        assert_eq!(healthy.requests, 3);
        assert_eq!(healthy.errors, 2);

        // Three consecutive 5xx answers cooldown instead of penalising a 400.
        record_key_result_at(provider, key, 500, None, t0 + 300_000);
        record_key_result_at(provider, key, 500, None, t0 + 300_001);
        record_key_result_at(provider, key, 500, None, t0 + 300_002);
        let disabled = key_health_state_at(provider, &key_id, t0 + 300_003).unwrap();
        assert!(!disabled.healthy);
        assert_eq!(disabled.backoff_secs, 60);
        assert_eq!(disabled.failures, 3);
        reset_key_health();
        assert!(key_health_state(provider, &key_id).is_none());
    }

    #[test]
    fn snapshot_exposes_tracked_key_health() {
        let _guard = KEY_HEALTH_TEST_LOCK.lock().unwrap();
        reset_key_health();
        let cfg = crate::router::Config {
            providers: vec![crate::router::ProviderConfig {
                name: "key-health-prov".into(),
                base_url: "https://example.com/v1".into(),
                api_keys: vec!["sk-snapshot-health".into()],
                ..Default::default()
            }],
            ..Default::default()
        };
        let gateway = Gateway::new(cfg, Arc::new(crate::ledger::NoopLedger));
        record_key_result("key-health-prov", "sk-snapshot-health", 429, Some("30"));
        let snapshot = gateway.snapshot();
        let key = &snapshot.providers[0].keys[0];
        assert!(key.enabled);
        assert!(key.health_available);
        assert!(!key.healthy);
        assert!(key.backoff_secs > 0 && key.backoff_secs <= 30);
        assert_eq!(key.failures, 1);
        assert_eq!(key.quota, None);
        reset_key_health();
    }

    #[tokio::test]
    async fn healthcheck_probes_a_local_mock_and_caches_the_row() {
        use axum::routing::get;
        use axum::Router;

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let app = Router::new().route(
                "/v1/models",
                get(|| async { "{\"object\":\"list\",\"data\":[]}" }),
            );
            let _ = axum::serve(listener, app).await;
        });
        let name = format!("mock-health-{}", addr.port());
        let cfg = crate::router::Config {
            providers: vec![crate::router::ProviderConfig {
                name: name.clone(),
                base_url: format!("http://{addr}/v1"),
                models: vec!["m".into()],
                ..Default::default()
            }],
            ..Default::default()
        };
        let gateway = Gateway::new(cfg, Arc::new(crate::ledger::NoopLedger));

        let live = gateway
            .run_action(UiAction::Healthcheck {
                provider: name.clone(),
            })
            .await;
        assert!(live.ok, "{live:?}");
        assert_eq!(live.data["cached"], false);
        let row = &live.data["rows"][0];
        assert_eq!(row["name"], name);
        assert_eq!(row["type"], "provider");
        assert_eq!(row["route"], "direct");
        assert_eq!(row["transport_ready"], true);
        assert_eq!(row["http"], 200);
        assert_eq!(row["ok"], true);
        assert!(row["latency_ms"].as_i64().unwrap() >= 0);

        let cached = gateway
            .run_action(UiAction::Healthcheck {
                provider: name.clone(),
            })
            .await;
        assert!(cached.ok, "{cached:?}");
        assert_eq!(cached.data["cached"], true);
        assert_eq!(cached.data["rows"][0]["http"], 200);

        let unknown = gateway
            .run_action(UiAction::Healthcheck {
                provider: "no-such-provider".into(),
            })
            .await;
        assert!(!unknown.ok);
        assert!(unknown.message.contains("unknown provider"));

        let snapshot = gateway.snapshot();
        assert_eq!(snapshot.health.len(), 1);
        assert!(snapshot.health_checked_at_ms > 0);
    }

    fn temp_dir(label: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "rr-ui-{label}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn write_config(dir: &std::path::Path, text: &str) -> std::path::PathBuf {
        let path = dir.join("config.yaml");
        std::fs::write(&path, text).unwrap();
        path
    }

    #[test]
    fn operator_actions_parse_new_and_legacy_wire_names() {
        let sync: UiAction = serde_json::from_str(
            r#"{"action":"sync_provider_models","provider":"p","prune":true}"#,
        )
        .unwrap();
        assert_eq!(sync.name(), "sync_provider_models");
        let disabled: UiAction = serde_json::from_str(
            r#"{"action":"set_model_enabled","provider":"p","model":"m","enabled":false}"#,
        )
        .unwrap();
        assert_eq!(disabled.name(), "set_model_enabled");
        let save: UiAction =
            serde_json::from_str(r#"{"action":"save_config","config":"providers: {}"}"#).unwrap();
        assert_eq!(save.name(), "save_config");
        let upsert: UiAction = serde_json::from_str(
            r#"{"action":"upsert_provider","name":"p","base_url":"https://x/v1",
                "auth_mode":"public","headers":{"x-api-key":"v"},"timeout_s":30}"#,
        )
        .unwrap();
        match upsert {
            UiAction::UpsertProvider(input) => {
                assert_eq!(input.name, "p");
                assert_eq!(input.auth_mode.as_deref(), Some("public"));
                assert_eq!(input.timeout_s, Some(30));
                assert_eq!(input.headers.unwrap()["x-api-key"], "v");
            }
            other => panic!("wrong variant: {other:?}"),
        }
        let combo: UiAction = serde_json::from_str(
            r#"{"action":"combo_save","combo":{"id":"","name":"c","model":"m",
                "steps":[{"id":"s","kind":"step","provider":"p","model":"m"}]}}"#,
        )
        .unwrap();
        assert_eq!(combo.name(), "combo_save");
    }

    #[tokio::test]
    async fn upsert_provider_partially_merges_and_persists_yaml() {
        use crate::provider_input::ProviderInput;
        use crate::router::{Config, ProviderConfig};

        let dir = temp_dir("upsert");
        let path = write_config(
            &dir,
            r#"
providers:
  p:
    type: openai-compatible
    base_url: https://old/v1
    api_keys: [sk-live]
    models: [old]
    transport:
      mode: gate
    auth_mode: public
    timeout_s: 120
    model_reasoning:
      old: max
"#,
        );
        let cfg = Config {
            providers: vec![ProviderConfig {
                name: "p".into(),
                base_url: "https://old/v1".into(),
                api_keys: vec!["sk-live".into()],
                models: vec!["old".into()],
                transport: "gate".into(),
                auth_mode: "public".into(),
                timeout_s: 120,
                model_reasoning: [("old".to_string(), "max".to_string())]
                    .into_iter()
                    .collect(),
                ..ProviderConfig::default()
            }],
            ..Config::default()
        };
        let gateway = Gateway::new(cfg, Arc::new(crate::ledger::NoopLedger));
        gateway.set_config_path(&path);

        let result = gateway
            .run_action(UiAction::UpsertProvider(ProviderInput {
                name: "p".into(),
                models: Some(vec!["new".into()]),
                ..ProviderInput::default()
            }))
            .await;
        assert!(result.ok, "{result:?}");
        let live = gateway.router.provider("p").unwrap();
        assert_eq!(live.models, vec!["new".to_string()]);
        assert_eq!(live.api_keys, vec!["sk-live".to_string()]);
        assert_eq!(live.auth_mode, "public");
        assert_eq!(live.transport, "gate");
        assert_eq!(live.timeout_s, 120);
        assert_eq!(live.model_reasoning["old"], "max");
        let yaml = std::fs::read_to_string(&path).unwrap();
        assert!(yaml.contains("sk-live"), "secrets survive a partial edit");
        assert!(yaml.contains("new"));
        assert!(yaml.contains("auth_mode: public"));
        assert!(yaml.contains("max"));

        let read = gateway.run_action(UiAction::ConfigGet).await;
        assert!(read.ok, "{read:?}");
        assert!(!read.data["config"].as_str().unwrap().contains("sk-live"));
        let save = gateway
            .run_action(UiAction::ConfigSave {
                config: read.data["config"].as_str().unwrap().to_string(),
            })
            .await;
        assert!(save.ok, "{save:?}");
        assert!(std::fs::read_to_string(&path).unwrap().contains("sk-live"));
    }

    #[tokio::test]
    async fn model_sync_unions_upstream_and_model_test_uses_the_router() {
        use crate::router::{Config, ProviderConfig};
        use axum::routing::{get, post};
        use axum::Router;

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let app = Router::new()
                .route(
                    "/v1/models",
                    get(|| async {
                        "{\"data\":[{\"id\":\"m1\"},{\"id\":\"m2\"},{\"id\":\"m1\"}]}"
                    }),
                )
                .route(
                    "/v1/chat/completions",
                    post(|| async {
                        axum::Json(serde_json::json!({
                            "choices": [{"message": {"role": "assistant", "content": "pong"}}],
                            "usage": {"prompt_tokens": 1, "completion_tokens": 1}
                        }))
                    }),
                );
            let _ = axum::serve(listener, app).await;
        });
        let name = format!("mock-sync-{}", addr.port());
        let dir = temp_dir("model-sync");
        let path = write_config(
            &dir,
            &format!(
                "providers:\n  {name}:\n    base_url: http://{addr}/v1\n    models: [local]\n    transport:\n      mode: direct\n"
            ),
        );
        let cfg = Config {
            providers: vec![ProviderConfig {
                name: name.clone(),
                base_url: format!("http://{addr}/v1"),
                models: vec!["local".into()],
                ..ProviderConfig::default()
            }],
            ..Config::default()
        };
        let gateway = Gateway::new(cfg, Arc::new(crate::ledger::NoopLedger));
        gateway.set_config_path(&path);

        let sync = gateway
            .run_action(UiAction::SyncProviderModels {
                provider: name.clone(),
                prune: false,
            })
            .await;
        assert!(sync.ok, "{sync:?}");
        assert_eq!(sync.data["added"], 2);
        assert_eq!(
            gateway.router.provider(&name).unwrap().models,
            vec!["local".to_string(), "m1".into(), "m2".into()]
        );
        assert!(std::fs::read_to_string(&path).unwrap().contains("m1"));

        let test = gateway
            .run_action(UiAction::ModelTest {
                provider: name.clone(),
                model: "m2".into(),
                prompt: "ping".into(),
                max_tokens: 8,
            })
            .await;
        assert!(test.ok, "{test:?}");
        assert_eq!(test.data["status"], 200);
        assert_eq!(test.data["content_preview"], "pong");

        let key = "sk-probe";
        gateway
            .router
            .upsert_provider(ProviderConfig {
                name: name.clone(),
                base_url: format!("http://{addr}/v1"),
                models: vec!["m1".into()],
                api_keys: vec![key.into()],
                ..ProviderConfig::default()
            })
            .unwrap();
        let probe = gateway
            .run_action(UiAction::TestKey {
                provider: name.clone(),
                key_id: provider_key_id(key),
                model: String::new(),
            })
            .await;
        assert!(probe.ok, "{probe:?}");
        assert_eq!(probe.data["status"], 200);
        assert_eq!(probe.data["key_id"], provider_key_id(key));
        assert_eq!(probe.data["content_preview"], "pong");

        let missing = gateway
            .run_action(UiAction::TestKey {
                provider: name,
                key_id: "deadbeef".into(),
                model: String::new(),
            })
            .await;
        assert!(!missing.ok);
    }

    #[tokio::test]
    async fn provider_edits_persist_live_only_providers_to_yaml() {
        use crate::router::{Config, ProviderConfig};

        let dir = temp_dir("live-yaml");
        let path = write_config(&dir, "providers: {}\n");
        let cfg = Config {
            providers: vec![ProviderConfig {
                name: "live".into(),
                base_url: "https://live/v1".into(),
                models: vec!["m".into()],
                api_keys: vec!["sk-live".into()],
                ..ProviderConfig::default()
            }],
            ..Config::default()
        };
        let gateway = Gateway::new(cfg, Arc::new(crate::ledger::NoopLedger));
        gateway.set_config_path(&path);

        let disabled = gateway
            .run_action(UiAction::SetModelEnabled {
                provider: "live".into(),
                model: "m".into(),
                enabled: Some(false),
                disabled: None,
            })
            .await;
        assert!(disabled.ok, "{disabled:?}");
        assert_eq!(disabled.data["persisted"], true);

        let raw = std::fs::read_to_string(&path).unwrap();
        assert!(raw.contains("live:"), "{raw}");
        assert!(raw.contains("https://live/v1"), "{raw}");
        assert!(raw.contains("sk-live"), "{raw}");
        assert!(raw.contains("disabled_models"), "{raw}");
    }

    #[tokio::test]
    async fn combo_actions_round_trip_and_validate_the_graph() {
        use rr_store::ComboStep;

        let dir = temp_dir("combos");
        let db = dir.join("state.db");
        let store = Arc::new(StoreLedger::open(&db).unwrap());
        let cfg = crate::router::Config::default();
        let gateway = Gateway::new_with_store(cfg, store.clone(), Some(store.clone()));

        let combo = crate::combos::ComboView {
            name: "fallback".into(),
            model: "m".into(),
            steps: vec![
                ComboStep {
                    id: "start".into(),
                    kind: "start".into(),
                    provider: "p".into(),
                    model: "m".into(),
                    to: "finish".into(),
                    ..ComboStep::default()
                },
                ComboStep {
                    id: "finish".into(),
                    kind: "finish".into(),
                    stop: true,
                    ..ComboStep::default()
                },
            ],
            ..crate::combos::ComboView::default()
        };
        let saved = gateway
            .run_action(UiAction::combo_save(combo.clone()))
            .await;
        assert!(saved.ok, "{saved:?}");
        let id = saved.data["combo"]["id"].as_str().unwrap().to_string();
        assert!(!id.is_empty());
        let list = gateway.run_action(UiAction::ComboList).await;
        assert!(list.ok, "{list:?}");
        assert_eq!(list.data["combos"].as_array().unwrap().len(), 1);
        assert_eq!(list.data["combos"][0]["steps"][0]["to"], "finish");

        let mut cycle = combo.clone();
        cycle.name = "cycle".into();
        cycle.steps[1].to = "start".into();
        let rejected = gateway.run_action(UiAction::combo_save(cycle)).await;
        assert!(!rejected.ok);
        assert!(rejected.message.contains("forward"), "{}", rejected.message);

        let deleted = gateway.run_action(UiAction::ComboDelete { id }).await;
        assert!(deleted.ok, "{deleted:?}");
        let empty = gateway.run_action(UiAction::ComboList).await;
        assert_eq!(empty.data["combos"].as_array().unwrap().len(), 0);
    }

    #[test]
    fn bypass_catalog_is_a_parseable_panel_payload() {
        let gateway = Gateway::new(Default::default(), Arc::new(crate::ledger::NoopLedger));
        // The panel action is async; the catalog method itself is the contract.
        let result = gateway.bypass_catalog_action();
        assert!(result.ok, "{result:?}");
        let catalog = result.data["catalog"].as_array().unwrap();
        assert!(catalog.len() >= 3, "catalog: {catalog:?}");
        assert_eq!(catalog[0]["id"], "current");
        assert!(catalog.iter().any(|row| row["id"] == "kit:text"));
        assert_eq!(result.data["default_model"], "deepseek-v4.1-flash-free");

        // `bypass_state` must speak the panel's flat BypassState shape, not
        // the sweep core's richer rows: the panel selects by `rows[].id`.
        let state = gateway.bypass_state_action();
        assert!(state.ok, "{state:?}");
        assert_eq!(state.data["active"]["tool_kit"], "camel");
        assert_eq!(state.data["active"]["model"], "deepseek-v4.1-flash-free");
        assert!(state.data["catalog"].as_array().unwrap().len() >= 3);
        assert!(state.data["rows"].as_array().unwrap().is_empty());
        assert!(!state.data["running"].as_bool().unwrap_or(true));

        let run = gateway.bypass_run_action(8, "m", false);
        assert!(!run.ok, "execution must not be faked");
        assert!(!run.message.is_empty());
        assert_eq!(run.data["plan"]["fresh"], 5);
    }
}
