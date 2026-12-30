//! Wire model for the panel's UI API.
//!
//! `GET /api/v1/ui/snapshot` returns [`PanelSnapshot`];
//! `GET /api/v1/ui/events` is an SSE stream of [`UiEvent`];
//! `POST /api/v1/ui/actions` accepts [`UiAction`] and returns [`ActionResult`].
//!
//! Every server field has a serde default so a panel built ahead of a daemon
//! can still render a partial snapshot instead of failing the whole screen.

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use rr_common::LaneState;
use serde::{Deserialize, Serialize};

pub const SNAPSHOT_PATH: &str = "/api/v1/ui/snapshot";
pub const EVENTS_PATH: &str = "/api/v1/ui/events";
pub const ACTIONS_PATH: &str = "/api/v1/ui/actions";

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
    pub requests: Vec<RequestRow>,
    pub requests_total: u64,
    pub series: Vec<SeriesPoint>,
    /// Durable usage snapshot: 90-day totals plus today's row.
    pub usage: UsageSnapshot,
    /// Optional per-day rows when a daemon sends them in the snapshot.
    pub usage_days: Vec<UsageDay>,
    pub usage_models: Vec<UsageModel>,
    pub usage_providers: Vec<UsageProvider>,
    pub egress: Vec<EgressEvent>,
    pub combos: Vec<ComboView>,
    pub bypass: BypassState,
    pub config_yaml: String,
    /// Cached on-demand healthcheck rows (`healthcheck` action fills them).
    pub health: Vec<HealthRow>,
    /// Unix ms when the health rows were checked; 0 means never.
    pub health_checked_at_ms: i64,
    pub settings: SettingsView,
    /// Named subsystems this daemon build cannot report. The panel renders
    /// these as `unavailable` instead of treating a missing/zero field as real.
    pub unavailable: Vec<String>,
}

impl PanelSnapshot {
    /// Serialized size of the state held by the panel. This is a state
    /// estimate, not process memory.
    pub fn state_estimate_bytes(&self) -> usize {
        serde_json::to_vec(self).map(|v| v.len()).unwrap_or(0)
    }

    pub fn provider(&self, name: &str) -> Option<&ProviderView> {
        self.providers.iter().find(|p| p.name == name)
    }

    /// The server's own reason a subsystem is unavailable, e.g.
    /// `pool: rr-pool backend is not wired in this build`.
    pub fn unavailable_for(&self, subsystem: &str) -> Option<&str> {
        self.unavailable.iter().find_map(|row| {
            let prefix = row.split(':').next().unwrap_or("").trim();
            (prefix == subsystem).then_some(row.as_str())
        })
    }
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

impl GatewayStats {
    pub fn total_tokens(&self) -> u64 {
        self.tokens_in.saturating_add(self.tokens_out)
    }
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
    pub errors: u64,
    pub account: String,
    pub rotations: u64,
    pub gate_status: u16,
    pub gate_retry_after: u64,
    pub gate_error: String,
    pub direct: bool,
    pub up_at_ms: Option<i64>,
    pub latency_ms: u64,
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
            errors: 0,
            account: String::new(),
            rotations: 0,
            gate_status: 0,
            gate_retry_after: 0,
            gate_error: String::new(),
            direct: false,
            up_at_ms: None,
            latency_ms: 0,
        }
    }
}

impl LaneView {
    pub fn up(&self) -> bool {
        self.state == LaneState::Up
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderState {
    Ok,
    Degraded,
    Down,
    Disabled,
    #[default]
    #[serde(other)]
    Unknown,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ProviderView {
    pub name: String,
    pub kind: String,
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
    /// Circuit state from the control-plane breaker (`closed`/`open`/
    /// `half_open`/`unknown`).
    pub breaker: String,
    /// Unix seconds until an open breaker admits a probe; 0 when closed.
    pub breaker_until_s: i64,
    /// Consecutive failures recorded by the breaker.
    pub breaker_failures: u32,
    /// Last error reported by the breaker or the newest failed request.
    pub last_err: String,
    /// Models disabled for this provider in the live config.
    pub disabled_models: Vec<String>,
    pub keys: Vec<ProviderKeyView>,
    // --- provider configuration (panel contract additions) ---
    pub timeout_s: u64,
    pub auth_mode: String,
    pub user_agent: String,
    pub responses_api: bool,
    pub responses_models: Vec<String>,
    pub key_swap: String,
    pub error_policy: String,
    pub cooldown_s: u64,
    pub model_reasoning: BTreeMap<String, String>,
    /// Every model the provider knows plus its enabled flag (`GET` snapshot).
    pub models_all: Vec<ModelEntry>,
}

/// One model row from `providers[].models_all`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ModelEntry {
    pub id: String,
    pub enabled: bool,
}

impl ProviderView {
    /// Enabled model ids, preferring `models_all` when the daemon sends it.
    pub fn model_ids(&self) -> Vec<String> {
        if self.models_all.is_empty() {
            self.models.clone()
        } else {
            self.models_all
                .iter()
                .filter(|model| model.enabled)
                .map(|model| model.id.clone())
                .collect()
        }
    }

    pub fn reasoning_for(&self, model: &str) -> &str {
        self.model_reasoning
            .get(model)
            .map(String::as_str)
            .unwrap_or("")
    }
}

impl ProviderView {
    pub fn error_rate(&self) -> f64 {
        if self.requests == 0 {
            0.0
        } else {
            self.errors as f64 / self.requests as f64
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ProviderKeyView {
    pub id: String,
    pub masked: String,
    pub enabled: bool,
    /// True when this key is the provider default: the router tries it first.
    #[serde(default)]
    pub default: bool,
    /// Per-key proxy; empty when this runtime has no per-key proxy hop.
    #[serde(default)]
    pub proxy: String,
    pub requests: u64,
    pub errors: u64,
    pub last_used_ms: Option<i64>,
    /// `enabled && no active backoff`; meaningful only when
    /// `health_available` is true.
    pub healthy: bool,
    /// True once the daemon recorded at least one outcome for this key.
    pub health_available: bool,
    pub failures: u32,
    /// Seconds until the key is admitted again; 0 when healthy.
    pub backoff_secs: i64,
    /// Unix ms alias some daemons send; 0 when only `backoff_secs` is used.
    pub backoff_until_ms: i64,
    /// Per-key quota in tokens when the runtime knows one.
    pub quota: Option<i64>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RequestRow {
    pub id: i64,
    /// Contract `ts` is an ISO-8601 string; older rows/tests may use `ts_ms`.
    pub ts: String,
    pub ts_ms: i64,
    pub rid: String,
    pub model: String,
    pub requested_model: String,
    pub provider: String,
    pub lane_id: String,
    pub connection_id: String,
    pub public_ip: String,
    pub proxy: String,
    pub duration_ms: u64,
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
    pub method: String,
    pub path: String,
    pub account: String,
    pub group64: String,
    pub attempts: i64,
    pub waited_ms: i64,
    pub retry_ms: i64,
    /// Time to first useful token (reasoning/content/tool delta), milliseconds
    /// from request start. 0 for older rows or turns that produced no token.
    pub ttfb_ms: i64,
    pub combo_name: String,
    pub combo_step_id: String,
    pub combo_path: Vec<String>,
}

impl RequestRow {
    pub fn ok(&self) -> bool {
        if self.status.is_empty() {
            (200..300).contains(&self.http_status)
        } else {
            self.status.eq_ignore_ascii_case("ok")
        }
    }

    pub fn time_label(&self) -> String {
        if !self.ts.is_empty() {
            self.ts.clone()
        } else if self.ts_ms > 0 {
            format_clock_ms(self.ts_ms)
        } else {
            "—".to_owned()
        }
    }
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

impl KeyView {
    /// Used fraction 0..1; `None` means unlimited.
    pub fn token_frac(&self) -> Option<f32> {
        frac(self.usage_tokens, self.quota_tokens)
    }

    pub fn req_frac(&self) -> Option<f32> {
        frac(self.usage_reqs, self.quota_reqs)
    }

    pub fn budget_frac(&self) -> Option<f32> {
        frac(self.usage_cents, self.budget_cents)
    }

    pub fn state(&self) -> KeyState {
        if self.revoked {
            KeyState::Revoked
        } else if self.budget_frac().is_some_and(|f| f >= 0.99)
            || self.token_frac().is_some_and(|f| f >= 0.99)
            || self.req_frac().is_some_and(|f| f >= 0.99)
        {
            KeyState::Exhausted
        } else if self.budget_frac().is_some_and(|f| f >= 0.8)
            || self.token_frac().is_some_and(|f| f >= 0.8)
        {
            KeyState::Tight
        } else {
            KeyState::Active
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyState {
    Active,
    Tight,
    Exhausted,
    Revoked,
}

fn frac(used: i64, quota: i64) -> Option<f32> {
    if quota <= 0 {
        None
    } else {
        Some((used.max(0) as f32 / quota as f32).clamp(0.0, 1.0))
    }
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

impl LogLevel {
    pub fn severity(self) -> u8 {
        match self {
            Self::Trace => 0,
            Self::Debug => 1,
            Self::Info => 2,
            Self::Warn => 3,
            Self::Error => 4,
            Self::Unknown => 1,
        }
    }

    pub fn tag(self) -> &'static str {
        match self {
            Self::Trace => "TRC",
            Self::Debug => "DBG",
            Self::Info => "INF",
            Self::Warn => "WRN",
            Self::Error => "ERR",
            Self::Unknown => "???",
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct LogEntry {
    pub ts_ms: i64,
    pub level: LogLevel,
    pub target: String,
    pub message: String,
}

impl LogEntry {
    pub fn info(target: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            ts_ms: now_ms(),
            level: LogLevel::Info,
            target: target.into(),
            message: message.into(),
        }
    }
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

// ---------------------------------------------------------------------------
// Usage / egress / combos / bypass / health (UI parity contract additions)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct UsageTotals {
    pub requests: i64,
    pub errors: i64,
    /// Wire name is `prompt` (Go `UsageTotals`).
    pub prompt: i64,
    pub completion: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub reasoning: i64,
    pub compressed: i64,
    pub cost_cents: i64,
}

impl UsageTotals {
    pub fn total_tokens(&self) -> u64 {
        self.prompt.max(0).saturating_add(self.completion.max(0)) as u64
    }
}

/// Snapshot usage block (`UsageSnapshot`): 90-day totals plus today.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct UsageSnapshot {
    /// False when no durable ledger is attached: zeros are not a measured day.
    pub available: bool,
    pub totals_90d: UsageTotals,
    pub today: UsageTotals,
}

impl UsageSnapshot {
    /// Best snapshot total for the selected window. The snapshot only carries
    /// 90 days; a 365-day view must come from `usage_analytics`.
    pub fn totals_for(&self, days: u32) -> UsageTotals {
        let _ = days;
        self.totals_90d.clone()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct UsageDay {
    pub day: String,
    pub requests: i64,
    /// Not present in `daily_usage.series`; 0 when the daemon omitted it.
    pub errors: i64,
    pub prompt: i64,
    pub completion: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub reasoning: i64,
    pub cost_cents: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct UsageModel {
    pub model: String,
    pub provider: String,
    pub requests: i64,
    pub errors: i64,
    pub prompt: i64,
    pub completion: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub reasoning: i64,
    /// Wire name is `total` (token total computed by the store).
    pub total: i64,
    pub last_used: String,
    pub cost_cents: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct UsageProvider {
    pub provider: String,
    pub requests: i64,
    pub errors: i64,
    pub prompt: i64,
    pub completion: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub reasoning: i64,
    pub total: i64,
    pub last_used: String,
    pub cost_cents: i64,
}

/// One model's daily usage row (`usage_analytics.per_day_model`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct UsageDayModel {
    pub day: String,
    pub model: String,
    pub provider: String,
    pub requests: i64,
    pub errors: i64,
    pub prompt: i64,
    pub completion: i64,
    pub cache_read: i64,
    pub cache_write: i64,
    pub reasoning: i64,
    pub cost_cents: i64,
}

impl UsageDayModel {
    pub fn total_tokens(&self) -> i64 {
        self.prompt.max(0).saturating_add(self.completion.max(0))
    }
}

/// One normalized egress event (`EgressEventView`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct EgressEvent {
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
    /// None when the producer did not measure latency; never invented.
    #[serde(default)]
    pub latency_ms: Option<i64>,
}

/// One combo graph preset. `steps` is a graph, not a linear pipeline.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ComboView {
    pub id: String,
    pub name: String,
    pub model: String,
    pub created_at: String,
    pub updated_at: String,
    pub steps: Vec<ComboStep>,
}

/// One node of a combo graph.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ComboStep {
    pub id: String,
    /// `start` | `step` | `condition` | `finish`.
    pub kind: String,
    pub provider: String,
    pub model: String,
    /// Error classes that make this condition edge fire:
    /// `quota|auth|network|gate_terminal|pool_exhausted|*`.
    pub on: Vec<String>,
    /// Forward jump target step id.
    pub to: String,
    pub stop: bool,
    pub quota_only: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BypassCatalogItem {
    pub id: String,
    pub label: String,
    pub schema: BTreeMap<String, String>,
    pub reverse: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BypassActive {
    pub tool_kit: String,
    pub ua: String,
    pub session: String,
    pub model: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BypassLane {
    pub id: String,
    pub proxy: String,
    pub status: u16,
    pub model: String,
    pub err: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BypassRow {
    pub id: String,
    pub kit: String,
    pub status: u16,
    pub public_ip: String,
    pub latency_ms: u64,
    pub err: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BypassState {
    pub running: bool,
    pub phase: String,
    pub started_at: String,
    pub finished_at: String,
    pub fresh: u32,
    pub all_params: bool,
    pub catalog: Vec<BypassCatalogItem>,
    pub active: BypassActive,
    pub lanes: Vec<BypassLane>,
    pub rows: Vec<BypassRow>,
    pub error: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct HealthRow {
    /// Channel/provider name (`name` on the wire).
    pub name: String,
    /// Provider type (`type` on the wire).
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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LevelFilter {
    #[default]
    All,
    Info,
    Warn,
    Error,
}

impl LevelFilter {
    pub fn matches(self, level: LogLevel) -> bool {
        match self {
            Self::All => true,
            Self::Info => level.severity() >= LogLevel::Info.severity(),
            Self::Warn => level.severity() >= LogLevel::Warn.severity(),
            Self::Error => level.severity() >= LogLevel::Error.severity(),
        }
    }

    pub fn next(self) -> Self {
        match self {
            Self::All => Self::Info,
            Self::Info => Self::Warn,
            Self::Warn => Self::Error,
            Self::Error => Self::All,
        }
    }
}

// ---------------------------------------------------------------------------
// Events
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "data", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum UiEvent {
    Snapshot(PanelSnapshot),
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
}

/// `status` SSE payload (contract 3.2/3.3). Unknown fields are ignored; the
/// panel only promotes fields it can display honestly.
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

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct UsageEvent {
    pub day: String,
    pub requests: u64,
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub cost_cents: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Gap {
    pub dropped_before: u64,
    pub oldest: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Notice {
    pub level: LogLevel,
    pub message: String,
}

impl Default for Notice {
    fn default() -> Self {
        Self {
            level: LogLevel::Info,
            message: String::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// Actions
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum UiAction {
    /// Rotate the live pool.
    RotatePool,
    RedrawPool,
    RedrawLane {
        #[serde(default)]
        proxy: String,
    },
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
        // Additive provider fields: null/omitted preserves the live value.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        auth_mode: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        user_agent: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        headers: Option<BTreeMap<String, String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        disabled_models: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model_reasoning: Option<BTreeMap<String, String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout_s: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        responses_api: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        responses_models: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        key_swap: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error_policy: Option<String>,
    },
    DeleteProvider {
        name: String,
    },
    /// Append API keys to a provider pool (newline/comma text accepted).
    AddProviderKeys {
        #[serde(default)]
        provider: String,
        #[serde(default)]
        keys: Vec<String>,
    },
    /// Include or exclude one pool key without deleting it.
    SetProviderKeyEnabled {
        #[serde(default)]
        provider: String,
        #[serde(default)]
        key_id: String,
        #[serde(default)]
        enabled: bool,
    },
    /// Make one key the provider default (the router tries it first).
    SetProviderKeyDefault {
        #[serde(default)]
        provider: String,
        #[serde(default)]
        key_id: String,
    },
    /// Pull the provider's model catalog from upstream, optionally pruning.
    SyncProviderModels {
        #[serde(default)]
        provider: String,
        #[serde(default)]
        prune: bool,
    },
    SetModelEnabled {
        #[serde(default)]
        provider: String,
        #[serde(default)]
        model: String,
        #[serde(default)]
        enabled: bool,
    },
    /// Set reasoning effort for one model; `effort: ""` clears the override.
    SetModelReasoning {
        #[serde(default)]
        provider: String,
        #[serde(default)]
        model: String,
        #[serde(default)]
        effort: String,
    },
    TestKey {
        #[serde(default)]
        provider: String,
        #[serde(default)]
        key_id: String,
    },
    SetKeyEnabled {
        #[serde(default)]
        name: String,
        #[serde(default)]
        enabled: bool,
    },
    SaveConfig {
        #[serde(default)]
        config: String,
    },
    /// Read the redacted YAML from the daemon (does not touch unsaved edits
    /// until the operator explicitly loads it).
    ConfigGet,
    ReloadConfig,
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
    RequestDetail {
        id: i64,
    },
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
    QueryEgress {
        #[serde(default)]
        limit: u32,
        #[serde(default)]
        since: String,
    },
    UsageAnalytics {
        #[serde(default)]
        days: u32,
    },
    DailyUsage {
        #[serde(default)]
        days: u32,
    },
    /// Probe one provider; empty string sweeps every provider.
    Healthcheck {
        #[serde(default)]
        provider: String,
    },
    /// Clear a journal. Empty `kind` clears the daemon log ring.
    ClearLogs {
        #[serde(default)]
        kind: String,
    },
    ComboList,
    ComboSave {
        combo: ComboView,
    },
    ComboDelete {
        #[serde(default)]
        id: String,
    },
    ComboTest {
        #[serde(default)]
        model: String,
        #[serde(default)]
        steps: Vec<ComboStep>,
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
    /// Bring the WARP data plane up through the gateway's wrouter bridge.
    ProxyConnect {
        #[serde(default)]
        server: String,
    },
    ProxyDisconnect,
    /// One bounded chat completion through the live router (Go `API.Test`).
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
    /// DeepAI browser sign-in: mint one api-key through the loopback callback.
    DeepAILogin {
        #[serde(default)]
        provider: String,
    },
}

impl UiAction {
    pub fn name(&self) -> &'static str {
        match self {
            Self::RotatePool => "rotate_pool",
            Self::RedrawPool => "redraw_pool",
            Self::RedrawLane { .. } => "redraw_lane",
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
            Self::SyncProviderModels { .. } => "sync_provider_models",
            Self::SetModelEnabled { .. } => "set_model_enabled",
            Self::SetModelReasoning { .. } => "set_model_reasoning",
            Self::TestKey { .. } => "test_key",
            Self::SetKeyEnabled { .. } => "set_key_enabled",
            Self::SaveConfig { .. } => "save_config",
            Self::ConfigGet => "config_get",
            Self::ReloadConfig => "reload_config",
            Self::QueryRequests { .. } => "query_requests",
            Self::RequestDetail { .. } => "request_detail",
            Self::ExportLogs { .. } => "export_logs",
            Self::QueryEgress { .. } => "query_egress",
            Self::UsageAnalytics { .. } => "usage_analytics",
            Self::DailyUsage { .. } => "daily_usage",
            Self::Healthcheck { .. } => "healthcheck",
            Self::ClearLogs { .. } => "clear_logs",
            Self::ComboList => "combo_list",
            Self::ComboSave { .. } => "combo_save",
            Self::ComboDelete { .. } => "combo_delete",
            Self::ComboTest { .. } => "combo_test",
            Self::BypassCatalog => "bypass_catalog",
            Self::BypassState => "bypass_state",
            Self::BypassRun { .. } => "bypass_run",
            Self::BypassApply { .. } => "bypass_apply",
            Self::BypassReset => "bypass_reset",
            Self::ProxyConnect { .. } => "proxy_connect",
            Self::ProxyDisconnect => "proxy_disconnect",
            Self::ModelTest { .. } => "model_test",
            Self::DeepAILogin { .. } => "deepai_login",
        }
    }

    /// Read actions return a structured payload in `ActionResult.data`.
    pub fn reads_data(&self) -> bool {
        matches!(
            self,
            Self::QueryRequests { .. }
                | Self::RequestDetail { .. }
                | Self::ExportLogs { .. }
                | Self::QueryEgress { .. }
                | Self::UsageAnalytics { .. }
                | Self::DailyUsage { .. }
                | Self::Healthcheck { .. }
                | Self::ComboList
                | Self::ComboTest { .. }
                | Self::BypassCatalog
                | Self::BypassState
                | Self::SyncProviderModels { .. }
                | Self::ConfigGet
        )
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ActionResult {
    pub ok: bool,
    pub message: String,
    /// Plaintext secret, returned once by `create_key`. Empty otherwise.
    #[serde(default)]
    pub secret: String,
    /// Id of the key created by `create_key`. Empty otherwise.
    #[serde(default)]
    pub key_id: String,
    /// Optional action-discovery fields. The gateway currently reports these
    /// only on a malformed action; rendering them when present keeps the
    /// supported/unsupported surface honest.
    #[serde(default)]
    pub supported: Vec<String>,
    #[serde(default)]
    pub unavailable: Vec<String>,
    /// Structured payload for read actions (`query_requests`, `combo_list`, ...).
    /// `None` when the daemon did not return one.
    #[serde(default)]
    pub data: Option<serde_json::Value>,
}

impl ActionResult {
    /// Attach a structured payload for a read action.
    pub fn with_data(mut self, data: serde_json::Value) -> Self {
        self.data = Some(data);
        self
    }

    /// Parse `data` into a typed payload, keeping a readable error otherwise.
    pub fn data_as<T: serde::de::DeserializeOwned>(&self) -> Result<T, String> {
        match &self.data {
            Some(value) => {
                serde_json::from_value(value.clone()).map_err(|err| format!("data: {err}"))
            }
            None => Err("no data".to_owned()),
        }
    }

    pub fn ok(message: impl Into<String>) -> Self {
        Self {
            ok: true,
            message: message.into(),
            secret: String::new(),
            key_id: String::new(),
            supported: Vec::new(),
            unavailable: Vec::new(),
            data: None,
        }
    }

    pub fn err(message: impl Into<String>) -> Self {
        Self {
            ok: false,
            message: message.into(),
            secret: String::new(),
            key_id: String::new(),
            supported: Vec::new(),
            unavailable: Vec::new(),
            data: None,
        }
    }

    /// A failure the server says is a missing subsystem rather than a normal
    /// failed operation (upstream probe, validation, etc.).
    pub fn is_unsupported(&self) -> bool {
        !self.ok
            && (self.message.contains(" unavailable:")
                || self.message.contains("not applied:")
                || self.message.contains("not implemented")
                || self.message.contains("not supported"))
    }

    pub fn supported_text(&self) -> String {
        if self.supported.is_empty() {
            String::new()
        } else {
            format!("supported: {}", self.supported.join(", "))
        }
    }
}

// ---------------------------------------------------------------------------
// wrouter pool API v1 wire model (docs/CONTRACTS.md section 1)
// ---------------------------------------------------------------------------

pub const POOL_STATUS_PATH: &str = "/api/v1/status";
pub const POOL_ACCOUNTS_PATH: &str = "/api/v1/accounts";
pub const POOL_ACCOUNTS_ACTIVE_PATH: &str = "/api/v1/accounts/active";
pub const POOL_ACCOUNTS_ROTATE_PATH: &str = "/api/v1/accounts/rotate";
pub const POOL_SERVERS_PATH: &str = "/api/v1/servers";
pub const POOL_SERVERS_SCAN_PATH: &str = "/api/v1/servers/scan";
pub const POOL_JOBS_PATH: &str = "/api/v1/jobs";
pub const POOL_PATH: &str = "/api/v1/pool";
pub const POOL_ROTATE_PATH: &str = "/api/v1/pool/rotate";
pub const POOL_CONNECT_PATH: &str = "/api/v1/connect";
pub const POOL_DISCONNECT_PATH: &str = "/api/v1/disconnect";

/// One registered WARP account (`AccountView`, contract 1.3).
///
/// `healthy` is not part of the frozen v1 object. Some daemons expose it in
/// their richer view; it is parsed when present and stays `None` otherwise so
/// the panel never invents a health verdict.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PoolAccount {
    pub id: String,
    pub created_at: String,
    pub virtual_ip: String,
    pub active: bool,
    pub healthy: Option<bool>,
}

/// `GET /api/v1/accounts`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PoolAccounts {
    pub accounts: Vec<PoolAccount>,
    pub active: String,
}

/// One discovered WARP endpoint (`Endpoint`, contract 1.3).
///
/// `name`/`status` are lenient extras used by the deterministic demo and by
/// daemons that label endpoints; the frozen v1 object is `addr` + probe data.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PoolEndpoint {
    pub addr: String,
    pub rtt_ms: i64,
    pub scanned_at: String,
    pub colo: String,
    pub country: String,
    pub lat: f64,
    pub lon: f64,
    pub dead: bool,
    pub fail_count: i64,
    pub last_probe: String,
    pub last_ok: String,
    pub name: Option<String>,
    pub status: Option<String>,
}

impl PoolEndpoint {
    pub fn label(&self) -> &str {
        self.name
            .as_deref()
            .filter(|name| !name.is_empty())
            .unwrap_or(&self.addr)
    }

    /// Effective state: an explicit `status` when the daemon reports one,
    /// otherwise `down` for a dead endpoint and `up` for a live one.
    pub fn state_label(&self) -> &str {
        self.status
            .as_deref()
            .filter(|status| !status.is_empty())
            .unwrap_or(if self.dead { "down" } else { "up" })
    }

    pub fn up(&self) -> bool {
        matches!(
            self.state_label().trim().to_ascii_lowercase().as_str(),
            "up" | "ok" | "ready"
        )
    }
}

/// `GET /api/v1/servers`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PoolServers {
    pub servers: Vec<PoolEndpoint>,
}

/// `Job` (contract 1.3).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PoolJob {
    pub id: String,
    pub kind: String,
    pub state: String,
    pub message: String,
    pub progress: i64,
    pub created: String,
}

impl PoolJob {
    pub fn running(&self) -> bool {
        self.state.eq_ignore_ascii_case("running")
    }
}

/// One pool backend (`Backend`, contract 1.2).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PoolBackend {
    pub id: String,
    pub socks_addr: String,
    pub http_addr: String,
    pub public_ip: String,
    pub colo: String,
    pub country: String,
    pub state: String,
    pub endpoint: String,
    pub err: String,
    pub anycast: bool,
    /// Measured egress latency, 0 when the daemon did not report one.
    pub latency_ms: u64,
}

impl PoolBackend {
    pub fn up(&self) -> bool {
        self.state.eq_ignore_ascii_case("up")
    }
}

/// `PoolStatus` (contract 1.4). The frozen v1 object carries exactly four
/// keys; `epoch` is parsed leniently when a daemon/UI alias adds it and is
/// rendered as `—` when absent.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PoolStatusView {
    pub enabled: bool,
    pub state: String,
    pub size: usize,
    pub backends: Vec<PoolBackend>,
    pub epoch: Option<u64>,
}

impl PoolStatusView {
    pub fn up(&self) -> usize {
        self.backends.iter().filter(|b| b.up()).count()
    }
}

/// `Status` (contract 1.2). Only the fields the panel displays are typed;
/// unknown keys are ignored by serde.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct WrouterStatus {
    pub connected: bool,
    pub active_account_id: String,
    pub public_ip: String,
    pub warp_on: bool,
    pub latency_ms: i64,
    pub socks_addr: String,
    pub http_addr: String,
    pub server: String,
    pub colo: String,
    pub rotate_mode: String,
    pub rotate_interval_s: i64,
    pub mode: String,
    pub tun_up: bool,
    pub tun_adapter: String,
    pub connecting: bool,
    pub connect_step: String,
    pub last_error: String,
    pub version: String,
    pub pool_enabled: bool,
    pub pool_active: usize,
    pub pool_size: usize,
    pub pool_unique: usize,
    pub pool_anycast: usize,
    pub proxy_auth_mode: String,
    pub pool_rotation: String,
}

/// A failed pool-API request with the HTTP status when one was received.
/// `501`/`503` mean "this daemon/endpoint is unavailable", never "zero data".
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PoolSectionError {
    pub message: String,
    pub status: Option<u16>,
}

impl PoolSectionError {
    pub fn unavailable(&self) -> bool {
        matches!(self.status, Some(501 | 503))
    }

    pub fn render(&self) -> String {
        match self.status {
            Some(status) => format!("HTTP {status}: {}", self.message),
            None => self.message.clone(),
        }
    }
}

/// Everything the Network tab knows about wrouter for one refresh. Each
/// section keeps its own error so one dead endpoint cannot blank the screen
/// and an empty successful list stays distinguishable from an unavailable one.
#[derive(Clone, Debug, Default)]
pub struct PoolSnapshot {
    pub fetched_at_ms: i64,
    pub status: Option<WrouterStatus>,
    pub status_error: Option<PoolSectionError>,
    pub accounts: Vec<PoolAccount>,
    pub active_account: String,
    pub accounts_error: Option<PoolSectionError>,
    pub servers: Vec<PoolEndpoint>,
    pub servers_error: Option<PoolSectionError>,
    pub pool: Option<PoolStatusView>,
    pub pool_error: Option<PoolSectionError>,
    pub job: Option<PoolJob>,
    pub job_id: Option<String>,
    pub job_error: Option<PoolSectionError>,
    /// wrouter control-plane observability (empty + error when unsupported).
    pub logs: Vec<String>,
    pub logs_error: Option<PoolSectionError>,
    pub activity: Vec<crate::pool_api::ActivityEntry>,
    pub activity_error: Option<PoolSectionError>,
    pub connections: crate::pool_api::ConnectionsBody,
    pub connections_error: Option<PoolSectionError>,
}

impl PoolSnapshot {
    pub fn section_errors(&self) -> Vec<(&'static str, &PoolSectionError)> {
        let mut errors = Vec::with_capacity(5);
        if let Some(err) = &self.status_error {
            errors.push(("status", err));
        }
        if let Some(err) = &self.accounts_error {
            errors.push(("accounts", err));
        }
        if let Some(err) = &self.servers_error {
            errors.push(("servers", err));
        }
        if let Some(err) = &self.pool_error {
            errors.push(("pool", err));
        }
        if let Some(err) = &self.job_error {
            errors.push(("job", err));
        }
        if let Some(err) = &self.logs_error {
            errors.push(("logs", err));
        }
        if let Some(err) = &self.activity_error {
            errors.push(("activity", err));
        }
        if let Some(err) = &self.connections_error {
            errors.push(("connections", err));
        }
        errors
    }

    pub fn loaded_sections(&self) -> usize {
        usize::from(self.status.is_some())
            + usize::from(self.accounts_error.is_none())
            + usize::from(self.servers_error.is_none())
            + usize::from(self.pool.is_some())
            + usize::from(self.logs_error.is_none())
            + usize::from(self.activity_error.is_none())
            + usize::from(self.connections_error.is_none())
    }

    /// A refresh where every independent GET failed: the daemon is down or
    /// unreachable, not reporting an empty pool.
    pub fn all_failed(&self) -> bool {
        self.status_error.is_some()
            && self.accounts_error.is_some()
            && self.servers_error.is_some()
            && self.pool_error.is_some()
            && self.logs_error.is_some()
            && self.activity_error.is_some()
            && self.connections_error.is_some()
    }

    pub fn first_error(&self) -> Option<&PoolSectionError> {
        self.status_error
            .as_ref()
            .or(self.accounts_error.as_ref())
            .or(self.servers_error.as_ref())
            .or(self.pool_error.as_ref())
            .or(self.job_error.as_ref())
            .or(self.logs_error.as_ref())
            .or(self.activity_error.as_ref())
            .or(self.connections_error.as_ref())
    }

    pub fn pool_up(&self) -> Option<usize> {
        self.pool.as_ref().map(PoolStatusView::up)
    }
}

// ---------------------------------------------------------------------------
// Time helpers (no external time crate)
// ---------------------------------------------------------------------------

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// `HH:MM:SS.mmm` in UTC.
pub fn format_clock_ms(ts_ms: i64) -> String {
    let secs = ts_ms.div_euclid(1000);
    let millis = ts_ms.rem_euclid(1000);
    let sod = secs.rem_euclid(86_400);
    format!(
        "{:02}:{:02}:{:02}.{:03}",
        sod / 3600,
        (sod / 60) % 60,
        sod % 60,
        millis
    )
}

/// Human age such as `12s`, `4m`, `3h`, `2d`.
pub fn format_age(now_ms: i64, then_ms: i64) -> String {
    let d = (now_ms - then_ms).max(0) / 1000;
    match d {
        0..=59 => format!("{d}s"),
        60..=3_599 => format!("{}m", d / 60),
        3_600..=86_399 => format!("{}h", d / 3_600),
        _ => format!("{}d", d / 86_400),
    }
}

pub fn compact_int(n: u64) -> String {
    match n {
        0..=9_999 => n.to_string(),
        10_000..=999_999 => format!("{:.1}k", n as f64 / 1_000.0),
        1_000_000..=999_999_999 => format!("{:.1}M", n as f64 / 1_000_000.0),
        _ => format!("{:.1}B", n as f64 / 1_000_000_000.0),
    }
}

pub fn money(cents: u64) -> String {
    format!("${}.{:02}", cents / 100, cents % 100)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clock_and_age_are_utc() {
        // 2026-12-11T00:00:00Z
        let base = 1_796_947_200_000;
        assert_eq!(format_clock_ms(base + 3_723_456), "01:02:03.456");
        assert_eq!(format_age(base, base - 12_000), "12s");
        assert_eq!(format_age(base, base - 240_000), "4m");
        assert_eq!(format_age(base, base - 7_200_000), "2h");
    }

    #[test]
    fn compact_and_money() {
        assert_eq!(compact_int(999), "999");
        assert_eq!(compact_int(18_422), "18.4k");
        assert_eq!(compact_int(1_500_000), "1.5M");
        assert_eq!(money(1234), "$12.34");
    }

    #[test]
    fn key_state_uses_fracs() {
        let mut k = KeyView::default();
        assert_eq!(k.state(), KeyState::Active);
        k.quota_tokens = 100;
        k.usage_tokens = 85;
        assert_eq!(k.state(), KeyState::Tight);
        k.usage_tokens = 100;
        assert_eq!(k.state(), KeyState::Exhausted);
        k.revoked = true;
        assert_eq!(k.state(), KeyState::Revoked);
    }

    #[test]
    fn provider_key_view_parses_old_rows_without_additive_fields() {
        let parsed: ProviderKeyView =
            serde_json::from_str(r#"{"id":"h1","masked":"sk-…abcd","enabled":true}"#)
                .expect("old key row");
        assert!(parsed.enabled);
        assert!(!parsed.default);
        assert!(parsed.proxy.is_empty());

        let with_default: ProviderKeyView = serde_json::from_str(
            r#"{"id":"h2","masked":"sk-…efgh","enabled":true,"default":true,
                "proxy":"http://127.0.0.1:8118","future":1}"#,
        )
        .expect("new key row");
        assert!(with_default.default);
        assert_eq!(with_default.proxy, "http://127.0.0.1:8118");
    }

    #[test]
    fn pool_accounts_parse_frozen_shape_and_ignore_unknown_fields() {
        let json = r#"{
            "accounts": [
                {"id":"acct-1","created_at":"2026-12-11T10:00:00Z",
                 "virtual_ip":"172.16.0.2","active":true,"healthy":true,
                 "daemon_extra":{"ignored":1}},
                {"id":"acct-2","created_at":"2026-12-11T10:01:00Z",
                 "virtual_ip":"172.16.0.3","active":false,"note":"future field"}
            ],
            "active":"acct-1",
            "limit":1000
        }"#;
        let parsed: PoolAccounts = serde_json::from_str(json).expect("accounts parse");
        assert_eq!(parsed.active, "acct-1");
        assert_eq!(parsed.accounts.len(), 2);
        assert_eq!(parsed.accounts[0].virtual_ip, "172.16.0.2");
        assert_eq!(parsed.accounts[0].healthy, Some(true));
        assert!(parsed.accounts[0].active);
        assert_eq!(parsed.accounts[1].healthy, None);
    }

    #[test]
    fn pool_servers_parse_contract_and_minimal_rows() {
        let json = r#"{
            "servers": [
                {"addr":"162.159.192.1:2408","rtt_ms":12,
                 "scanned_at":"2026-12-11T10:00:00Z","colo":"DME",
                 "country":"RU","lat":55.75,"lon":37.61,"dead":false,
                 "fail_count":0,"last_probe":"2026-12-11T10:00:00Z",
                 "last_ok":"2026-12-11T10:00:00Z","unknown":true},
                {"addr":"162.159.192.2:2408","dead":true,"fail_count":4,
                 "name":"eu-1","status":"scanning"}
            ]
        }"#;
        let parsed: crate::model::PoolServers = serde_json::from_str(json).expect("servers parse");
        assert_eq!(parsed.servers.len(), 2);
        assert_eq!(parsed.servers[0].colo, "DME");
        assert_eq!(parsed.servers[0].state_label(), "up");
        assert!(parsed.servers[0].up());
        assert_eq!(parsed.servers[1].label(), "eu-1");
        assert_eq!(parsed.servers[1].state_label(), "scanning");
        assert!(!parsed.servers[1].up());
    }

    #[test]
    fn pool_job_and_status_parse_leniently() {
        let job: PoolJob = serde_json::from_str(
            r#"{"id":"job-1","kind":"scan","state":"running","message":"probing",
                "progress":42,"created":"2026-12-11T10:00:00Z","future":1}"#,
        )
        .expect("job parse");
        assert_eq!(job.progress, 42);
        assert!(job.running());

        let pool: PoolStatusView = serde_json::from_str(
            r#"{"enabled":true,"state":"ready","size":4,
                "backends":[{"id":"b0","state":"up","public_ip":"104.28.1.2"},
                            {"id":"b1","state":"down"}],
                "epoch":9,"unknown":"ignored"}"#,
        )
        .expect("pool parse");
        assert_eq!(pool.up(), 1);
        assert_eq!(pool.epoch, Some(9));
        assert_eq!(pool.backends[0].public_ip, "104.28.1.2");
    }

    #[test]
    fn actual_gateway_usage_health_and_egress_shapes_parse() {
        let usage: UsageSnapshot = serde_json::from_str(
            r#"{"available":true,
                "totals_90d":{"requests":10,"errors":1,"prompt":100,"completion":50,
                              "cache_read":7,"cache_write":2,"reasoning":3,
                              "compressed":4,"cost_cents":9},
                "today":{"requests":1,"prompt":10,"completion":5,"cost_cents":1}}"#,
        )
        .expect("usage snapshot");
        assert!(usage.available);
        assert_eq!(usage.totals_90d.requests, 10);
        assert_eq!(usage.totals_90d.total_tokens(), 150);

        let health: HealthRow = serde_json::from_str(
            r#"{"name":"opencode","type":"cli","endpoint":"https://opencode.ai",
                "route":"pool","transport_ready":true,"latency_ms":842,
                "http":200,"ok":true,"last_err":""}"#,
        )
        .expect("channel health");
        assert_eq!(health.name, "opencode");
        assert_eq!(health.channel_type, "cli");
        assert!(health.transport_ready);

        let egress: EgressEvent = serde_json::from_str(
            r#"{"id":7,"ts":"2026-12-11T00:00:00Z","ts_ms":1,"kind":"gate",
                "proxy":"127.0.0.1:8120","ip":"203.0.113.7","provider":"opencode",
                "status":429,"ok":false,"message":"quota","latency_ms":12}"#,
        )
        .expect("egress event");
        assert_eq!(egress.ip, "203.0.113.7");
        assert_eq!(egress.latency_ms, Some(12));
        assert!(!egress.ok);

        let row: RequestRow = serde_json::from_str(
            r#"{"id":3,"model":"muse","requested_model":"muse","provider":"opencode",
                "account":"a1","group64":"2a01:4f8:1::/64","lane_id":"l1",
                "attempts":2,"waited_ms":40,"retry_ms":300,
                "combo_path":["start","quota"],"status":"error","http_status":429}"#,
        )
        .expect("request row");
        assert_eq!(row.attempts, 2);
        assert_eq!(row.combo_path, vec!["start", "quota"]);
        assert_eq!(row.account, "a1");
    }

    #[test]
    fn parity_actions_roundtrip_contract_fields() {
        let actions = vec![
            UiAction::UpsertProvider {
                name: "p".into(),
                base_url: "https://example/v1".into(),
                models: vec!["m".into()],
                api_keys: vec![],
                transport: "direct".into(),
                proxy: None,
                auth_mode: Some("bearer".into()),
                user_agent: Some("ua".into()),
                headers: None,
                disabled_models: Some(vec!["bad".into()]),
                model_reasoning: Some(BTreeMap::from([("m".into(), "max".into())])),
                timeout_s: Some(300),
                responses_api: Some(true),
                responses_models: Some(vec!["m".into()]),
                key_swap: Some("rotate".into()),
                error_policy: Some("classify_retry".into()),
            },
            UiAction::SyncProviderModels {
                provider: "p".into(),
                prune: true,
            },
            UiAction::SetModelEnabled {
                provider: "p".into(),
                model: "m".into(),
                enabled: false,
            },
            UiAction::SetModelReasoning {
                provider: "p".into(),
                model: "m".into(),
                effort: "".into(),
            },
            UiAction::QueryRequests {
                limit: 50,
                offset: 100,
                model: "m".into(),
                status: "error".into(),
                since: "2026-12-11".into(),
                q: "429".into(),
            },
            UiAction::Healthcheck {
                provider: String::new(),
            },
            UiAction::ClearLogs {
                kind: "request".into(),
            },
            UiAction::RotatePool,
            UiAction::ComboTest {
                model: "m".into(),
                steps: vec![ComboStep {
                    id: "start".into(),
                    kind: "start".into(),
                    ..ComboStep::default()
                }],
            },
            UiAction::BypassRun {
                fresh: 8,
                model: "m".into(),
                all_params: false,
            },
        ];
        for action in actions {
            let value = serde_json::to_value(&action).unwrap();
            let restored: UiAction = serde_json::from_value(value.clone()).unwrap();
            assert_eq!(restored, action);
            assert_eq!(value["action"], action.name());
        }
        let upsert = serde_json::to_value(UiAction::UpsertProvider {
            name: "p".into(),
            base_url: "https://example/v1".into(),
            models: vec![],
            api_keys: vec![],
            transport: "direct".into(),
            proxy: None,
            auth_mode: Some("bearer".into()),
            user_agent: None,
            headers: None,
            disabled_models: None,
            model_reasoning: None,
            timeout_s: Some(30),
            responses_api: None,
            responses_models: None,
            key_swap: None,
            error_policy: None,
        })
        .unwrap();
        assert_eq!(upsert["timeout_s"], 30);
        assert!(
            upsert.get("user_agent").is_none(),
            "omitted fields stay absent"
        );
    }

    #[test]
    fn pool_snapshot_separates_empty_from_unavailable() {
        let mut snap = PoolSnapshot {
            accounts_error: Some(PoolSectionError {
                message: "connection refused".to_owned(),
                status: None,
            }),
            ..PoolSnapshot::default()
        };
        snap.pool = Some(PoolStatusView::default());
        snap.status = Some(WrouterStatus::default());
        snap.servers_error = Some(PoolSectionError {
            message: "not implemented".to_owned(),
            status: Some(501),
        });
        assert!(!snap.all_failed());
        assert_eq!(snap.loaded_sections(), 5);
        assert!(snap.section_errors()[1].1.unavailable());
        assert_eq!(
            snap.section_errors()[1].1.render(),
            "HTTP 501: not implemented"
        );
    }
}
