//! Wire model for the panel's UI API.
//!
//! `GET /api/v1/ui/snapshot` returns [`PanelSnapshot`];
//! `GET /api/v1/ui/events` is an SSE stream of [`UiEvent`];
//! `POST /api/v1/ui/actions` accepts [`UiAction`] and returns [`ActionResult`].
//!
//! Every server field has a serde default so a panel built ahead of a daemon
//! can still render a partial snapshot instead of failing the whole screen.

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
    pub series: Vec<SeriesPoint>,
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
    pub requests: u64,
    pub errors: u64,
    pub last_used_ms: Option<i64>,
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
    /// Optional action-discovery fields. The gateway currently reports these
    /// only on a malformed action; rendering them when present keeps the
    /// supported/unsupported surface honest.
    #[serde(default)]
    pub supported: Vec<String>,
    #[serde(default)]
    pub unavailable: Vec<String>,
}

impl ActionResult {
    pub fn ok(message: impl Into<String>) -> Self {
        Self {
            ok: true,
            message: message.into(),
            supported: Vec::new(),
            unavailable: Vec::new(),
        }
    }

    pub fn err(message: impl Into<String>) -> Self {
        Self {
            ok: false,
            message: message.into(),
            supported: Vec::new(),
            unavailable: Vec::new(),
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
}
