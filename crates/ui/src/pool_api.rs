//! Blocking wrouter pool API v1 client and its background-thread session.
//!
//! Every HTTP call here is synchronous; the egui thread only ever talks to
//! [`PoolSession`] through a command/response channel, the same pattern
//! [`crate::session::RemoteSession`] uses for the arouter UI API. Errors keep
//! the HTTP status so the Network tab can distinguish a real empty answer
//! from `501`/`503` and from a dead daemon.

use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::api::ApiMode;
use crate::model::{
    now_ms, PoolAccounts, PoolJob, PoolSectionError, PoolServers, PoolSnapshot, PoolStatusView,
    WrouterStatus, POOL_ACCOUNTS_ACTIVE_PATH, POOL_ACCOUNTS_PATH, POOL_ACCOUNTS_ROTATE_PATH,
    POOL_CONNECT_PATH, POOL_DISCONNECT_PATH, POOL_JOBS_PATH, POOL_PATH, POOL_ROTATE_PATH,
    POOL_SERVERS_PATH, POOL_SERVERS_SCAN_PATH, POOL_STATUS_PATH,
};

pub const POOL_MODE_PATH: &str = "/api/v1/mode";
pub const POOL_SWAP_IP_PATH: &str = "/api/v1/swap-ip";
pub const POOL_LOGS_PATH: &str = "/api/v1/logs";
pub const POOL_ACTIVITY_PATH: &str = "/api/v1/activity";
pub const POOL_CONNECTIONS_PATH: &str = "/api/v1/connections";
pub const POOL_SERVERS_DEEP_SCAN_PATH: &str = "/api/v1/servers/scan/deep";
pub const POOL_SERVER_SELECT_PATH: &str = "/api/v1/server";
pub const POOL_REDRAW_PATH: &str = "/api/v1/pool/redraw";
pub const POOL_RETUNNEL_PATH: &str = "/api/v1/pool/retunnel";
pub const POOL_OPEN_CONFIG_DIR_PATH: &str = "/api/v1/ui/open-config-dir";

/// One failed pool request. `status` is `None` for transport failures.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PoolError {
    pub message: String,
    pub status: Option<u16>,
}

impl PoolError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            status: None,
        }
    }

    pub fn http(status: u16, body: &str) -> Self {
        let message = error_message(status, body);
        Self {
            message,
            status: Some(status),
        }
    }

    /// `501`/`503`: the daemon answered but the endpoint/subsystem is not
    /// available. The UI must render this as unavailable, not as zero data.
    pub fn is_unavailable(&self) -> bool {
        matches!(self.status, Some(501 | 503))
    }

    pub fn is_unauthorized(&self) -> bool {
        self.status == Some(401)
    }
}

impl std::fmt::Display for PoolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.status {
            Some(status) => write!(f, "HTTP {status}: {}", self.message),
            None => f.write_str(&self.message),
        }
    }
}

impl std::error::Error for PoolError {}

impl From<ureq::Error> for PoolError {
    fn from(value: ureq::Error) -> Self {
        Self::new(value.to_string())
    }
}

impl From<serde_json::Error> for PoolError {
    fn from(value: serde_json::Error) -> Self {
        Self::new(format!("json: {value}"))
    }
}

fn error_message(status: u16, body: &str) -> String {
    #[derive(Deserialize)]
    struct Envelope {
        #[serde(default)]
        error: Option<ErrBody>,
    }
    #[derive(Deserialize)]
    struct ErrBody {
        #[serde(default)]
        code: String,
        #[serde(default)]
        message: String,
    }
    if let Ok(env) = serde_json::from_str::<Envelope>(body) {
        if let Some(err) = env.error {
            if !err.code.is_empty() && !err.message.is_empty() {
                return format!("{}: {}", err.code, err.message);
            }
            if !err.message.is_empty() {
                return err.message;
            }
        }
    }
    let trimmed = body.trim();
    if trimmed.is_empty() {
        format!("request failed with status {status} and no body")
    } else {
        truncate(trimmed, 240)
    }
}

fn truncate(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        text.to_owned()
    } else {
        let cut: String = text.chars().take(max).collect();
        format!("{cut}…")
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct JobAccepted {
    pub job_id: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct OpenedDir {
    pub opened: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ActiveResult {
    pub active: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct DeletedResult {
    pub deleted: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RotateResult {
    pub mode: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ScanResult {
    pub scan_id: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PoolRotateResult {
    pub rotated: bool,
    pub respawned: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct SelectServerResult {
    pub selected: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PoolRedrawResult {
    pub redrawn: bool,
    pub slot: i64,
    pub id: String,
    pub http_addr: String,
    pub state: String,
    pub public_ip: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RetunnelResult {
    pub retunneled: bool,
    pub respawned: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ConnectResult {
    pub status: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct DisconnectResult {
    pub status: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct SwapIpResult {
    pub swapped: bool,
    pub active: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ModeResult {
    pub mode: String,
}

/// One control-plane activity row (`GET /api/v1/activity`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ActivityEntry {
    pub time: String,
    pub action: String,
    pub detail: String,
    pub ok: bool,
    pub err: String,
}

/// One proxy connection (`GET /api/v1/connections`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ConnView {
    pub proto: String,
    pub local: String,
    pub remote: String,
    pub state: String,
    pub pid: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ConnectionsBody {
    pub count: usize,
    pub connections: Vec<ConnView>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
struct LogsBody {
    logs: Vec<String>,
}

/// A user-visible Network action. All variants are one v1 request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PoolAction {
    CreateAccounts {
        count: u32,
        delay_s: u32,
    },
    SetActive {
        id: String,
    },
    DeleteAccount {
        id: String,
    },
    RotateAccounts {
        mode: String,
        interval_s: u32,
    },
    ScanServers {
        timeout_ms: u32,
        ipv4: bool,
    },
    DeepScanServers {
        timeout_ms: u32,
        ipv4: bool,
    },
    SelectServer {
        addr: String,
    },
    SwapIp,
    SetMode {
        mode: String,
    },
    SetPool {
        enabled: bool,
        size: usize,
    },
    RotatePool,
    RedrawLane {
        id: String,
    },
    /// Redraw every lane by sequential `POST /api/v1/pool/redraw` calls.
    RedrawPool {
        ids: Vec<String>,
    },
    RetunnelPool,
    Connect {
        server: Option<String>,
    },
    Disconnect,
    OpenConfigDir,
}

impl PoolAction {
    pub fn name(&self) -> &'static str {
        match self {
            Self::CreateAccounts { .. } => "create_accounts",
            Self::SetActive { .. } => "set_active",
            Self::DeleteAccount { .. } => "delete_account",
            Self::RotateAccounts { .. } => "rotate_accounts",
            Self::ScanServers { .. } => "scan_servers",
            Self::DeepScanServers { .. } => "deep_scan_servers",
            Self::SelectServer { .. } => "select_server",
            Self::SwapIp => "swap_ip",
            Self::SetMode { .. } => "set_mode",
            Self::SetPool { .. } => "set_pool",
            Self::RotatePool => "rotate_pool",
            Self::RedrawLane { .. } => "redraw_lane",
            Self::RedrawPool { .. } => "redraw_pool",
            Self::RetunnelPool => "retunnel_pool",
            Self::Connect { .. } => "connect",
            Self::Disconnect => "disconnect",
            Self::OpenConfigDir => "open_config_dir",
        }
    }

    pub fn destructive(&self) -> bool {
        matches!(
            self,
            Self::DeleteAccount { .. }
                | Self::RotatePool
                | Self::RedrawLane { .. }
                | Self::RedrawPool { .. }
                | Self::RetunnelPool
        )
    }
}

/// Blocking wrouter v1 surface. Implementations are only called from a
/// background thread (or from an in-process demo double in tests).
pub trait PoolApi: Send + Sync {
    fn mode(&self) -> ApiMode;
    fn endpoint(&self) -> String;
    fn token_configured(&self) -> bool {
        false
    }

    fn status(&self) -> Result<WrouterStatus, PoolError>;
    fn accounts(&self) -> Result<PoolAccounts, PoolError>;
    fn create_accounts(&self, count: u32, delay_s: u32) -> Result<JobAccepted, PoolError>;
    fn set_active_account(&self, id: &str) -> Result<ActiveResult, PoolError>;
    fn delete_account(&self, id: &str) -> Result<DeletedResult, PoolError>;
    fn rotate_accounts(&self, mode: &str, interval_s: u32) -> Result<RotateResult, PoolError>;
    fn servers(&self) -> Result<PoolServers, PoolError>;
    fn scan_servers(&self, timeout_ms: u32, ipv4: bool) -> Result<ScanResult, PoolError>;
    /// Pin the daemon's selected endpoint (`PUT /api/v1/server`).
    fn select_server(&self, _addr: &str) -> Result<SelectServerResult, PoolError> {
        Err(unsupported("server select"))
    }
    fn job(&self, id: &str) -> Result<PoolJob, PoolError>;
    fn pool(&self) -> Result<PoolStatusView, PoolError>;
    fn rotate_pool(&self) -> Result<PoolRotateResult, PoolError>;
    /// Restart one pool lane on a fresh WARP handshake.
    fn redraw_lane(&self, _id: &str) -> Result<PoolRedrawResult, PoolError> {
        Err(unsupported("pool redraw"))
    }
    /// Respawn every worker on its current account for fresh `/64` slots.
    fn retunnel(&self) -> Result<RetunnelResult, PoolError> {
        Err(unsupported("pool retunnel"))
    }
    fn connect(&self, server: Option<&str>) -> Result<ConnectResult, PoolError>;
    fn disconnect(&self) -> Result<DisconnectResult, PoolError>;
    /// Open the daemon's config folder in the OS file manager.
    fn open_config_dir(&self) -> Result<OpenedDir, PoolError> {
        Err(unsupported("open config dir"))
    }

    /// Draw a fresh WARP identity for the active account.
    fn swap_ip(&self) -> Result<SwapIpResult, PoolError> {
        Err(unsupported("swap_ip"))
    }
    /// Set egress mode (`proxy` is the only mode this daemon build supports;
    /// `vpn` must surface the daemon's 501 honestly).
    fn set_mode(&self, _mode: &str) -> Result<ModeResult, PoolError> {
        Err(unsupported("mode"))
    }
    /// Enable/disable the pool and optionally resize it.
    fn set_pool(&self, _enabled: bool, _size: usize) -> Result<PoolStatusView, PoolError> {
        Err(unsupported("pool set"))
    }
    /// Endpoint scan with the deep strategy.
    fn scan_servers_deep(&self, _timeout_ms: u32, _ipv4: bool) -> Result<ScanResult, PoolError> {
        Err(unsupported("deep scan"))
    }
    fn logs(&self, _n: u32) -> Result<Vec<String>, PoolError> {
        Err(unsupported("logs"))
    }
    fn activity(&self, _n: u32) -> Result<Vec<ActivityEntry>, PoolError> {
        Err(unsupported("activity"))
    }
    fn connections(&self) -> Result<ConnectionsBody, PoolError> {
        Err(unsupported("connections"))
    }

    /// Last scan/account job started by this client, if any.
    fn last_job_id(&self) -> Option<String> {
        None
    }

    /// Drop a job id that the daemon no longer knows (404).
    fn clear_last_job(&self) {}

    /// Execute one action and return a short human-readable result.
    fn action(&self, action: &PoolAction) -> Result<String, PoolError> {
        match action {
            PoolAction::CreateAccounts { count, delay_s } => self
                .create_accounts(*count, *delay_s)
                .map(|result| format!("job {} accepted", result.job_id)),
            PoolAction::SetActive { id } => self
                .set_active_account(id)
                .map(|result| format!("active account: {}", result.active)),
            PoolAction::DeleteAccount { id } => self
                .delete_account(id)
                .map(|result| format!("account deleted: {}", result.deleted)),
            PoolAction::RotateAccounts { mode, interval_s } => self
                .rotate_accounts(mode, *interval_s)
                .map(|result| format!("rotate mode: {}", result.mode)),
            PoolAction::ScanServers { timeout_ms, ipv4 } => self
                .scan_servers(*timeout_ms, *ipv4)
                .map(|result| format!("scan started: {}", result.scan_id)),
            PoolAction::DeepScanServers { timeout_ms, ipv4 } => self
                .scan_servers_deep(*timeout_ms, *ipv4)
                .map(|result| format!("deep scan started: {}", result.scan_id)),
            PoolAction::SelectServer { addr } => self
                .select_server(addr)
                .map(|result| format!("server selected: {}", result.selected)),
            PoolAction::SwapIp => self.swap_ip().map(|result| {
                format!(
                    "swap-ip: swapped={} active={}",
                    result.swapped,
                    if result.active.is_empty() {
                        "—"
                    } else {
                        &result.active
                    }
                )
            }),
            PoolAction::SetMode { mode } => self
                .set_mode(mode)
                .map(|result| format!("mode: {}", result.mode)),
            PoolAction::OpenConfigDir => self
                .open_config_dir()
                .map(|result| format!("opened: {}", result.opened)),
            PoolAction::SetPool { enabled, size } => self.set_pool(*enabled, *size).map(|pool| {
                format!(
                    "pool: enabled={} size={} state={}",
                    pool.enabled, pool.size, pool.state
                )
            }),
            PoolAction::RotatePool => self
                .rotate_pool()
                .map(|result| format!("pool rotated: {} respawned", result.respawned)),
            PoolAction::RedrawLane { id } => self.redraw_lane(id).map(|result| {
                format!(
                    "lane redraw: slot={} id={} state={}",
                    result.slot, result.id, result.state
                )
            }),
            PoolAction::RedrawPool { ids } => {
                if ids.is_empty() {
                    return Err(PoolError::new("pool redraw: no lanes to redraw"));
                }
                let mut redrawn = 0_usize;
                for id in ids {
                    if let Err(err) = self.redraw_lane(id) {
                        return Err(PoolError {
                            message: format!("redrew {redrawn}/{} lanes; {err}", ids.len()),
                            status: err.status,
                        });
                    }
                    redrawn += 1;
                }
                Ok(format!("pool redraw: {redrawn} lanes"))
            }
            PoolAction::RetunnelPool => self
                .retunnel()
                .map(|result| format!("pool retunnel: {} respawned", result.respawned)),
            PoolAction::Connect { server } => self
                .connect(server.as_deref())
                .map(|result| format!("connect: {}", result.status)),
            PoolAction::Disconnect => self
                .disconnect()
                .map(|result| format!("disconnect: {}", result.status)),
        }
    }

    /// Refresh all independent sections. A dead endpoint leaves its section
    /// unavailable; it never turns into zero accounts or a zero-lane pool.
    fn snapshot(&self) -> PoolSnapshot {
        let mut snap = PoolSnapshot {
            fetched_at_ms: now_ms(),
            job_id: self.last_job_id(),
            ..Default::default()
        };
        match self.status() {
            Ok(status) => snap.status = Some(status),
            Err(err) => snap.status_error = Some(section_error(err)),
        }
        match self.accounts() {
            Ok(accounts) => {
                snap.accounts = accounts.accounts;
                snap.active_account = accounts.active;
            }
            Err(err) => snap.accounts_error = Some(section_error(err)),
        }
        match self.servers() {
            Ok(servers) => snap.servers = servers.servers,
            Err(err) => snap.servers_error = Some(section_error(err)),
        }
        match self.pool() {
            Ok(pool) => snap.pool = Some(pool),
            Err(err) => snap.pool_error = Some(section_error(err)),
        }
        match self.logs(200) {
            Ok(logs) => snap.logs = logs,
            Err(err) => snap.logs_error = Some(section_error(err)),
        }
        match self.activity(200) {
            Ok(activity) => snap.activity = activity,
            Err(err) => snap.activity_error = Some(section_error(err)),
        }
        match self.connections() {
            Ok(connections) => snap.connections = connections,
            Err(err) => snap.connections_error = Some(section_error(err)),
        }
        if let Some(id) = snap.job_id.clone() {
            match self.job(&id) {
                Ok(job) => snap.job = Some(job),
                Err(err) if err.status == Some(404) => {
                    snap.job_id = None;
                    self.clear_last_job();
                }
                Err(err) => snap.job_error = Some(section_error(err)),
            }
        }
        snap
    }
}

fn unsupported(what: &str) -> PoolError {
    PoolError {
        message: format!("{what} is not implemented by this daemon route"),
        status: Some(501),
    }
}

fn section_error(err: PoolError) -> PoolSectionError {
    PoolSectionError {
        message: err.message,
        status: err.status,
    }
}

/// Blocking `ureq` implementation of the frozen pool v1 API.
pub struct HttpPoolApi {
    base: String,
    token: String,
    agent: ureq::Agent,
    last_job: Mutex<Option<String>>,
}

impl HttpPoolApi {
    pub fn new(base: impl Into<String>) -> Self {
        Self::with_token(base, "")
    }

    pub fn with_token(base: impl Into<String>, token: impl Into<String>) -> Self {
        let agent = ureq::Agent::new_with_config(
            ureq::Agent::config_builder()
                // Local control API: a dead port must surface as unavailable
                // quickly. Pool rotate overrides the global timeout below.
                .timeout_global(Some(Duration::from_secs(4)))
                .timeout_connect(Some(Duration::from_secs(1)))
                .http_status_as_error(false)
                .build(),
        );
        Self {
            base: base.into().trim_end_matches('/').to_owned(),
            token: token.into(),
            agent,
            last_job: Mutex::new(None),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    fn get_json<T: DeserializeOwned>(&self, path: &str) -> Result<T, PoolError> {
        let mut request = self
            .agent
            .get(&self.url(path))
            .header("Accept", "application/json");
        if !self.token.is_empty() {
            request = request.header("Authorization", format!("Bearer {}", self.token));
        }
        let response = request.call().map_err(PoolError::from)?;
        Self::parse(response)
    }

    fn send_json<T: DeserializeOwned>(
        &self,
        method: &str,
        path: &str,
        body: &str,
        timeout: Option<Duration>,
    ) -> Result<T, PoolError> {
        let url = self.url(path);
        let mut request = match method {
            "POST" => self.agent.post(&url),
            "PUT" => self.agent.put(&url),
            other => return Err(PoolError::new(format!("unsupported pool method {other}"))),
        }
        .header("Accept", "application/json")
        .header("Content-Type", "application/json");
        if !self.token.is_empty() {
            request = request.header("Authorization", format!("Bearer {}", self.token));
        }
        let request = match timeout {
            Some(timeout) => request.config().timeout_global(Some(timeout)).build(),
            None => request,
        };
        let response = request.send(body).map_err(PoolError::from)?;
        Self::parse(response)
    }

    fn delete_json<T: DeserializeOwned>(&self, path: &str) -> Result<T, PoolError> {
        let mut request = self
            .agent
            .delete(&self.url(path))
            .header("Accept", "application/json");
        if !self.token.is_empty() {
            request = request.header("Authorization", format!("Bearer {}", self.token));
        }
        let response = request.call().map_err(PoolError::from)?;
        Self::parse(response)
    }

    fn parse<T: DeserializeOwned>(
        mut response: ureq::http::Response<ureq::Body>,
    ) -> Result<T, PoolError> {
        let status = response.status().as_u16();
        let text = response
            .body_mut()
            .with_config()
            .limit(16 * 1024 * 1024)
            .read_to_string()
            .map_err(PoolError::from)?;
        if !(200..300).contains(&status) {
            return Err(PoolError::http(status, &text));
        }
        serde_json::from_str(&text).map_err(PoolError::from)
    }

    fn remember_job(&self, id: &str) {
        if let Ok(mut slot) = self.last_job.lock() {
            *slot = Some(id.to_owned());
        }
    }
}

impl PoolApi for HttpPoolApi {
    fn mode(&self) -> ApiMode {
        ApiMode::Live
    }

    fn endpoint(&self) -> String {
        self.base.clone()
    }

    fn token_configured(&self) -> bool {
        !self.token.is_empty()
    }

    fn status(&self) -> Result<WrouterStatus, PoolError> {
        self.get_json(POOL_STATUS_PATH)
    }

    fn accounts(&self) -> Result<PoolAccounts, PoolError> {
        self.get_json(POOL_ACCOUNTS_PATH)
    }

    fn create_accounts(&self, count: u32, delay_s: u32) -> Result<JobAccepted, PoolError> {
        #[derive(Serialize)]
        struct Body {
            count: u32,
            delay_s: u32,
        }
        let body = serde_json::to_string(&Body { count, delay_s })?;
        let result: JobAccepted = self.send_json("POST", POOL_ACCOUNTS_PATH, &body, None)?;
        self.remember_job(&result.job_id);
        Ok(result)
    }

    fn set_active_account(&self, id: &str) -> Result<ActiveResult, PoolError> {
        #[derive(Serialize)]
        struct Body<'a> {
            id: &'a str,
        }
        let body = serde_json::to_string(&Body { id })?;
        self.send_json("PUT", POOL_ACCOUNTS_ACTIVE_PATH, &body, None)
    }

    fn delete_account(&self, id: &str) -> Result<DeletedResult, PoolError> {
        let path = format!("{POOL_ACCOUNTS_PATH}/{}", encode_path(id));
        self.delete_json(&path)
    }

    fn rotate_accounts(&self, mode: &str, interval_s: u32) -> Result<RotateResult, PoolError> {
        #[derive(Serialize)]
        struct Body<'a> {
            mode: &'a str,
            interval_s: u32,
        }
        let body = serde_json::to_string(&Body { mode, interval_s })?;
        self.send_json("PUT", POOL_ACCOUNTS_ROTATE_PATH, &body, None)
    }

    fn servers(&self) -> Result<PoolServers, PoolError> {
        self.get_json(POOL_SERVERS_PATH)
    }

    fn scan_servers(&self, timeout_ms: u32, ipv4: bool) -> Result<ScanResult, PoolError> {
        #[derive(Serialize)]
        struct Body {
            timeout_ms: u32,
            ipv4: bool,
        }
        let body = serde_json::to_string(&Body { timeout_ms, ipv4 })?;
        let result: ScanResult = self.send_json("POST", POOL_SERVERS_SCAN_PATH, &body, None)?;
        self.remember_job(&result.scan_id);
        Ok(result)
    }

    fn select_server(&self, addr: &str) -> Result<SelectServerResult, PoolError> {
        #[derive(Serialize)]
        struct Body<'a> {
            addr: &'a str,
        }
        let body = serde_json::to_string(&Body { addr })?;
        self.send_json("PUT", POOL_SERVER_SELECT_PATH, &body, None)
    }

    fn job(&self, id: &str) -> Result<PoolJob, PoolError> {
        self.get_json(&format!("{POOL_JOBS_PATH}/{}", encode_path(id)))
    }

    fn pool(&self) -> Result<PoolStatusView, PoolError> {
        self.get_json(POOL_PATH)
    }

    fn rotate_pool(&self) -> Result<PoolRotateResult, PoolError> {
        // Contract 1.1: the server's write deadline is 180 s; a rotate can
        // take 20-120 s and must not be cut by the ordinary GET timeout.
        self.send_json(
            "POST",
            POOL_ROTATE_PATH,
            "{}",
            Some(Duration::from_secs(185)),
        )
    }

    fn redraw_lane(&self, id: &str) -> Result<PoolRedrawResult, PoolError> {
        #[derive(Serialize)]
        struct Body<'a> {
            id: &'a str,
        }
        let body = serde_json::to_string(&Body { id })?;
        // Contract: a redraw waits up to 12 s for a fresh probe and the
        // server write deadline is 60 s.
        self.send_json(
            "POST",
            POOL_REDRAW_PATH,
            &body,
            Some(Duration::from_secs(65)),
        )
    }

    fn retunnel(&self) -> Result<RetunnelResult, PoolError> {
        // Contract: 1 s stagger per slot, server write deadline 180 s.
        self.send_json(
            "POST",
            POOL_RETUNNEL_PATH,
            "{}",
            Some(Duration::from_secs(185)),
        )
    }

    fn swap_ip(&self) -> Result<SwapIpResult, PoolError> {
        self.send_json("POST", POOL_SWAP_IP_PATH, "{}", None)
    }

    fn set_mode(&self, mode: &str) -> Result<ModeResult, PoolError> {
        #[derive(Serialize)]
        struct Body<'a> {
            mode: &'a str,
        }
        let body = serde_json::to_string(&Body { mode })?;
        self.send_json("POST", POOL_MODE_PATH, &body, None)
    }

    fn set_pool(&self, enabled: bool, size: usize) -> Result<PoolStatusView, PoolError> {
        #[derive(Serialize)]
        struct Body {
            enabled: bool,
            size: usize,
        }
        let body = serde_json::to_string(&Body { enabled, size })?;
        self.send_json("POST", POOL_PATH, &body, None)
    }

    fn scan_servers_deep(&self, timeout_ms: u32, ipv4: bool) -> Result<ScanResult, PoolError> {
        #[derive(Serialize)]
        struct Body {
            timeout_ms: u32,
            ipv4: bool,
        }
        let body = serde_json::to_string(&Body { timeout_ms, ipv4 })?;
        let result: ScanResult =
            self.send_json("POST", POOL_SERVERS_DEEP_SCAN_PATH, &body, None)?;
        self.remember_job(&result.scan_id);
        Ok(result)
    }

    fn logs(&self, n: u32) -> Result<Vec<String>, PoolError> {
        let body: LogsBody = self.get_json(&format!("{POOL_LOGS_PATH}?n={}", n.max(1)))?;
        Ok(body.logs)
    }

    fn activity(&self, n: u32) -> Result<Vec<ActivityEntry>, PoolError> {
        self.get_json(&format!("{POOL_ACTIVITY_PATH}?n={}", n.max(1)))
    }

    fn connections(&self) -> Result<ConnectionsBody, PoolError> {
        self.get_json(POOL_CONNECTIONS_PATH)
    }

    fn connect(&self, server: Option<&str>) -> Result<ConnectResult, PoolError> {
        let body = match server.filter(|value| !value.is_empty()) {
            Some(server) => serde_json::to_string(&serde_json::json!({ "server": server }))?,
            None => "{}".to_owned(),
        };
        self.send_json("POST", POOL_CONNECT_PATH, &body, None)
    }

    fn disconnect(&self) -> Result<DisconnectResult, PoolError> {
        self.send_json("POST", POOL_DISCONNECT_PATH, "{}", None)
    }

    fn open_config_dir(&self) -> Result<OpenedDir, PoolError> {
        self.send_json("POST", POOL_OPEN_CONFIG_DIR_PATH, "{}", None)
    }

    fn last_job_id(&self) -> Option<String> {
        self.last_job.lock().ok().and_then(|slot| slot.clone())
    }

    fn clear_last_job(&self) {
        if let Ok(mut slot) = self.last_job.lock() {
            *slot = None;
        }
    }
}

/// Percent-encode one path segment (account/job ids are opaque strings).
fn encode_path(value: &str) -> String {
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

// ---------------------------------------------------------------------------
// Background session
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoolConnectionState {
    Connecting,
    Connected,
    /// At least one section failed but others answered.
    Partial,
    /// Every independent GET failed: wrouter is down or unreachable.
    Unavailable,
    Stopped,
}

impl PoolConnectionState {
    pub fn label(self) -> &'static str {
        match self {
            Self::Connecting => "CONNECTING",
            Self::Connected => "CONNECTED",
            Self::Partial => "PARTIAL",
            Self::Unavailable => "UNAVAILABLE",
            Self::Stopped => "STOPPED",
        }
    }

    pub fn connected(self) -> bool {
        matches!(self, Self::Connected | Self::Partial)
    }
}

pub enum PoolCommand {
    Refresh,
    Act(PoolAction),
    Shutdown,
}

#[derive(Debug)]
pub enum PoolMsg {
    Snapshot(Box<PoolSnapshot>),
    ActionDone(PoolAction, Result<String, PoolError>),
    Connection(PoolConnectionState, String),
}

pub struct PoolSession {
    cmd_tx: Sender<PoolCommand>,
    msg_rx: Receiver<PoolMsg>,
    base: String,
    token_configured: bool,
    _worker: Option<thread::JoinHandle<()>>,
}

impl PoolSession {
    pub fn spawn(base: String, token: String) -> Result<Self, String> {
        let token_configured = !token.is_empty();
        let api = Arc::new(HttpPoolApi::with_token(base.clone(), token));
        let (cmd_tx, cmd_rx) = channel();
        let (msg_tx, msg_rx) = channel();
        let headline = base.clone();
        let worker = thread::Builder::new()
            .name("rr-ui-pool".into())
            .spawn(move || worker_main(api, cmd_rx, msg_tx))
            .map_err(|err| format!("spawn pool IO thread: {err} ({headline})"))?;
        let _ = cmd_tx.send(PoolCommand::Refresh);
        Ok(Self {
            cmd_tx,
            msg_rx,
            base,
            token_configured,
            _worker: Some(worker),
        })
    }

    pub fn endpoint(&self) -> String {
        self.base.clone()
    }

    pub fn token_configured(&self) -> bool {
        self.token_configured
    }

    pub fn request_refresh(&self) -> bool {
        self.cmd_tx.send(PoolCommand::Refresh).is_ok()
    }

    pub fn dispatch(&self, action: PoolAction) -> bool {
        self.cmd_tx.send(PoolCommand::Act(action)).is_ok()
    }

    pub fn try_recv(&self) -> Option<PoolMsg> {
        self.msg_rx.try_recv().ok()
    }
}

impl Drop for PoolSession {
    fn drop(&mut self) {
        let _ = self.cmd_tx.send(PoolCommand::Shutdown);
    }
}

fn worker_main(api: Arc<HttpPoolApi>, cmd_rx: Receiver<PoolCommand>, msg_tx: Sender<PoolMsg>) {
    let _ = msg_tx.send(PoolMsg::Connection(
        PoolConnectionState::Connecting,
        String::new(),
    ));
    while let Ok(command) = cmd_rx.recv() {
        match command {
            PoolCommand::Refresh => refresh(&api, &msg_tx),
            PoolCommand::Act(action) => {
                let result = api.action(&action);
                let _ = msg_tx.send(PoolMsg::ActionDone(action, result));
                // Always re-read state: even a failed mutation may have
                // changed jobs or partial daemon state.
                refresh(&api, &msg_tx);
            }
            PoolCommand::Shutdown => break,
        }
    }
    let _ = msg_tx.send(PoolMsg::Connection(
        PoolConnectionState::Stopped,
        String::new(),
    ));
}

fn refresh(api: &HttpPoolApi, msg_tx: &Sender<PoolMsg>) {
    let snapshot = api.snapshot();
    let state = if snapshot.all_failed() {
        PoolConnectionState::Unavailable
    } else if snapshot.section_errors().is_empty() {
        PoolConnectionState::Connected
    } else {
        PoolConnectionState::Partial
    };
    let detail = snapshot
        .first_error()
        .map(PoolSectionError::render)
        .unwrap_or_default();
    let _ = msg_tx.send(PoolMsg::Connection(state, detail));
    let _ = msg_tx.send(PoolMsg::Snapshot(Box::new(snapshot)));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_error_keeps_status_and_unavailable_class() {
        let err = PoolError::http(501, "not implemented");
        assert!(err.is_unavailable());
        assert_eq!(err.status, Some(501));
        assert_eq!(err.to_string(), "HTTP 501: not implemented");

        let err = PoolError::http(
            503,
            r#"{"error":{"code":"Unavailable","message":"pool manager not ready"}}"#,
        );
        assert!(err.is_unavailable());
        assert_eq!(err.message, "Unavailable: pool manager not ready");
    }

    #[test]
    fn response_shapes_parse_partial_json() {
        let job: JobAccepted = serde_json::from_str(r#"{"job_id":"acct-7"}"#).unwrap();
        assert_eq!(job.job_id, "acct-7");
        let scan: ScanResult = serde_json::from_str(r#"{"scan_id":"job-2","extra":true}"#).unwrap();
        assert_eq!(scan.scan_id, "job-2");
        let rotated: PoolRotateResult =
            serde_json::from_str(r#"{"rotated":true,"respawned":4}"#).unwrap();
        assert!(rotated.rotated);
        assert_eq!(rotated.respawned, 4);
    }

    #[test]
    fn path_segments_are_encoded() {
        assert_eq!(encode_path("acct-1"), "acct-1");
        assert_eq!(encode_path("a b/c"), "a%20b%2Fc");
    }

    #[derive(Clone, Debug)]
    struct Recorded {
        method: String,
        path: String,
        auth: String,
        body: String,
    }

    struct Stub {
        url: String,
        requests: Arc<Mutex<Vec<Recorded>>>,
        stop: Arc<std::sync::atomic::AtomicBool>,
        worker: Option<thread::JoinHandle<()>>,
    }

    impl Stub {
        fn spawn() -> Self {
            use std::io::{BufRead, BufReader, Read, Write};
            use std::net::TcpListener;
            use std::sync::atomic::{AtomicBool, Ordering};

            let listener = TcpListener::bind("127.0.0.1:0").expect("bind stub");
            listener.set_nonblocking(true).expect("nonblocking stub");
            let addr = listener.local_addr().expect("stub addr");
            let requests = Arc::new(Mutex::new(Vec::new()));
            let stop = Arc::new(AtomicBool::new(false));
            let worker_requests = Arc::clone(&requests);
            let worker_stop = Arc::clone(&stop);
            let worker = thread::spawn(move || {
                while !worker_stop.load(Ordering::Relaxed) {
                    let (mut stream, _) = match listener.accept() {
                        Ok(pair) => pair,
                        Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(2));
                            continue;
                        }
                        Err(_) => break,
                    };
                    // Windows may propagate the listener's nonblocking flag;
                    // the request must be read to completion before replying.
                    let _ = stream.set_nonblocking(false);
                    let mut reader = BufReader::new(match stream.try_clone() {
                        Ok(clone) => clone,
                        Err(_) => continue,
                    });
                    let mut request_line = String::new();
                    if reader.read_line(&mut request_line).is_err() {
                        continue;
                    }
                    let mut parts = request_line.split_whitespace();
                    let method = parts.next().unwrap_or("").to_owned();
                    let path = parts.next().unwrap_or("").to_owned();
                    let mut auth = String::new();
                    let mut content_length = 0_usize;
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 {
                            break;
                        }
                        let trimmed = line.trim_end();
                        if trimmed.is_empty() {
                            break;
                        }
                        let lower = trimmed.to_ascii_lowercase();
                        if lower.starts_with("authorization:") {
                            auth = trimmed[14..].trim().to_owned();
                        }
                        if let Some(value) = lower.strip_prefix("content-length:") {
                            content_length = value.trim().parse().unwrap_or(0);
                        }
                    }
                    let mut body = vec![0_u8; content_length];
                    let _ = reader.read_exact(&mut body);
                    let body = String::from_utf8_lossy(&body).into_owned();
                    worker_requests.lock().unwrap().push(Recorded {
                        method: method.clone(),
                        path: path.clone(),
                        auth,
                        body,
                    });
                    let (status, payload) = stub_response(&method, &path);
                    let response = format!(
                        "HTTP/1.1 {status} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
                        if status == 200 { "OK" } else { "Not Found" },
                        payload.len()
                    );
                    let _ = stream.write_all(response.as_bytes());
                }
            });
            Self {
                url: format!("http://{addr}"),
                requests,
                stop,
                worker: Some(worker),
            }
        }

        fn requests(&self) -> Vec<Recorded> {
            self.requests.lock().unwrap().clone()
        }
    }

    impl Drop for Stub {
        fn drop(&mut self) {
            self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
            if let Some(worker) = self.worker.take() {
                let _ = worker.join();
            }
        }
    }

    fn stub_response(method: &str, path: &str) -> (u16, String) {
        let body = match (method, path) {
            ("GET", "/api/v1/status") => {
                r#"{"connected":true,"public_ip":"104.28.1.2","rotate_mode":"manual","version":"test"}"#
            }
            ("GET", "/api/v1/accounts") => {
                r#"{"accounts":[{"id":"acct-1","virtual_ip":"172.16.0.2","active":true}],"active":"acct-1"}"#
            }
            ("POST", "/api/v1/accounts") => r#"{"job_id":"job-acct"}"#,
            ("PUT", "/api/v1/accounts/active") => r#"{"active":"acct-1"}"#,
            ("PUT", "/api/v1/accounts/rotate") => r#"{"mode":"roundrobin"}"#,
            ("DELETE", "/api/v1/accounts/acct-2") => r#"{"deleted":"acct-2"}"#,
            ("GET", "/api/v1/servers") => {
                r#"{"servers":[{"addr":"162.159.192.1:2408","rtt_ms":12,"colo":"DME"}]}"#
            }
            ("POST", "/api/v1/servers/scan") => r#"{"scan_id":"job-9"}"#,
            ("PUT", "/api/v1/server") => r#"{"selected":"162.159.192.1:2408"}"#,
            ("GET", "/api/v1/jobs/job-9") => {
                r#"{"id":"job-9","kind":"scan","state":"running","progress":42}"#
            }
            ("GET", "/api/v1/pool") => {
                r#"{"enabled":true,"state":"ready","size":2,"backends":[{"id":"b0","state":"up"}]}"#
            }
            ("POST", "/api/v1/pool/rotate") => r#"{"rotated":true,"respawned":2}"#,
            ("POST", "/api/v1/pool/redraw") => {
                r#"{"redrawn":true,"slot":0,"id":"b0","http_addr":"127.0.0.1:8620","state":"starting"}"#
            }
            ("POST", "/api/v1/pool/retunnel") => r#"{"retunneled":true,"respawned":2}"#,
            ("POST", "/api/v1/connect") => r#"{"status":"connecting"}"#,
            ("POST", "/api/v1/disconnect") => r#"{"status":"disconnected"}"#,
            _ => {
                return (
                    404,
                    r#"{"error":{"code":"Not Found","message":"no route"}}"#.to_owned(),
                )
            }
        };
        (200, body.to_owned())
    }

    #[test]
    fn http_client_speaks_each_frozen_v1_route_with_bearer() {
        let stub = Stub::spawn();
        let api = HttpPoolApi::with_token(stub.url.clone(), "test-token");

        assert!(api.status().unwrap().connected);
        assert_eq!(api.accounts().unwrap().accounts.len(), 1);
        assert_eq!(api.servers().unwrap().servers[0].colo, "DME");
        assert_eq!(api.pool().unwrap().size, 2);
        assert_eq!(api.create_accounts(2, 1).unwrap().job_id, "job-acct");
        assert_eq!(api.set_active_account("acct-1").unwrap().active, "acct-1");
        assert_eq!(
            api.rotate_accounts("roundrobin", 120).unwrap().mode,
            "roundrobin"
        );
        assert_eq!(api.delete_account("acct-2").unwrap().deleted, "acct-2");
        assert_eq!(api.scan_servers(1_500, true).unwrap().scan_id, "job-9");
        assert_eq!(
            api.select_server("162.159.192.1:2408").unwrap().selected,
            "162.159.192.1:2408"
        );
        assert_eq!(api.last_job_id().as_deref(), Some("job-9"));
        assert_eq!(api.job("job-9").unwrap().progress, 42);
        assert_eq!(api.rotate_pool().unwrap().respawned, 2);
        let redraw = api.redraw_lane("b0").unwrap();
        assert!(redraw.redrawn);
        assert_eq!(
            (redraw.slot, redraw.id.as_str(), redraw.state.as_str()),
            (0, "b0", "starting")
        );
        assert_eq!(api.retunnel().unwrap().respawned, 2);
        assert_eq!(
            api.connect(Some("162.159.192.1:2408")).unwrap().status,
            "connecting"
        );
        assert_eq!(api.disconnect().unwrap().status, "disconnected");

        let requests = stub.requests();
        assert_eq!(requests.len(), 16);
        assert!(requests
            .iter()
            .all(|request| request.auth == "Bearer test-token"));
        let body_for = |method: &str, path: &str| {
            requests
                .iter()
                .find(|request| request.method == method && request.path == path)
                .map(|request| request.body.clone())
                .unwrap_or_default()
        };
        assert_eq!(
            body_for("POST", "/api/v1/accounts"),
            r#"{"count":2,"delay_s":1}"#
        );
        assert_eq!(
            body_for("PUT", "/api/v1/accounts/active"),
            r#"{"id":"acct-1"}"#
        );
        assert_eq!(
            body_for("PUT", "/api/v1/accounts/rotate"),
            r#"{"mode":"roundrobin","interval_s":120}"#
        );
        assert_eq!(
            body_for("POST", "/api/v1/servers/scan"),
            r#"{"timeout_ms":1500,"ipv4":true}"#
        );
        assert_eq!(
            body_for("PUT", "/api/v1/server"),
            r#"{"addr":"162.159.192.1:2408"}"#
        );
        assert_eq!(body_for("POST", "/api/v1/pool/redraw"), r#"{"id":"b0"}"#);
        assert_eq!(body_for("POST", "/api/v1/pool/retunnel"), "{}");
        assert_eq!(
            body_for("POST", "/api/v1/connect"),
            r#"{"server":"162.159.192.1:2408"}"#
        );
        assert_eq!(body_for("POST", "/api/v1/disconnect"), "{}");
    }

    #[test]
    fn pool_connection_labels_are_distinct() {
        let labels = [
            PoolConnectionState::Connecting.label(),
            PoolConnectionState::Connected.label(),
            PoolConnectionState::Partial.label(),
            PoolConnectionState::Unavailable.label(),
            PoolConnectionState::Stopped.label(),
        ];
        assert_eq!(
            labels,
            [
                "CONNECTING",
                "CONNECTED",
                "PARTIAL",
                "UNAVAILABLE",
                "STOPPED"
            ]
        );
    }
}
