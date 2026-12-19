//! Axum control API: Go-compatible `/api/v1/pool/*` plus the additive
//! `/api/v2/pool/*` lease layer and the panel aliases under `/api/v1/ui/*`.
//!
//! Contracts were derived from the Go daemon (`warp-router/.worktrees/impl`):
//! `internal/server/handlers.go`, `internal/server/v2pool.go`,
//! `internal/pool/pool.go` and `internal/pool/leases.go`, and checked against
//! `docs/CONTRACTS.md` (sections 1, 2 and 4).
//!
//! Additive extension: `POST /api/v2/pool/mark` lets an operator or the gate
//! report a lane verdict (ok / 429 / error) without binding it to a lease.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Query, Request, State};
use axum::http::{header, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::Router;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::control::{rfc3339_now, Control, Job};
use crate::driver::ProbeInfo;
use crate::error::{PoolError, PoolErrorKind};
use crate::front::{ConnView, ProxyMetrics};
use crate::lane::BackendView;
use crate::manager::{PoolManager, RedrawSelector};

pub mod ui;

pub use ui::{LocalUiHost, UiHost, UiHostError};

const EVENT_LONG_POLL: Duration = Duration::from_secs(8);
const EVENT_POLL_SLICE: Duration = Duration::from_millis(250);
const MAX_BODY_BYTES: usize = 1024 * 1024;
const ACCOUNT_LIMIT: usize = 1000;

#[derive(Clone)]
pub struct AppState {
    pub pool: Arc<PoolManager>,
    pub token: Arc<String>,
    pub control: Arc<Control>,
    pub metrics: Option<Arc<ProxyMetrics>>,
    pub accounts: Option<Arc<dyn AccountRegistry>>,
    pub scanner: Option<Arc<dyn ServerScanner>>,
    pub jobs: Arc<JobStore>,
    pub proxy_auth_mode: String,
    /// Tokenless control API; only valid when the listener is loopback.
    pub api_auth_loopback: bool,
    pub ui: Arc<dyn UiHost>,
    /// Active egress mode. This build implements the per-app `proxy` mode;
    /// `vpn` (system TUN) is refused with 501 instead of being silently
    /// reported as connected.
    pub mode: Arc<std::sync::Mutex<String>>,
}

/// One registered WARP account as the control API reports it (Go
/// `accountView`).
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, Deserialize)]
pub struct AccountView {
    pub id: String,
    pub created_at: String,
    pub virtual_ip: String,
    pub active: bool,
}

/// Progress callback shared by background account/scan jobs.
pub type ProgressFn = Arc<dyn Fn(i32, &str) + Send + Sync>;

/// Account registry seam. The real implementation lives in `wrouter` and owns
/// the on-disk Go layout (`accounts/<id>/{reg,conf,meta}.json` plus the engine
/// slot copy); tests inject a deterministic fake, so no test does network I/O.
pub trait AccountRegistry: Send + Sync {
    fn list(&self) -> Result<Vec<AccountView>, String>;
    fn active(&self) -> String;
    /// Blocking: called on a blocking worker, never on the API runtime.
    fn register(&self, count: usize, delay_s: u64, progress: ProgressFn) -> Result<usize, String>;
    fn activate(&self, id: &str) -> Result<(), String>;
    fn delete(&self, id: &str) -> Result<(), String>;
    fn rotate(&self) -> (String, i64);
    fn set_rotate(&self, mode: &str, interval_s: u64) -> Result<(), String>;

    /// Advance to the next registered account (wrapping), returning its id.
    /// Manual "change my IP" and the auto-rotation ticker share this path.
    fn swap_next(&self) -> Result<String, String>;
}

/// One discovered WARP endpoint (Go `scanner.Endpoint` JSON shape). Fields the
/// Rust probe cannot measure are omitted rather than invented; in particular
/// `colo`/`country` stay `None` unless a live tunnel trace supplied them.
#[derive(Clone, Debug, Default, serde::Serialize, Deserialize)]
pub struct ServerEndpoint {
    pub addr: String,
    pub rtt_ms: i64,
    pub scanned_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub colo: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub country: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lat: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lon: Option<f64>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub dead: bool,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub fail_count: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_probe: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_ok: Option<String>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn is_zero(value: &i64) -> bool {
    *value == 0
}

/// Endpoint scanner seam. `scan` is blocking and runs on a blocking worker;
/// the implementation measures the real WARP handshake RTT (never an invented
/// colo) and persists the Go-shaped `endpoints.json` cache.
pub trait ServerScanner: Send + Sync {
    fn list(&self) -> Result<Vec<ServerEndpoint>, String>;
    fn scan(
        &self,
        timeout: Duration,
        ipv4: bool,
        deep: bool,
        progress: ProgressFn,
    ) -> Result<Vec<ServerEndpoint>, String>;
    fn select(&self, addr: &str) -> Result<(), String>;
}

/// Optional real services wired into the control API. `router_with` keeps the
/// honest-empty stand behaviour; `wrouter` passes implementations here.
#[derive(Clone, Default)]
pub struct Services {
    pub accounts: Option<Arc<dyn AccountRegistry>>,
    pub scanner: Option<Arc<dyn ServerScanner>>,
    pub proxy_auth_mode: String,
    /// API auth mode `loopback`: the listener is guaranteed to be on a
    /// loopback address, so the Go stand's tokenless control API is preserved.
    /// `false` keeps the bearer-token requirement.
    pub api_auth_loopback: bool,
}

/// Process-local job registry for asynchronous account registration and
/// endpoint scans. The API answers 202 with an id and reports real progress;
/// a job only reaches `done` when the work actually succeeded.
#[derive(Default)]
pub struct JobStore {
    inner: Mutex<JobInner>,
    next: AtomicU64,
}

#[derive(Default)]
struct JobInner {
    jobs: HashMap<String, Job>,
    seq: u64,
}

impl JobStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn new_job(&self, kind: &str) -> Job {
        let seq = self.next.fetch_add(1, Ordering::Relaxed);
        let job = Job {
            id: format!("j{seq}"),
            kind: kind.to_string(),
            state: "running".to_string(),
            message: String::new(),
            progress: 0,
            created: rfc3339_now(),
        };
        let mut inner = lock_jobs(&self.inner);
        inner.seq += 1;
        prune_jobs(&mut inner.jobs);
        inner.jobs.insert(job.id.clone(), job.clone());
        job
    }

    fn progress(&self, id: &str, progress: i32, message: impl Into<String>) {
        let mut inner = lock_jobs(&self.inner);
        if let Some(job) = inner.jobs.get_mut(id) {
            job.progress = progress.clamp(0, 100);
            job.message = message.into();
        }
    }

    fn finish(&self, id: &str, state: &str, message: impl Into<String>) {
        let mut inner = lock_jobs(&self.inner);
        if let Some(job) = inner.jobs.get_mut(id) {
            job.state = state.to_string();
            job.message = message.into();
            if state == "done" {
                job.progress = 100;
            }
        }
    }

    pub fn get(&self, id: &str) -> Option<Job> {
        lock_jobs(&self.inner).jobs.get(id).cloned()
    }
}

fn lock_jobs(inner: &Mutex<JobInner>) -> std::sync::MutexGuard<'_, JobInner> {
    inner.lock().unwrap_or_else(|poison| poison.into_inner())
}

fn prune_jobs(jobs: &mut HashMap<String, Job>) {
    if jobs.len() < 128 {
        return;
    }
    jobs.retain(|_, job| job.state == "running");
}

/// Build the control router with no proxy fronts and empty control stores.
/// All API surfaces except liveness require `Authorization: Bearer <token>`.
pub fn router(pool: Arc<PoolManager>, token: impl Into<String>) -> Router {
    router_with(pool, token, Arc::new(Control::new()), None)
}

/// Build the full router. `metrics` is the live front metrics when the proxy
/// listeners are running; without it the health/status proxy counters are
/// honest zeros.
pub fn router_with(
    pool: Arc<PoolManager>,
    token: impl Into<String>,
    control: Arc<Control>,
    metrics: Option<Arc<ProxyMetrics>>,
) -> Router {
    router_services(pool, token, control, metrics, Services::default())
}

/// Build the full router with real account/scanner services attached. UI
/// aliases use the local host platform (autostart registry, config folder).
pub fn router_services(
    pool: Arc<PoolManager>,
    token: impl Into<String>,
    control: Arc<Control>,
    metrics: Option<Arc<ProxyMetrics>>,
    services: Services,
) -> Router {
    router_services_with_ui(
        pool,
        token,
        control,
        metrics,
        services,
        Arc::new(LocalUiHost),
    )
}

/// Same as [`router_services`] with an explicit host-platform seam. Tests use
/// a deterministic fake so no test touches the user's registry or desktop.
pub fn router_services_with_ui(
    pool: Arc<PoolManager>,
    token: impl Into<String>,
    control: Arc<Control>,
    metrics: Option<Arc<ProxyMetrics>>,
    services: Services,
    ui: Arc<dyn UiHost>,
) -> Router {
    let state = AppState {
        pool,
        token: Arc::new(token.into()),
        control,
        metrics,
        accounts: services.accounts,
        scanner: services.scanner,
        jobs: Arc::new(JobStore::new()),
        proxy_auth_mode: if services.proxy_auth_mode.is_empty() {
            "token".to_string()
        } else {
            services.proxy_auth_mode
        },
        api_auth_loopback: services.api_auth_loopback,
        ui,
        mode: Arc::new(std::sync::Mutex::new("proxy".to_string())),
    };
    Router::new()
        .route("/health", get(health))
        .route("/healthz", get(healthz))
        .route("/api/v1/health", get(health))
        .route("/api/v1/status", get(v1_status))
        .route("/api/v1/connect", post(v1_connect))
        .route("/api/v1/disconnect", post(v1_disconnect))
        .route("/api/v1/mode", get(v1_mode).post(v1_mode_set))
        .route(
            "/api/v1/accounts",
            get(v1_accounts).post(v1_accounts_create),
        )
        .route("/api/v1/accounts/active", put(v1_accounts_active))
        .route("/api/v1/accounts/rotate", put(v1_accounts_rotate))
        .route("/api/v1/swap-ip", post(v1_swap_ip))
        .route("/api/v1/accounts/{id}", delete(v1_accounts_delete))
        .route("/api/v1/servers", get(v1_servers))
        .route("/api/v1/servers/scan", post(v1_scan))
        .route("/api/v1/servers/scan/deep", post(v1_scan_deep))
        .route("/api/v1/jobs/{id}", get(v1_job))
        .route("/api/v1/logs", get(v1_logs))
        .route("/api/v1/activity", get(v1_activity))
        .route("/api/v1/connections", get(v1_connections))
        .route("/api/v1/server", put(v1_server_select))
        .route("/api/v1/pool", get(v1_pool_status).post(v1_pool_set))
        .route("/api/v1/pool/acquire", post(v1_acquire))
        .route("/api/v1/pool/release", post(v1_release))
        .route("/api/v1/pool/rotate", post(v1_rotate))
        .route("/api/v1/pool/redraw", post(v1_redraw))
        .route("/api/v1/pool/retunnel", post(v1_retunnel))
        .route("/api/v1/pool/stats", get(v1_stats))
        .route("/stats", get(v1_stats))
        .route("/api/v1/stats", get(v1_stats))
        .route("/api/v1/pool/health", get(v1_pool_health))
        .merge(ui::routes())
        .route("/api/v2/pool/snapshot", get(v2_snapshot))
        .route("/api/v2/pool/acquire", post(v2_acquire))
        .route("/api/v2/pool/heartbeat", post(v2_heartbeat))
        .route("/api/v2/pool/release", post(v2_release))
        .route("/api/v2/pool/leases", get(v2_leases))
        .route("/api/v2/pool/rotate", post(v2_rotate))
        .route("/api/v2/pool/events", get(v2_events))
        .route("/api/v2/pool/mark", post(v2_mark))
        .method_not_allowed_fallback(method_not_allowed)
        .fallback(not_found)
        .layer(middleware::from_fn(body_limit))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .layer(middleware::from_fn_with_state(state.clone(), auth))
        .with_state(state)
}

/// Contract 0.1: control bodies are capped at 1 MiB with a structured 413.
/// `DefaultBodyLimit` still covers chunked bodies that omit Content-Length.
async fn body_limit(req: Request, next: Next) -> Response {
    if let Some(len) = req
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<usize>().ok())
    {
        if len > MAX_BODY_BYTES {
            return error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "PAYLOAD_TOO_LARGE",
                "request body exceeds 1 MiB",
            );
        }
    }
    next.run(req).await
}

async fn not_found() -> Response {
    error_response(StatusCode::NOT_FOUND, "Not Found", "no such route")
}

async fn method_not_allowed() -> Response {
    error_response(
        StatusCode::METHOD_NOT_ALLOWED,
        "Method Not Allowed",
        "method not allowed",
    )
}

async fn auth(State(state): State<AppState>, req: Request, next: Next) -> Response {
    let path = req.uri().path();
    // Stand/loopback mode reproduces the Go in-proc server, which has no
    // bearer at all. It is only reachable when the listener is loopback
    // (validated at startup); non-loopback binds keep token mode.
    if state.api_auth_loopback {
        return next.run(req).await;
    }
    // The Go stand exposes `/stats` without auth; live account-autorefresh
    // reads the slot->account map from it on loopback.
    if matches!(
        path,
        "/health" | "/healthz" | "/api/v1/health" | "/stats" | "/api/v1/stats"
    ) {
        return next.run(req).await;
    }
    let header = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok());
    let Some(header) = header else {
        return error_response(
            StatusCode::UNAUTHORIZED,
            "Unauthorized",
            "missing bearer token",
        );
    };
    let Some(token) = header.strip_prefix("Bearer ") else {
        return error_response(
            StatusCode::UNAUTHORIZED,
            "Unauthorized",
            "missing bearer token",
        );
    };
    if !constant_time_eq(token.as_bytes(), state.token.as_bytes()) {
        return error_response(StatusCode::UNAUTHORIZED, "Unauthorized", "invalid token");
    }
    next.run(req).await
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[derive(Serialize)]
struct HealthBody {
    ok: bool,
    version: &'static str,
}

async fn health() -> Response {
    json_response(
        StatusCode::OK,
        &HealthBody {
            ok: true,
            version: env!("CARGO_PKG_VERSION"),
        },
    )
}

/// Unauthenticated liveness with front counters. The proxy front is not part
/// of this milestone, so the counters are honestly zero.
#[derive(Serialize)]
struct HealthzBody {
    ok: bool,
    version: &'static str,
    proxy_active: bool,
    proxy_requests: u64,
    proxy_failures: u64,
    proxy_rejected: u64,
}

async fn healthz(State(state): State<AppState>) -> Response {
    let (active, requests, failures, rejected) = match &state.metrics {
        Some(metrics) => {
            let snap = metrics.snapshot();
            (snap.running, snap.requests, snap.failures, snap.rejected)
        }
        None => (false, 0, 0, 0),
    };
    json_response(
        StatusCode::OK,
        &HealthzBody {
            ok: true,
            version: env!("CARGO_PKG_VERSION"),
            proxy_active: active,
            proxy_requests: requests,
            proxy_failures: failures,
            proxy_rejected: rejected,
        },
    )
}

// ---------------------------------------------------------------------
// v1 status / accounts / servers / logs / connections
// ---------------------------------------------------------------------

const EGRESS_SEMANTICS: &str = "WARP exit = Cloudflare AS13335 (anti-rate-limit, not anonymity); proxy mode = per-app pool; VPN/TUN mode = one WARP identity for the whole system (no pool-backed TUN)";

#[derive(Serialize)]
struct StatusBody {
    connected: bool,
    active_account_id: String,
    public_ip: String,
    warp_on: bool,
    latency_ms: u64,
    socks_addr: String,
    http_addr: String,
    server: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    colo: String,
    rotate_mode: String,
    rotate_interval_s: u64,
    mode: String,
    tun_up: bool,
    // Go Status has no omitempty on these two: the panel reads an empty
    // string, not a missing key, while TUN is down.
    tun_adapter: String,
    connecting: bool,
    connect_step: String,
    helper_ram_mb: u64,
    helper_heap_mb: u64,
    main_ram_mb: u64,
    admin: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    last_error: String,
    version: &'static str,
    pool_enabled: bool,
    pool_active: usize,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pool_backends: Vec<BackendView>,
    pool_size: usize,
    pool_unique: usize,
    pool_anycast: usize,
    pool_rotation: String,
    proxy_auth_mode: String,
    proxy_requests: u64,
    proxy_failures: u64,
    proxy_rejected: u64,
    egress_semantics: &'static str,
}

async fn v1_status(State(state): State<AppState>) -> Response {
    json_response(StatusCode::OK, &status_snapshot(&state))
}

/// The shared v1 `Status` object; the UI alias and the SSE `status` event
/// serialize this exact shape.
fn status_snapshot(state: &AppState) -> StatusBody {
    let status = state.pool.status();
    let stats = state.pool.stats();
    let (active_account_id, rotate_mode, rotate_interval_s) = match &state.accounts {
        Some(registry) => {
            let (mode, interval_s) = registry.rotate();
            (registry.active(), mode, interval_s.max(0) as u64)
        }
        None => (String::new(), "manual".to_string(), 0),
    };
    let (http_addr, socks_addr, requests, failures, rejected) = match &state.metrics {
        Some(metrics) => {
            let snap = metrics.snapshot();
            (
                snap.http_addr,
                snap.socks_addr,
                snap.requests,
                snap.failures,
                snap.rejected,
            )
        }
        None => (String::new(), String::new(), 0, 0, 0),
    };
    // A serving lane is the only honest source of `connected`/`public_ip`.
    // The account registry says which identity the panel selected, not
    // whether a dataplane answered.
    let egress = state.pool.serving_egress();
    let connected = egress.is_some();
    let public_ip = egress
        .as_ref()
        .map(|lane| lane.public_ip.clone())
        .unwrap_or_default();
    let socks_addr = if socks_addr.is_empty() {
        egress
            .as_ref()
            .map(|lane| lane.socks.clone())
            .unwrap_or_default()
    } else {
        socks_addr
    };
    let http_addr = if http_addr.is_empty() {
        egress
            .as_ref()
            .map(|lane| lane.http.clone())
            .unwrap_or_default()
    } else {
        http_addr
    };
    // Go `service.go` reports the persisted account id (or empty); a lane's
    // internal identity directory is not an account id and must never leak
    // into the operator contract as a filesystem path.
    StatusBody {
        connected,
        active_account_id,
        public_ip,
        warp_on: status.enabled && state.pool.warp_serving(),
        latency_ms: 0,
        socks_addr,
        http_addr,
        server: egress
            .as_ref()
            .and_then(|lane| lane.endpoint.clone())
            .unwrap_or_default(),
        colo: egress
            .as_ref()
            .and_then(|lane| lane.colo.clone())
            .unwrap_or_default(),
        rotate_mode,
        rotate_interval_s,
        mode: state
            .mode
            .lock()
            .map(|m| m.clone())
            .unwrap_or_else(|p| p.into_inner().clone()),
        tun_up: false,
        tun_adapter: String::new(),
        connecting: false,
        connect_step: String::new(),
        helper_ram_mb: 0,
        helper_heap_mb: 0,
        main_ram_mb: 0,
        admin: false,
        last_error: String::new(),
        version: env!("CARGO_PKG_VERSION"),
        pool_enabled: status.enabled,
        pool_active: stats.serving,
        pool_backends: status.backends,
        pool_size: status.size,
        pool_unique: stats.unique_egresses,
        pool_anycast: stats.anycast_egresses,
        pool_rotation: state.pool.rotation(),
        proxy_auth_mode: state.proxy_auth_mode.clone(),
        proxy_requests: requests,
        proxy_failures: failures,
        proxy_rejected: rejected,
        egress_semantics: EGRESS_SEMANTICS,
    }
}

#[derive(Serialize)]
struct AccountsBody {
    accounts: Vec<AccountView>,
    active: String,
    /// Go panel `AccountLimit`: the hard cap for registration.
    limit: usize,
    /// Free registration slots (`limit - accounts.len()`).
    slots: usize,
}

fn server_error(message: impl Into<String>) -> Response {
    error_response(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Internal Server Error",
        message,
    )
}

/// `POST /api/v1/connect` is part of the frozen Go contract, where it starts
/// a single tunnel (and optional TUN). This daemon's WARP lanes are in-process
/// and already serving; there is no separate connect step, so the route exists
/// and answers honestly instead of returning 404.
async fn v1_connect(State(state): State<AppState>) -> Response {
    if state.pool.status().enabled && state.pool.status().backends.iter().any(|b| b.state == "up") {
        return json_response(
            StatusCode::CONFLICT,
            &json!({
                "status": "connected",
                "detail": "the in-process WARP pool is already serving; connect is not a separate tunnel in this build"
            }),
        );
    }
    error_response(
        StatusCode::NOT_IMPLEMENTED,
        "NOT_IMPLEMENTED",
        "connect is unavailable: this build serves an in-process WARP pool and does not create a separate tunnel",
    )
}

/// `POST /api/v1/disconnect` has a real effect in this build: it disables the
/// in-process pool (stops every lane) instead of answering a dead 501. There
/// is no separate system tunnel to tear down.
async fn v1_disconnect(State(state): State<AppState>) -> Response {
    match state.pool.set_enabled(false) {
        Ok(_) => {
            state
                .control
                .record_activity("pool.disconnect", "enabled=false", true, "");
            json_response(StatusCode::OK, &json!({ "status": "disconnected" }))
        }
        Err(err) => {
            state
                .control
                .record_activity("pool.disconnect", "enabled=false", false, &err.message);
            v1_error(err)
        }
    }
}

async fn v1_mode(State(state): State<AppState>) -> Response {
    let mode = state
        .mode
        .lock()
        .map(|m| m.clone())
        .unwrap_or_else(|p| p.into_inner().clone());
    json_response(StatusCode::OK, &json!({ "mode": mode }))
}

#[derive(Deserialize)]
struct ModeReq {
    mode: String,
}

async fn v1_mode_set(State(state): State<AppState>, body: Bytes) -> Response {
    let req: ModeReq = match decode_required(&body) {
        Ok(req) => req,
        Err(err) => return v1_error(err),
    };
    match req.mode.as_str() {
        "proxy" => {
            if let Ok(mut mode) = state.mode.lock() {
                *mode = "proxy".to_string();
            }
            json_response(StatusCode::OK, &json!({ "mode": "proxy" }))
        }
        "vpn" => error_response(
            StatusCode::NOT_IMPLEMENTED,
            "NOT_IMPLEMENTED",
            "vpn/tun mode is not implemented by this daemon build; proxy is the only mode",
        ),
        other => v1_error(PoolError::bad_request(format!(
            "invalid mode {other:?} (want proxy|vpn)"
        ))),
    }
}

async fn v1_accounts(State(state): State<AppState>) -> Response {
    match accounts_snapshot(&state) {
        Ok((accounts, active)) => {
            let slots = ACCOUNT_LIMIT.saturating_sub(accounts.len());
            json_response(
                StatusCode::OK,
                &AccountsBody {
                    accounts,
                    active,
                    limit: ACCOUNT_LIMIT,
                    slots,
                },
            )
        }
        Err(response) => response,
    }
}

fn accounts_snapshot(state: &AppState) -> Result<(Vec<AccountView>, String), Response> {
    let Some(registry) = &state.accounts else {
        return Ok((Vec::new(), String::new()));
    };
    match registry.list() {
        Ok(accounts) => Ok((accounts, registry.active())),
        Err(err) => Err(server_error(format!("list accounts: {err}"))),
    }
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct RegisterAccountsReq {
    count: i64,
    delay_s: i64,
}

async fn v1_accounts_create(State(state): State<AppState>, body: Bytes) -> Response {
    let req: RegisterAccountsReq = match decode_required(&body) {
        Ok(req) => req,
        Err(err) => return v1_error(err),
    };
    let count = req.count.clamp(1, 1000) as usize;
    let delay_s = req.delay_s.max(0) as u64;
    let Some(registry) = state.accounts.clone() else {
        let job = state.control.failed_job(
            "register",
            "acct",
            format!(
                "account registration is unavailable: this build has no WARP account registry \
                 (requested {count}, delay {delay_s}s)"
            ),
        );
        state.control.record_activity(
            "accounts.register",
            format!("count={count} delay_s={delay_s}"),
            false,
            &job.message,
        );
        return json_response(StatusCode::ACCEPTED, &json!({ "job_id": job.id }));
    };
    if let Ok(existing) = registry.list() {
        if existing.len() + count > ACCOUNT_LIMIT {
            let job = state.control.failed_job(
                "register",
                "acct",
                format!("account limit reached ({ACCOUNT_LIMIT})"),
            );
            state.control.record_activity(
                "accounts.register",
                format!("count={count} delay_s={delay_s}"),
                false,
                &job.message,
            );
            return json_response(StatusCode::ACCEPTED, &json!({ "job_id": job.id }));
        }
    }
    let job = state.jobs.new_job("register");
    let job_id = job.id.clone();
    let spawn_id = job_id.clone();
    let jobs = state.jobs.clone();
    let control = state.control.clone();
    tokio::task::spawn_blocking(move || {
        let progress_jobs = jobs.clone();
        let progress_id = spawn_id.clone();
        let progress: ProgressFn = Arc::new(move |pct, message| {
            progress_jobs.progress(&progress_id, pct, message.to_string());
        });
        match registry.register(count, delay_s, progress) {
            Ok(registered) => {
                let message = format!("registered {registered} account(s)");
                jobs.finish(&spawn_id, "done", &message);
                control.record_activity(
                    "accounts.register",
                    format!("count={count} delay_s={delay_s}"),
                    true,
                    "",
                );
            }
            Err(err) => {
                jobs.finish(&spawn_id, "failed", err.clone());
                control.record_activity(
                    "accounts.register",
                    format!("count={count} delay_s={delay_s}"),
                    false,
                    &err,
                );
            }
        }
    });
    json_response(StatusCode::ACCEPTED, &json!({ "job_id": job_id }))
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct AccountActiveReq {
    id: String,
}

async fn v1_accounts_active(State(state): State<AppState>, body: Bytes) -> Response {
    let req: AccountActiveReq = match decode_required(&body) {
        Ok(req) => req,
        Err(err) => return v1_error(err),
    };
    if req.id.is_empty() {
        return v1_error(PoolError::bad_request("id required"));
    }
    let Some(registry) = &state.accounts else {
        let message = format!("unknown account: {}", req.id);
        state.control.record_activity(
            "accounts.activate",
            format!("id={}", req.id),
            false,
            &message,
        );
        return v1_error(PoolError::bad_request(message));
    };
    match registry.activate(&req.id) {
        Ok(()) => {
            state
                .control
                .record_activity("accounts.activate", format!("id={}", req.id), true, "");
            json_response(StatusCode::OK, &json!({ "active": req.id }))
        }
        Err(err) => {
            state.control.record_activity(
                "accounts.activate",
                format!("id={}", req.id),
                false,
                &err,
            );
            v1_error(PoolError::bad_request(err))
        }
    }
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct AccountRotateReq {
    mode: String,
    interval_s: i64,
}

async fn v1_accounts_rotate(State(state): State<AppState>, body: Bytes) -> Response {
    let req: AccountRotateReq = match decode_required(&body) {
        Ok(req) => req,
        Err(err) => return v1_error(err),
    };
    if req.mode.is_empty() {
        return v1_error(PoolError::bad_request("mode required"));
    }
    let interval_s = req.interval_s.max(0) as u64;
    let Some(registry) = &state.accounts else {
        if req.mode == "manual" {
            state.control.record_activity(
                "accounts.rotate",
                format!("mode=manual interval_s={interval_s}"),
                true,
                "",
            );
            return json_response(StatusCode::OK, &json!({ "mode": "manual" }));
        }
        let message = format!(
            "account rotation mode {:?} is unavailable: this build has no WARP account registry",
            req.mode
        );
        state.control.record_activity(
            "accounts.rotate",
            format!("mode={} interval_s={interval_s}", req.mode),
            false,
            &message,
        );
        return v1_error(PoolError::bad_request(message));
    };
    match registry.set_rotate(&req.mode, interval_s) {
        Ok(()) => {
            state.control.record_activity(
                "accounts.rotate",
                format!("mode={} interval_s={interval_s}", req.mode),
                true,
                "",
            );
            json_response(StatusCode::OK, &json!({ "mode": req.mode }))
        }
        Err(err) => {
            state.control.record_activity(
                "accounts.rotate",
                format!("mode={} interval_s={interval_s}", req.mode),
                false,
                &err,
            );
            v1_error(PoolError::bad_request(err))
        }
    }
}

async fn swap_ip_common(state: &AppState) -> Result<(String, usize), Response> {
    let Some(registry) = &state.accounts else {
        let message = "need at least 2 accounts to swap IP".to_string();
        state
            .control
            .record_activity("accounts.swap_ip", "", false, &message);
        return Err(error_response(StatusCode::CONFLICT, "Conflict", message));
    };
    match registry.list() {
        Ok(accounts) if accounts.len() < 2 => {
            let message = "need at least 2 accounts to swap IP".to_string();
            state
                .control
                .record_activity("accounts.swap_ip", "", false, &message);
            Err(error_response(StatusCode::CONFLICT, "Conflict", message))
        }
        Ok(_) => {
            // Go `SwapIP`: activate the next account, then re-establish the
            // serving data plane so the operator-visible egress actually
            // changes. A bare `active_account_id` flip is not a swap.
            let previous = registry.active();
            match registry.swap_next() {
                Ok(id) if id == previous => {
                    let message =
                        format!("no alternative account to swap IP: {id} is still active");
                    state.control.record_activity(
                        "accounts.swap_ip",
                        format!("active={id}"),
                        false,
                        &message,
                    );
                    Err(error_response(StatusCode::CONFLICT, "Conflict", message))
                }
                Ok(id) => {
                    // Flip the panel's active account, then reconnect serving
                    // managed lanes to fresh identities so the egress really
                    // changes. `retunnel` was inert here: it kept the current
                    // accounts and only drew a new `/64` per lane.
                    let redrawn = match state.pool.rotate(5) {
                        Ok(count) if count > 0 => count,
                        // Go SwapIP succeeds when the tunnel is not running:
                        // the active identity changes and the next connect
                        // uses it. An enabled pool with zero serving lanes is
                        // the same state, not a failed swap.
                        Ok(_) => 0,
                        // A disabled pool has no serving lanes to redraw; the
                        // account change still applies to the next enable.
                        Err(err) if err.kind == PoolErrorKind::PoolDisabled => 0,
                        Err(err) => {
                            let message = format!(
                                "account {id} is active but the pool lane reconnect failed: {}",
                                err.message
                            );
                            state.control.record_activity(
                                "accounts.swap_ip",
                                format!("active={id}"),
                                false,
                                &message,
                            );
                            return Err(error_response(StatusCode::CONFLICT, "Conflict", message));
                        }
                    };
                    state.control.record_activity(
                        "accounts.swap_ip",
                        format!("active={id} redrawn={redrawn}"),
                        true,
                        "",
                    );
                    Ok((id, redrawn))
                }
                Err(err) => {
                    state
                        .control
                        .record_activity("accounts.swap_ip", "", false, &err);
                    // No usable next account (deleted between list and swap,
                    // concurrent wrap, single account): never report a
                    // success for a no-op swap.
                    Err(error_response(StatusCode::CONFLICT, "Conflict", err))
                }
            }
        }
        Err(err) => Err(server_error(format!("list accounts: {err}"))),
    }
}

async fn v1_swap_ip(State(state): State<AppState>) -> Response {
    match swap_ip_common(&state).await {
        Ok((id, rotated)) => {
            let mut body = json!({ "swapped": true, "active": id, "rotated": rotated });
            if let Some(egress) = state.pool.serving_egress() {
                if !egress.public_ip.is_empty() {
                    body["public_ip"] = json!(egress.public_ip);
                }
            }
            json_response(StatusCode::OK, &body)
        }
        Err(response) => response,
    }
}

/// Frozen panel alias from docs/CONTRACTS.md section 4.1.
async fn v1_ui_swap_ip(State(state): State<AppState>) -> Response {
    match swap_ip_common(&state).await {
        Ok(_) => json_response(StatusCode::OK, &json!({ "swapped": true })),
        Err(response) => response,
    }
}

async fn v1_accounts_delete(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    if id.is_empty() {
        return v1_error(PoolError::bad_request("id required"));
    }
    let Some(registry) = &state.accounts else {
        let message = format!("unknown account: {id}");
        state
            .control
            .record_activity("accounts.delete", format!("id={id}"), false, &message);
        return v1_error(PoolError::bad_request(message));
    };
    match registry.delete(&id) {
        Ok(()) => {
            state
                .control
                .record_activity("accounts.delete", format!("id={id}"), true, "");
            json_response(StatusCode::OK, &json!({ "deleted": id }))
        }
        Err(err) => {
            state
                .control
                .record_activity("accounts.delete", format!("id={id}"), false, &err);
            v1_error(PoolError::bad_request(err))
        }
    }
}

#[derive(Serialize)]
struct ServersBody {
    servers: Vec<ServerEndpoint>,
}

async fn v1_servers(State(state): State<AppState>) -> Response {
    let Some(scanner) = &state.scanner else {
        return json_response(
            StatusCode::OK,
            &ServersBody {
                servers: Vec::new(),
            },
        );
    };
    match scanner.list() {
        Ok(servers) => json_response(StatusCode::OK, &ServersBody { servers }),
        Err(err) => server_error(format!("list servers: {err}")),
    }
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct ScanReq {
    timeout_ms: i64,
    ipv4: Option<bool>,
}

async fn v1_scan(State(state): State<AppState>, body: Bytes) -> Response {
    scan_common(state, body, false).await
}

async fn v1_scan_deep(State(state): State<AppState>, body: Bytes) -> Response {
    scan_common(state, body, true).await
}

async fn scan_common(state: AppState, body: Bytes, deep: bool) -> Response {
    let req: ScanReq = match decode_optional(&body) {
        Ok(req) => req,
        Err(err) => return v1_error(err),
    };
    let timeout_ms = req.timeout_ms.clamp(0, 600_000);
    let ipv4 = req.ipv4.unwrap_or(true);
    let kind = if deep { "scan_deep" } else { "scan" };
    let Some(scanner) = state.scanner.clone() else {
        let job = state.control.failed_job(
            kind,
            "scan",
            format!(
                "endpoint scanning is unavailable: this build has no WARP endpoint scanner \
                 (timeout_ms={timeout_ms}, ipv4={ipv4})"
            ),
        );
        state.control.record_activity(
            "servers.scan",
            format!("deep={deep} timeout_ms={timeout_ms} ipv4={ipv4}"),
            false,
            &job.message,
        );
        return json_response(StatusCode::ACCEPTED, &json!({ "scan_id": job.id }));
    };
    let job = state.jobs.new_job(kind);
    let scan_id = job.id.clone();
    let spawn_id = scan_id.clone();
    let jobs = state.jobs.clone();
    let control = state.control.clone();
    tokio::task::spawn_blocking(move || {
        let progress_jobs = jobs.clone();
        let progress_id = spawn_id.clone();
        let progress: ProgressFn = Arc::new(move |pct, message| {
            progress_jobs.progress(&progress_id, pct, message.to_string());
        });
        let timeout = if timeout_ms == 0 {
            Duration::from_secs(60)
        } else {
            Duration::from_millis(timeout_ms as u64)
        };
        match scanner.scan(timeout, ipv4, deep, progress) {
            Ok(found) => {
                let message = format!("found {} endpoints", found.len());
                jobs.finish(&spawn_id, "done", &message);
                control.record_activity(
                    "servers.scan",
                    format!("deep={deep} timeout_ms={timeout_ms} ipv4={ipv4}"),
                    true,
                    "",
                );
            }
            Err(err) => {
                jobs.finish(&spawn_id, "failed", err.clone());
                control.record_activity(
                    "servers.scan",
                    format!("deep={deep} timeout_ms={timeout_ms} ipv4={ipv4}"),
                    false,
                    &err,
                );
            }
        }
    });
    json_response(StatusCode::ACCEPTED, &json!({ "scan_id": scan_id }))
}

async fn v1_job(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    if let Some(job) = state.jobs.get(&id) {
        return json_response(StatusCode::OK, &job);
    }
    match state.control.job(&id) {
        Some(job) => json_response(StatusCode::OK, &job),
        None => error_response(StatusCode::NOT_FOUND, "Not Found", "job not found"),
    }
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct NQuery {
    n: Option<i64>,
}

fn bounded_n(n: Option<i64>) -> usize {
    match n {
        // Contract 4.3: n=0 means "all retained" (the rings are capped).
        Some(value) if value <= 0 => usize::MAX,
        Some(value) => (value as usize).min(1000),
        None => 200,
    }
}

async fn v1_logs(State(state): State<AppState>, Query(query): Query<NQuery>) -> Response {
    json_response(
        StatusCode::OK,
        &json!({ "logs": state.control.logs(bounded_n(query.n)) }),
    )
}

async fn v1_activity(State(state): State<AppState>, Query(query): Query<NQuery>) -> Response {
    json_response(StatusCode::OK, &state.control.activity(bounded_n(query.n)))
}

#[derive(Serialize)]
struct ConnectionsBody {
    count: usize,
    connections: Vec<ConnView>,
}

async fn v1_connections(State(state): State<AppState>) -> Response {
    let connections = state
        .metrics
        .as_ref()
        .map(|metrics| metrics.snapshot().connections)
        .unwrap_or_default();
    json_response(
        StatusCode::OK,
        &ConnectionsBody {
            count: connections.len(),
            connections,
        },
    )
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct SelectServerReq {
    addr: String,
}

async fn v1_server_select(State(state): State<AppState>, body: Bytes) -> Response {
    let req: SelectServerReq = match decode_required(&body) {
        Ok(req) => req,
        Err(err) => return v1_error(err),
    };
    if req.addr.is_empty() {
        return v1_error(PoolError::bad_request("addr required"));
    }
    let Some(scanner) = &state.scanner else {
        let message = format!("unknown server: {}", req.addr);
        state.control.record_activity(
            "servers.select",
            format!("addr={}", req.addr),
            false,
            &message,
        );
        return v1_error(PoolError::bad_request(message));
    };
    match scanner.select(&req.addr) {
        Ok(()) => {
            state
                .control
                .record_activity("servers.select", format!("addr={}", req.addr), true, "");
            json_response(StatusCode::OK, &json!({ "selected": req.addr }))
        }
        Err(err) => {
            state.control.record_activity(
                "servers.select",
                format!("addr={}", req.addr),
                false,
                &err,
            );
            v1_error(PoolError::bad_request(err))
        }
    }
}

// ---------------------------------------------------------------------
// v1
// ---------------------------------------------------------------------

#[derive(Deserialize, Default)]
#[serde(default)]
struct PoolSetReq {
    enabled: bool,
    size: usize,
    strategy: String,
    countries: Vec<String>,
    /// Gateway recovery spare: resize in place without persisting the
    /// transient lane count into state.json / SQLite.
    temporary: bool,
}

async fn v1_pool_status(State(state): State<AppState>) -> Response {
    json_response(StatusCode::OK, &state.pool.status())
}

async fn v1_pool_set(State(state): State<AppState>, body: Bytes) -> Response {
    let req: PoolSetReq = match decode_optional(&body) {
        Ok(req) => req,
        Err(err) => return v1_error(err),
    };
    if !req.strategy.is_empty() && req.strategy != "round_robin" {
        return v1_error(PoolError::bad_request(format!(
            "unsupported strategy: {}",
            req.strategy
        )));
    }
    if !req.countries.is_empty() {
        return v1_error(PoolError::bad_request(
            "country pools are not supported by this build",
        ));
    }
    // The Go wire shape sends `{enabled:true,size:N}` for a resize, and the
    // Go PoolSet treats enabling an already-enabled pool as a conflict. That
    // made `set_size` unusable on a live pool (the arouter's recovery spare
    // got 409 "pool already enabled"), so growth is now an explicit resize:
    // when the pool is already enabled and a positive size is requested,
    // skip the toggle and resize in place.
    let already_enabled = state.pool.status().enabled;
    if !(already_enabled && req.enabled && req.size > 0) {
        if let Err(err) = state.pool.set_enabled(req.enabled) {
            state.control.record_activity(
                "pool.set",
                format!("enabled={} size={}", req.enabled, req.size),
                false,
                &err.message,
            );
            return v1_error(err);
        }
    }
    if req.size > 0 {
        let resized = if req.temporary {
            state.pool.set_size_temporary(req.size)
        } else {
            state.pool.set_size(req.size)
        };
        if let Err(err) = resized {
            state.control.record_activity(
                "pool.set",
                format!("enabled={} size={}", req.enabled, req.size),
                false,
                &err.message,
            );
            return v1_error(err);
        }
    }
    state.control.record_activity(
        "pool.set",
        format!("enabled={} size={}", req.enabled, req.size),
        true,
        "",
    );
    json_response(StatusCode::OK, &state.pool.status())
}

#[derive(Serialize)]
struct V1Acquire {
    proxy_url: String,
    public_ip: String,
    country: String,
    anycast: String,
    id: String,
    lease_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    account: Option<String>,
}

async fn v1_acquire(State(state): State<AppState>) -> Response {
    match state.pool.acquire() {
        Ok(lease) => json_response(
            StatusCode::OK,
            &V1Acquire {
                proxy_url: lease.proxy_url,
                public_ip: lease.public_ip,
                country: lease.country,
                anycast: lease.anycast.to_string(),
                id: lease.id,
                lease_id: lease.lease_id,
                account: lease.account,
            },
        ),
        Err(err) => v1_error(err),
    }
}

#[derive(Deserialize)]
struct ReleaseReq {
    lease_id: String,
}

async fn v1_release(State(state): State<AppState>, body: Bytes) -> Response {
    let req: ReleaseReq = match decode_required(&body) {
        Ok(req) => req,
        Err(err) => return v1_error(err),
    };
    if req.lease_id.is_empty() {
        return v1_error(PoolError::bad_request("lease_id required"));
    }
    match state.pool.release(&req.lease_id) {
        Ok(()) => json_response(StatusCode::OK, &json!({"released": true})),
        Err(err) => v1_error(err),
    }
}

#[derive(Deserialize, Default)]
struct RotateQuery {
    n: Option<usize>,
}

async fn v1_rotate(State(state): State<AppState>, Query(query): Query<RotateQuery>) -> Response {
    let requested = query.n.unwrap_or(5).clamp(1, 64);
    match state.pool.rotate(requested) {
        Ok(n) => {
            state
                .control
                .record_activity("pool.rotate", format!("respawned={n}"), true, "");
            json_response(
                StatusCode::OK,
                &json!({"rotated": n, "respawned": n, "requested": requested}),
            )
        }
        Err(err) => {
            state
                .control
                .record_activity("pool.rotate", "", false, &err.message);
            v1_error(err)
        }
    }
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct RedrawReq {
    slot: Option<i64>,
    port: Option<u16>,
    id: Option<String>,
}

async fn v1_redraw(State(state): State<AppState>, body: Bytes) -> Response {
    let req: RedrawReq = match decode_optional(&body) {
        Ok(req) => req,
        Err(err) => return v1_error(err),
    };
    let selector = RedrawSelector {
        slot: req.slot.filter(|slot| *slot >= 0).map(|slot| slot as usize),
        port: req.port.filter(|port| *port > 0),
        id: req.id.filter(|id| !id.is_empty()),
    };
    let pool = state.pool.clone();
    let result = match tokio::task::spawn_blocking(move || pool.redraw(selector)).await {
        Ok(result) => result,
        Err(err) => {
            state
                .control
                .record_activity("pool.redraw", "", false, &err.to_string());
            return json_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error": {"code": "JOIN_ERROR", "message": err.to_string()}}),
            );
        }
    };
    match result {
        Ok(res) => {
            let redrawn = !res.rolled_back
                && (res.state.eq_ignore_ascii_case("up") || res.state.trim().is_empty());
            let mut body = json!({
                "redrawn": redrawn,
                "rolled_back": res.rolled_back,
                "slot": res.slot,
                "id": res.id,
                "http_addr": res.http_addr,
                "state": res.state,
            });
            if let Some(error) = res.error.as_ref() {
                body["error"] = json!(error);
            }
            if !res.public_ip.is_empty() {
                body["public_ip"] = json!(res.public_ip);
            }
            if res.replacement {
                body["replacement"] = json!(true);
                body["replaced_id"] = json!(res.replaced_id);
            }
            state.control.record_activity(
                "pool.redraw",
                format!(
                    "slot={} id={} state={}{}",
                    res.slot,
                    res.id,
                    res.state,
                    if res.replacement {
                        format!(" replacement_of={}", res.replaced_id)
                    } else {
                        String::new()
                    }
                ),
                true,
                "",
            );
            json_response(StatusCode::OK, &body)
        }
        Err(err) => {
            state
                .control
                .record_activity("pool.redraw", "", false, &err.message);
            v1_error(err)
        }
    }
}

async fn v1_retunnel(State(state): State<AppState>) -> Response {
    match state.pool.retunnel() {
        Ok(n) => {
            state
                .control
                .record_activity("pool.retunnel", format!("respawned={n}"), true, "");
            json_response(StatusCode::OK, &json!({"retunneled": true, "respawned": n}))
        }
        Err(err) => {
            state
                .control
                .record_activity("pool.retunnel", "", false, &err.message);
            v1_error(err)
        }
    }
}

async fn v1_stats(State(state): State<AppState>) -> Response {
    json_response(StatusCode::OK, &stats_value(&state))
}

/// `PoolStats` with the live front fields the daemon can honestly report.
/// `/stats` also carries the Go `lanes` slot->account map the live
/// account-autorefresh consumer reads.
fn stats_value(state: &AppState) -> Value {
    let mut value = serde_json::to_value(state.pool.stats()).unwrap_or_else(|_| json!({}));
    value["lanes"] = serde_json::to_value(state.pool.lane_details()).unwrap_or(Value::Null);
    if let Some(metrics) = &state.metrics {
        let snap = metrics.snapshot();
        if snap.running {
            value["front_http"] = json!(format!("http://{}", snap.http_addr));
            value["front_socks"] = json!(snap.socks_addr);
        }
    }
    value
}

async fn v1_pool_health(State(state): State<AppState>) -> Response {
    json_response(StatusCode::OK, &health_value(&state))
}

/// `PoolHealth` with the live front health block when a front exists.
fn health_value(state: &AppState) -> Value {
    let mut value = serde_json::to_value(state.pool.health()).unwrap_or_else(|_| json!({}));
    if let Some(metrics) = &state.metrics {
        if metrics.snapshot().running {
            value["front"] = serde_json::to_value(metrics.health()).unwrap_or(Value::Null);
        }
    }
    value
}

// ---------------------------------------------------------------------
// v2
// ---------------------------------------------------------------------

async fn v2_snapshot(State(state): State<AppState>) -> Response {
    json_response(StatusCode::OK, &state.pool.snapshot())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct V2AcquireReq {
    #[serde(default)]
    n: i64,
    #[serde(default)]
    country: String,
    #[serde(default)]
    affinity: String,
    #[serde(default)]
    ttl_s: i64,
    #[serde(default)]
    owner: String,
    /// Gateway's proven serving lanes. When non-empty, only these may be
    /// leased; this keeps client turns off cold lanes while recovery probes.
    #[serde(default)]
    preferred: Vec<String>,
    /// Lanes the caller is actively recovering or has parked.
    #[serde(default)]
    excluded: Vec<String>,
    /// Probe-only lease: allows lanes withheld by a gate 429 verdict so the
    /// background replenisher can re-test them. Never used for client turns.
    #[serde(default)]
    probe: bool,
}

async fn v2_acquire(State(state): State<AppState>, body: Bytes) -> Response {
    let req: V2AcquireReq = match decode_required(&body) {
        Ok(req) => req,
        Err(err) => return v2_error(err),
    };
    if !req.country.is_empty() {
        return error_response(
            StatusCode::CONFLICT,
            "COUNTRY_UNSUPPORTED",
            "per-lease country selection is not supported by this pool build",
        );
    }
    let n = req.n.clamp(1, 16) as usize;
    let ttl_s = if req.ttl_s <= 0 { 0 } else { req.ttl_s as u64 };
    let acquired = if req.probe {
        state.pool.acquire_leases_for_probe(
            n,
            ttl_s,
            (!req.affinity.is_empty()).then_some(req.affinity),
            (!req.owner.is_empty()).then_some(req.owner),
            &req.preferred,
            &req.excluded,
        )
    } else {
        state.pool.acquire_leases_preferred(
            n,
            ttl_s,
            (!req.affinity.is_empty()).then_some(req.affinity),
            (!req.owner.is_empty()).then_some(req.owner),
            &req.preferred,
            &req.excluded,
        )
    };
    match acquired {
        Ok(leases) => json_response(
            StatusCode::OK,
            &json!({"epoch": state.pool.epoch(), "leases": leases}),
        ),
        Err(err) => v2_error(err),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct V2HeartbeatReq {
    lease_ids: Vec<String>,
    #[serde(default)]
    ttl_s: i64,
}

async fn v2_heartbeat(State(state): State<AppState>, body: Bytes) -> Response {
    let req: V2HeartbeatReq = match decode_required(&body) {
        Ok(req) => req,
        Err(err) => return v2_error(err),
    };
    if req.lease_ids.is_empty() {
        return error_response(
            StatusCode::BAD_REQUEST,
            "BAD_REQUEST",
            "lease_ids is required",
        );
    }
    let ttl_s = if req.ttl_s <= 0 { 0 } else { req.ttl_s as u64 };
    match state.pool.heartbeat(&req.lease_ids, ttl_s) {
        Ok((extended, unknown, epoch)) => json_response(
            StatusCode::OK,
            &json!({"epoch": epoch, "extended": extended, "unknown": unknown}),
        ),
        Err(err) => v2_error(err),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct V2ReleaseReq {
    lease_ids: Vec<String>,
}

async fn v2_release(State(state): State<AppState>, body: Bytes) -> Response {
    let req: V2ReleaseReq = match decode_required(&body) {
        Ok(req) => req,
        Err(err) => return v2_error(err),
    };
    if req.lease_ids.is_empty() {
        return error_response(
            StatusCode::BAD_REQUEST,
            "BAD_REQUEST",
            "lease_ids is required",
        );
    }
    match state.pool.release_leases(&req.lease_ids) {
        Ok((released, unknown)) => json_response(
            StatusCode::OK,
            &json!({"epoch": state.pool.epoch(), "released": released, "unknown": unknown}),
        ),
        Err(err) => v2_error(err),
    }
}

async fn v2_leases(State(state): State<AppState>) -> Response {
    match state.pool.live_leases() {
        Ok((leases, epoch)) => {
            json_response(StatusCode::OK, &json!({"epoch": epoch, "leases": leases}))
        }
        Err(err) => v2_error(err),
    }
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct V2RotateReq {
    keep_leases: bool,
}

async fn v2_rotate(State(state): State<AppState>, body: Bytes) -> Response {
    let req: V2RotateReq = match decode_optional(&body) {
        Ok(req) => req,
        Err(err) => return v2_error(err),
    };
    match state.pool.rotate(5) {
        Ok(n) => json_response(
            StatusCode::OK,
            &json!({
                "rotated": true,
                "respawned": n,
                "epoch": state.pool.epoch(),
                "keep_leases": req.keep_leases,
            }),
        ),
        Err(err) => v2_error(err),
    }
}

#[derive(Deserialize, Default)]
struct EventsQuery {
    since: Option<u64>,
}

async fn v2_events(State(state): State<AppState>, Query(query): Query<EventsQuery>) -> Response {
    if !state.pool.enabled() {
        return v2_error(PoolError::disabled());
    }
    let since = query.since.unwrap_or(0);
    let deadline = tokio::time::Instant::now() + EVENT_LONG_POLL;
    loop {
        let events = state.pool.events_since(since);
        if !events.is_empty() || tokio::time::Instant::now() >= deadline {
            return json_response(
                StatusCode::OK,
                &json!({
                    "events": events,
                    "last_seq": state.pool.events_last_seq(),
                    "epoch": state.pool.epoch(),
                }),
            );
        }
        tokio::time::sleep(EVENT_POLL_SLICE).await;
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct V2MarkReq {
    lane_id: String,
    #[serde(default)]
    mark: String,
    #[serde(default)]
    public_ip: String,
    #[serde(default)]
    retry_after_s: u64,
    #[serde(default)]
    message: String,
}

async fn v2_mark(State(state): State<AppState>, body: Bytes) -> Response {
    let req: V2MarkReq = match decode_required(&body) {
        Ok(req) => req,
        Err(err) => return v2_error(err),
    };
    if req.lane_id.is_empty() {
        return error_response(
            StatusCode::BAD_REQUEST,
            "BAD_REQUEST",
            "lane_id is required",
        );
    }
    let result = match req.mark.as_str() {
        "ok" | "" => state.pool.mark_ok(
            &req.lane_id,
            ProbeInfo {
                public_ip: (!req.public_ip.is_empty()).then_some(req.public_ip),
                ..Default::default()
            },
        ),
        "429" => state.pool.mark_429(&req.lane_id, req.retry_after_s),
        // Gate verdicts are separate from transport health: a 429 removes the
        // lane from normal acquire, and only a shaped probe 200 restores it.
        "gate_429" => state.pool.mark_gate_refused(&req.lane_id),
        "gate_ok" => state.pool.mark_gate_ok(&req.lane_id, &req.public_ip),
        "error" | "down" => state.pool.mark_failure(
            &req.lane_id,
            if req.message.is_empty() {
                "lane marked down".to_string()
            } else {
                req.message
            },
        ),
        other => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "BAD_REQUEST",
                format!("unknown mark: {other}"),
            )
        }
    };
    match result {
        Ok(()) => json_response(
            StatusCode::OK,
            &json!({"ok": true, "lane_id": req.lane_id, "epoch": state.pool.epoch()}),
        ),
        Err(err) => v2_error(err),
    }
}

// ---------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------

fn decode_required<T: for<'de> Deserialize<'de>>(body: &Bytes) -> Result<T, PoolError> {
    if body.is_empty() {
        return Err(PoolError::bad_request("empty JSON body"));
    }
    serde_json::from_slice(body).map_err(|err| PoolError::bad_request(err.to_string()))
}

fn decode_optional<T: for<'de> Deserialize<'de> + Default>(body: &Bytes) -> Result<T, PoolError> {
    if body.is_empty() || body.iter().all(u8::is_ascii_whitespace) {
        return Ok(T::default());
    }
    serde_json::from_slice(body).map_err(|err| PoolError::bad_request(err.to_string()))
}

fn v1_error(err: PoolError) -> Response {
    let status = match err.kind {
        PoolErrorKind::PoolDisabled
        | PoolErrorKind::NoHealthy
        | PoolErrorKind::UnknownLease
        | PoolErrorKind::Busy
        | PoolErrorKind::StaticLane => StatusCode::CONFLICT,
        // Go v1 service errors all answer 409 (writeErr + StatusConflict),
        // including a redraw selector that names no slot.
        PoolErrorKind::BadRequest => StatusCode::BAD_REQUEST,
        PoolErrorKind::NotFound | PoolErrorKind::MethodNotAllowed => StatusCode::CONFLICT,
    };
    let code = status.canonical_reason().unwrap_or("Error");
    error_response(status, code, err.message)
}

fn v2_error(err: PoolError) -> Response {
    let (status, code) = match err.kind {
        PoolErrorKind::PoolDisabled => (StatusCode::CONFLICT, "POOL_NOT_ENABLED"),
        PoolErrorKind::NoHealthy => (StatusCode::CONFLICT, "NO_HEALTHY_BACKEND"),
        PoolErrorKind::UnknownLease => (StatusCode::CONFLICT, "UNKNOWN_LEASE"),
        // Contract 2.3: rotate/redraw contention is reported as
        // POOL_NOT_ENABLED with the Go message text.
        PoolErrorKind::Busy => (StatusCode::CONFLICT, "POOL_NOT_ENABLED"),
        PoolErrorKind::BadRequest => (StatusCode::BAD_REQUEST, "BAD_REQUEST"),
        PoolErrorKind::NotFound => (StatusCode::NOT_FOUND, "NOT_FOUND"),
        PoolErrorKind::StaticLane => (StatusCode::CONFLICT, "STATIC_LANE"),
        PoolErrorKind::MethodNotAllowed => (StatusCode::METHOD_NOT_ALLOWED, "METHOD_NOT_ALLOWED"),
    };
    error_response(status, code, err.message)
}

fn error_response(status: StatusCode, code: &str, message: impl Into<String>) -> Response {
    json_response(
        status,
        &json!({"error": {"code": code, "message": message.into()}}),
    )
}

fn json_response<T: Serialize>(status: StatusCode, value: &T) -> Response {
    let bytes = serde_json::to_vec(value).unwrap_or_else(|_| {
        b"{\"error\":{\"code\":\"Internal\",\"message\":\"encode failed\"}}".to_vec()
    });
    (status, [(header::CONTENT_TYPE, "application/json")], bytes).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::driver::{LaneDriver, LaneRuntime, MockDriver, ProbeInfo};
    use crate::lane::LaneSeed;
    use crate::manager::{LaneTemplate, PoolOptions};
    use axum::body::Body;
    use axum::http::Request as HttpRequest;
    use http_body_util::BodyExt;
    use std::sync::atomic::{AtomicU64 as TestAtomicU64, AtomicUsize as TestAtomicUsize};
    use tower::ServiceExt;

    fn test_app() -> (Router, Arc<PoolManager>) {
        let options = PoolOptions {
            enabled: true,
            size: 4,
            rotate_stagger_ms: 0,
            template: Some(LaneTemplate {
                id_prefix: "lane-".into(),
                base_socks: 28000,
                base_http: 28050,
            }),
            ..PoolOptions::default()
        };
        let manager = PoolManager::new(options, Arc::new(MockDriver::new()));
        manager.start();
        (router(manager.clone(), "test-token"), manager)
    }

    fn test_app_with_metrics() -> (Router, Arc<PoolManager>, Arc<ProxyMetrics>) {
        let options = PoolOptions {
            enabled: true,
            size: 4,
            rotate_stagger_ms: 0,
            template: Some(LaneTemplate {
                id_prefix: "lane-".into(),
                base_socks: 28000,
                base_http: 28050,
            }),
            ..PoolOptions::default()
        };
        let manager = PoolManager::new(options, Arc::new(MockDriver::new()));
        manager.start();
        let metrics = Arc::new(ProxyMetrics::new());
        metrics.mark_running("127.0.0.1:28000", "127.0.0.1:28001");
        let app = router_with(
            manager.clone(),
            "test-token",
            Arc::new(Control::new()),
            Some(metrics.clone()),
        );
        (app, manager, metrics)
    }

    async fn call(
        app: &Router,
        method: &str,
        uri: &str,
        token: Option<&str>,
        body: Option<&str>,
    ) -> (StatusCode, serde_json::Value) {
        let mut builder = HttpRequest::builder().method(method).uri(uri);
        if let Some(token) = token {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        let body = match body {
            Some(body) => {
                builder = builder.header(header::CONTENT_TYPE, "application/json");
                Body::from(body.to_string())
            }
            None => Body::empty(),
        };
        let response = app
            .clone()
            .oneshot(builder.body(body).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let value = if bytes.is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap()
        };
        (status, value)
    }

    #[tokio::test]
    async fn health_shapes_match_contract() {
        let (app, _) = test_app();
        let (status, body) = call(&app, "GET", "/api/v1/health", None, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["ok"], true);
        assert!(body["version"].is_string());
        assert!(body.get("driver").is_none());
        let (status, z) = call(&app, "GET", "/healthz", None, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(z["ok"], true);
        assert_eq!(z["proxy_active"], false);
        assert_eq!(z["proxy_requests"], 0);
        assert_eq!(z["proxy_failures"], 0);
        assert_eq!(z["proxy_rejected"], 0);
    }

    #[tokio::test]
    async fn oversized_body_is_structured_413() {
        let (app, _) = test_app();
        let req = HttpRequest::builder()
            .method("POST")
            .uri("/api/v2/pool/acquire")
            .header(header::AUTHORIZATION, "Bearer test-token")
            .header(header::CONTENT_LENGTH, (MAX_BODY_BYTES + 1).to_string())
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(req).await.unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["code"], "PAYLOAD_TOO_LARGE");
    }

    #[tokio::test]
    async fn unknown_route_and_method_are_json() {
        let (app, _) = test_app();
        let (status, body) = call(&app, "GET", "/nope", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"]["code"], "Not Found");
        let (status, body) = call(&app, "POST", "/health", None, None).await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(body["error"]["code"], "Method Not Allowed");
    }

    #[tokio::test]
    async fn v2_busy_maps_to_pool_not_enabled() {
        let response = v2_error(PoolError::new(
            PoolErrorKind::Busy,
            "pool busy: a rotate or redraw is already running",
        ));
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["code"], "POOL_NOT_ENABLED");
    }

    #[tokio::test]
    async fn v2_negative_n_and_ttl_clamp() {
        let (app, _) = test_app();
        let (status, body) = call(
            &app,
            "POST",
            "/api/v2/pool/acquire",
            Some("test-token"),
            Some("{\"n\":-3,\"ttl_s\":-10}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let leases = body["leases"].as_array().unwrap();
        assert_eq!(leases.len(), 1);
        let acquired = leases[0]["acquired_at"].as_i64().unwrap();
        let expires = leases[0]["expires_at"].as_i64().unwrap();
        let ttl = expires - acquired;
        assert!((299..=300).contains(&ttl), "default TTL, got {ttl}");
    }

    #[tokio::test]
    async fn health_is_open_and_api_requires_bearer() {
        let (app, _) = test_app();
        let (status, body) = call(&app, "GET", "/health", None, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["ok"], true);

        let (status, _) = call(&app, "GET", "/api/v1/pool", None, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let (status, body) = call(&app, "GET", "/api/v1/pool", Some("wrong"), None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(body["error"]["message"], "invalid token");
    }

    #[tokio::test]
    async fn v1_acquire_release_and_pool() {
        let (app, _) = test_app();
        let (status, pool) = call(&app, "GET", "/api/v1/pool", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(pool["size"], 4);
        assert_eq!(pool["backends"].as_array().unwrap().len(), 4);
        let keys: Vec<&String> = pool.as_object().unwrap().keys().collect();
        assert_eq!(keys.len(), 4, "v1 PoolStatus is four keys: {keys:?}");
        assert!(keys.iter().any(|key| key.as_str() == "enabled"));
        assert!(keys.iter().any(|key| key.as_str() == "state"));
        assert!(keys.iter().any(|key| key.as_str() == "size"));
        assert!(keys.iter().any(|key| key.as_str() == "backends"));
        let backend = &pool["backends"][0];
        for extra in ["up_at", "requests", "errors"] {
            assert!(
                backend.get(extra).is_none(),
                "v1 Backend carries no {extra}: {backend}"
            );
        }
        assert!(backend["id"].is_string());
        assert!(backend["state"].is_string());

        let (status, lease) = call(
            &app,
            "POST",
            "/api/v1/pool/acquire",
            Some("test-token"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let lease_id = lease["lease_id"].as_str().unwrap().to_string();
        assert!(lease["proxy_url"].as_str().unwrap().starts_with("http://"));
        assert!(!lease["public_ip"].as_str().unwrap().is_empty());

        let (status, released) = call(
            &app,
            "POST",
            "/api/v1/pool/release",
            Some("test-token"),
            Some(&format!("{{\"lease_id\":\"{lease_id}\"}}")),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(released["released"], true);
    }

    #[tokio::test]
    async fn v1_bad_json_is_400_not_500() {
        let (app, _) = test_app();
        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/pool/release",
            Some("test-token"),
            Some("{"),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"]["code"], "Bad Request");
    }

    #[tokio::test]
    async fn v2_snapshot_leases_and_rotate() {
        let (app, _) = test_app();
        let (status, snap) = call(
            &app,
            "GET",
            "/api/v2/pool/snapshot",
            Some("test-token"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(snap["lanes"].as_array().unwrap().len(), 4);
        assert_eq!(snap["up"], 4);
        let epoch = snap["epoch"].as_u64().unwrap();

        let (status, acquired) = call(
            &app,
            "POST",
            "/api/v2/pool/acquire",
            Some("test-token"),
            Some("{\"n\":2,\"ttl_s\":30}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(acquired["epoch"], epoch);
        let leases = acquired["leases"].as_array().unwrap();
        assert_eq!(leases.len(), 2);
        let ids: Vec<String> = leases
            .iter()
            .map(|l| l["lease_id"].as_str().unwrap().to_string())
            .collect();

        let (status, live) =
            call(&app, "GET", "/api/v2/pool/leases", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(live["leases"].as_array().unwrap().len(), 2);

        let (status, rotated) = call(
            &app,
            "POST",
            "/api/v2/pool/rotate",
            Some("test-token"),
            Some("{\"keep_leases\":true}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(rotated["rotated"], true);
        assert!(rotated["rotated"].is_boolean());
        assert!(rotated["respawned"].as_u64().unwrap() >= 1);
        assert!(rotated["epoch"].as_u64().unwrap() > epoch);

        let body = format!("{{\"lease_ids\":[\"{}\"]}}", ids[0]);
        let (status, released) = call(
            &app,
            "POST",
            "/api/v2/pool/release",
            Some("test-token"),
            Some(&body),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(released["released"].as_array().unwrap().len(), 1);
    }

    /// Gate verdicts are not transport health: `gate_429` must remove the
    /// lane from user leases until `gate_ok` admits it again.
    #[tokio::test]
    async fn v2_gate_marks_park_and_admit_a_lane() {
        let (app, _) = test_app();
        let (_, snap) = call(
            &app,
            "GET",
            "/api/v2/pool/snapshot",
            Some("test-token"),
            None,
        )
        .await;
        let lane_id = snap["lanes"][0]["id"].as_str().unwrap().to_string();

        let (status, marked) = call(
            &app,
            "POST",
            "/api/v2/pool/mark",
            Some("test-token"),
            Some(&format!("{{\"lane_id\":\"{lane_id}\",\"mark\":\"gate_429\"}}")),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(marked["ok"], true);

        let mut leased = Vec::new();
        for _ in 0..8 {
            let (status, acquired) = call(
                &app,
                "POST",
                "/api/v2/pool/acquire",
                Some("test-token"),
                Some("{\"n\":1,\"ttl_s\":30}"),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            let lease = &acquired["leases"][0];
            assert_ne!(
                lease["backend_id"].as_str().unwrap(),
                lane_id,
                "gate-refused lane was leased to a user turn"
            );
            leased.push(lease["lease_id"].as_str().unwrap().to_string());
        }
        let body = format!("{{\"lease_ids\":{leased:?}}}");
        let (status, _) = call(
            &app,
            "POST",
            "/api/v2/pool/release",
            Some("test-token"),
            Some(&body),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, marked) = call(
            &app,
            "POST",
            "/api/v2/pool/mark",
            Some("test-token"),
            Some(&format!(
                "{{\"lane_id\":\"{lane_id}\",\"mark\":\"gate_ok\",\"public_ip\":\"\"}}"
            )),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(marked["ok"], true);

        let mut seen = false;
        for _ in 0..8 {
            let (_, acquired) = call(
                &app,
                "POST",
                "/api/v2/pool/acquire",
                Some("test-token"),
                Some("{\"n\":1,\"ttl_s\":30}"),
            )
            .await;
            let lease = &acquired["leases"][0];
            if lease["backend_id"].as_str() == Some(lane_id.as_str()) {
                seen = true;
            }
            let body = format!(
                "{{\"lease_ids\":[\"{}\"]}}",
                lease["lease_id"].as_str().unwrap()
            );
            let _ = call(
                &app,
                "POST",
                "/api/v2/pool/release",
                Some("test-token"),
                Some(&body),
            )
            .await;
        }
        assert!(seen, "gate_ok must return the lane to the lease set");
    }

    /// Go wire shape: `rotated` is boolean true, `respawned` is the count.
    /// A numeric `rotated` makes a Go client's boolean check see a non-bool.
    #[tokio::test]
    async fn v2_rotate_reports_the_go_boolean_shape() {
        let (app, manager) = test_app();
        let epoch = manager.epoch();
        let (status, rotated) = call(
            &app,
            "POST",
            "/api/v2/pool/rotate",
            Some("test-token"),
            Some("{\"keep_leases\":true}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(rotated["rotated"], true);
        assert!(rotated["rotated"].is_boolean());
        assert!(rotated["respawned"].as_u64().unwrap() >= 1);
        assert!(rotated["epoch"].as_u64().unwrap() > epoch);
        assert_eq!(rotated["keep_leases"], true);
    }

    #[tokio::test]
    async fn v2_events_returns_samples() {
        let (app, manager) = test_app();
        // First sample records the baseline; events are edges from there.
        manager.sample_events();
        manager.mark_429("lane-0", 5).unwrap();
        manager.sample_events();
        let (status, events) = call(
            &app,
            "GET",
            "/api/v2/pool/events?since=0",
            Some("test-token"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(!events["events"].as_array().unwrap().is_empty());
        assert!(events["last_seq"].as_u64().unwrap() >= 1);
    }

    #[tokio::test]
    async fn v1_enabling_an_enabled_pool_without_size_is_conflict() {
        let (app, _) = test_app();
        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/pool",
            Some("test-token"),
            Some("{\"enabled\":true}"),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"]["message"], "pool already enabled");
    }

    #[tokio::test]
    async fn v1_resize_while_enabled_succeeds() {
        let (app, manager) = test_app();
        let before = manager.status().size;
        let target = before + 2;
        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/pool",
            Some("test-token"),
            Some(&format!("{{\"enabled\":true,\"size\":{target}}}")),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["size"].as_u64().unwrap() as usize, target);
        assert_eq!(manager.status().size, target);
    }

    #[tokio::test]
    async fn v1_redraw_unknown_selector_is_conflict() {
        let (app, _) = test_app();
        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/pool/redraw",
            Some("test-token"),
            Some("{\"id\":\"nope\"}"),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"]["code"], "Conflict");
    }

    #[tokio::test]
    async fn v1_redraw_one_lane_replaces_only_that_address_and_keeps_size() {
        let (app, manager) = test_app();
        let before = manager.snapshot().lanes;
        assert_eq!(before.len(), 4);
        let target = before[1].id.clone();
        let old_ip = before[1].public_ip.clone();
        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/pool/redraw",
            Some("test-token"),
            Some(&format!("{{\"id\":\"{target}\"}}")),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["redrawn"], true);
        assert_eq!(body["slot"], 1);
        assert_eq!(body["id"], target);
        assert!(
            !body["public_ip"].as_str().unwrap_or("").is_empty(),
            "the answer must name the fresh address: {body}"
        );

        let after = manager.snapshot();
        assert_eq!(
            after.lanes.len(),
            before.len(),
            "redraw must not resize the pool"
        );
        assert_eq!(after.up, 4, "the redrawn lane must come back up");
        let fresh = after.lanes.iter().find(|lane| lane.id == target).unwrap();
        assert_ne!(fresh.public_ip, old_ip, "the old address must be gone");
        for lane in after.lanes.iter().filter(|lane| lane.id != target) {
            let prior = before.iter().find(|old| old.id == lane.id).unwrap();
            assert_eq!(
                lane.public_ip, prior.public_ip,
                "lane {} must not be touched",
                lane.id
            );
        }
    }

    #[tokio::test]
    async fn v1_release_unknown_is_conflict_like_go() {
        let (app, _) = test_app();
        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/pool/release",
            Some("test-token"),
            Some("{\"lease_id\":\"does-not-exist\"}"),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap()
                .contains("unknown lease"),
            "{body}"
        );
    }

    #[tokio::test]
    async fn v1_acquire_without_a_healthy_lane_is_conflict_not_an_invented_lane() {
        let (app, manager) = test_app();
        for lane in manager.snapshot().lanes {
            manager.mark_429(&lane.id, 3600).unwrap();
        }
        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/pool/acquire",
            Some("test-token"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("no healthy"),
            "{body}"
        );
    }

    #[tokio::test]
    async fn v1_redraw_refuses_a_static_lane() {
        let options = PoolOptions {
            enabled: true,
            size: 1,
            rotate_stagger_ms: 0,
            seeds: vec![LaneSeed::static_lane(
                "static-a",
                "127.0.0.1:28000",
                "127.0.0.1:28050",
                None,
                None,
            )],
            template: Some(LaneTemplate {
                id_prefix: "lane-".into(),
                base_socks: 28010,
                base_http: 28060,
            }),
            ..PoolOptions::default()
        };
        let manager = PoolManager::new(options, Arc::new(MockDriver::new()));
        manager.start();
        let app = router(manager.clone(), "test-token");
        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/pool/redraw",
            Some("test-token"),
            Some("{\"id\":\"static-a\"}"),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("static backend"),
            "{body}"
        );
        let snap = manager.snapshot();
        assert_eq!(snap.lanes.len(), 2, "redraw must not drop a lane");
        assert!(
            snap.lanes.iter().any(|lane| lane.id == "static-a"),
            "the static lane must remain in the pool"
        );
    }

    #[tokio::test]
    async fn v1_control_surfaces_are_honest_and_shaped() {
        let (app, _) = test_app();

        let (status, status_body) =
            call(&app, "GET", "/api/v1/status", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(status_body["pool_enabled"], true);
        assert_eq!(status_body["pool_size"], 4);
        assert_eq!(status_body["pool_active"], 4);
        assert_eq!(status_body["mode"], "proxy");
        assert_eq!(status_body["proxy_requests"], 0);
        assert!(status_body["pool_backends"].is_array());
        assert!(status_body["egress_semantics"]
            .as_str()
            .unwrap()
            .contains("Cloudflare"));

        let (status, accounts) =
            call(&app, "GET", "/api/v1/accounts", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(accounts["accounts"].as_array().unwrap().is_empty());
        assert_eq!(accounts["active"], "");

        let (status, created) = call(
            &app,
            "POST",
            "/api/v1/accounts",
            Some("test-token"),
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let job_id = created["job_id"].as_str().unwrap().to_string();
        let (status, job) = call(
            &app,
            "GET",
            &format!("/api/v1/jobs/{job_id}"),
            Some("test-token"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(job["state"], "failed");
        assert!(job["message"].as_str().unwrap().contains("WARP"));

        let (status, scan) = call(
            &app,
            "POST",
            "/api/v1/servers/scan",
            Some("test-token"),
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let scan_id = scan["scan_id"].as_str().unwrap().to_string();
        let (status, job) = call(
            &app,
            "GET",
            &format!("/api/v1/jobs/{scan_id}"),
            Some("test-token"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(job["state"], "failed");

        let (status, servers) =
            call(&app, "GET", "/api/v1/servers", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(servers["servers"].as_array().unwrap().is_empty());

        let (status, logs) = call(&app, "GET", "/api/v1/logs?n=10", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(logs["logs"].is_array());

        let (status, activity) =
            call(&app, "GET", "/api/v1/activity", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(activity.is_array());

        let (status, connections) =
            call(&app, "GET", "/api/v1/connections", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(connections["count"], 0);
        assert!(connections["connections"].as_array().unwrap().is_empty());

        let (status, _) = call(
            &app,
            "PUT",
            "/api/v1/server",
            Some("test-token"),
            Some("{\"addr\":\"162.159.192.1:2408\"}"),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, _) = call(
            &app,
            "PUT",
            "/api/v1/accounts/active",
            Some("test-token"),
            Some("{\"id\":\"missing\"}"),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, manual) = call(
            &app,
            "PUT",
            "/api/v1/accounts/rotate",
            Some("test-token"),
            Some("{\"mode\":\"manual\"}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(manual["mode"], "manual");

        let (status, _) = call(
            &app,
            "DELETE",
            "/api/v1/accounts/missing",
            Some("test-token"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, body) = call(&app, "GET", "/api/v1/jobs/nope", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"]["code"], "Not Found");
    }

    #[tokio::test]
    async fn activity_records_pool_operations() {
        let (app, _) = test_app();
        let (status, _) = call(
            &app,
            "POST",
            "/api/v1/pool/rotate",
            Some("test-token"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, activity) =
            call(&app, "GET", "/api/v1/activity", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        let entries = activity.as_array().unwrap();
        assert!(entries
            .iter()
            .any(|entry| entry["action"] == "pool.rotate" && entry["ok"] == true));
    }

    #[tokio::test]
    async fn proxy_metrics_reach_healthz_status_stats_and_pool_health() {
        let (app, _, metrics) = test_app_with_metrics();
        metrics.record_request();
        metrics.record_request();
        metrics.record_failure();
        metrics.record_rejected();

        let (status, healthz) = call(&app, "GET", "/healthz", None, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(healthz["proxy_active"], true);
        assert_eq!(healthz["proxy_requests"], 2);
        assert_eq!(healthz["proxy_failures"], 1);
        assert_eq!(healthz["proxy_rejected"], 1);

        let (status, status_body) =
            call(&app, "GET", "/api/v1/status", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(status_body["http_addr"], "127.0.0.1:28000");
        assert_eq!(status_body["socks_addr"], "127.0.0.1:28001");
        assert_eq!(status_body["proxy_requests"], 2);
        assert_eq!(status_body["proxy_failures"], 1);
        assert_eq!(status_body["proxy_rejected"], 1);

        let (status, stats) =
            call(&app, "GET", "/api/v1/pool/stats", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(stats["front_http"], "http://127.0.0.1:28000");
        assert_eq!(stats["front_socks"], "127.0.0.1:28001");

        let (status, pool_health) =
            call(&app, "GET", "/api/v1/pool/health", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(pool_health["front"]["requests"], 2);
        assert_eq!(pool_health["front"]["failures"], 1);
        assert_eq!(pool_health["front"]["rejected"], 1);
    }

    #[tokio::test]
    async fn v2_disabled_pool_is_structured_409() {
        let (app, manager) = test_app();
        manager.set_enabled(false).unwrap();
        let (status, body) = call(
            &app,
            "POST",
            "/api/v2/pool/acquire",
            Some("test-token"),
            Some("{\"n\":1}"),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"]["code"], "POOL_NOT_ENABLED");
    }

    #[derive(Default)]
    struct CountingDriver {
        starts: TestAtomicUsize,
        stops: TestAtomicUsize,
        seq: TestAtomicU64,
    }

    impl CountingDriver {
        fn mint(&self, slot: usize) -> String {
            let n = self.seq.fetch_add(1, Ordering::SeqCst);
            format!("2a09:bac:{n:x}::{slot:x}")
        }
    }

    impl LaneDriver for CountingDriver {
        fn name(&self) -> &'static str {
            "counting"
        }

        fn start(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
            self.starts.fetch_add(1, Ordering::SeqCst);
            Ok(ProbeInfo {
                public_ip: Some(self.mint(lane.slot)),
                colo: Some("MOCK".into()),
                country: Some("MD".into()),
                endpoint: Some(format!("mock:{}", lane.slot)),
            })
        }

        fn probe(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
            Ok(ProbeInfo {
                public_ip: Some(self.mint(lane.slot)),
                colo: Some("MOCK".into()),
                country: Some("MD".into()),
                endpoint: Some(format!("mock:{}", lane.slot)),
            })
        }

        fn stop(&self, _lane: &LaneRuntime) {
            self.stops.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct FakeRegistry {
        accounts: Mutex<Vec<AccountView>>,
        active: Mutex<String>,
        rotate: Mutex<(String, i64)>,
        /// Simulates a registry whose next-account pick loops back to the
        /// currently active id (the swap must not report success).
        stuck: Mutex<bool>,
    }

    impl FakeRegistry {
        fn new() -> Self {
            Self::with_ids(&["acct-1"])
        }

        fn with_ids(ids: &[&str]) -> Self {
            Self {
                accounts: Mutex::new(
                    ids.iter()
                        .map(|id| AccountView {
                            id: (*id).into(),
                            created_at: "2026-12-11T00:00:00Z".into(),
                            virtual_ip: "172.16.0.2".into(),
                            active: false,
                        })
                        .collect(),
                ),
                active: Mutex::new(String::new()),
                rotate: Mutex::new(("manual".into(), 0)),
                stuck: Mutex::new(false),
            }
        }
    }

    impl AccountRegistry for FakeRegistry {
        fn list(&self) -> Result<Vec<AccountView>, String> {
            let active = self.active();
            Ok(self
                .accounts
                .lock()
                .unwrap()
                .iter()
                .cloned()
                .map(|mut view| {
                    view.active = view.id == active;
                    view
                })
                .collect())
        }

        fn active(&self) -> String {
            self.active.lock().unwrap().clone()
        }

        fn register(
            &self,
            count: usize,
            _delay_s: u64,
            progress: ProgressFn,
        ) -> Result<usize, String> {
            let mut accounts = self.accounts.lock().unwrap();
            for index in 0..count {
                let id = format!("acct-{}", accounts.len() + 1);
                accounts.push(AccountView {
                    id,
                    created_at: "2026-12-11T00:00:00Z".into(),
                    virtual_ip: "172.16.0.3".into(),
                    active: false,
                });
                progress(
                    ((index + 1) * 100 / count) as i32,
                    "registered fake account",
                );
            }
            Ok(count)
        }

        fn activate(&self, id: &str) -> Result<(), String> {
            if !self.accounts.lock().unwrap().iter().any(|a| a.id == id) {
                return Err(format!("account {id} not found"));
            }
            *self.active.lock().unwrap() = id.to_string();
            Ok(())
        }

        fn delete(&self, id: &str) -> Result<(), String> {
            let mut accounts = self.accounts.lock().unwrap();
            let before = accounts.len();
            accounts.retain(|a| a.id != id);
            if accounts.len() == before {
                return Err(format!("account {id} not found"));
            }
            if self.active() == id {
                self.active.lock().unwrap().clear();
            }
            Ok(())
        }

        fn rotate(&self) -> (String, i64) {
            self.rotate.lock().unwrap().clone()
        }

        fn set_rotate(&self, mode: &str, interval_s: u64) -> Result<(), String> {
            if mode != "manual" && mode != "interval" && mode != "roundrobin" {
                return Err(format!("unknown rotate mode {mode:?}"));
            }
            if mode != "manual" && interval_s < 60 {
                return Err("rotate interval must be at least 60s".into());
            }
            *self.rotate.lock().unwrap() = (
                mode.to_string(),
                if mode == "manual" {
                    0
                } else {
                    interval_s as i64
                },
            );
            Ok(())
        }

        fn swap_next(&self) -> Result<String, String> {
            let accounts = self.accounts.lock().unwrap();
            if accounts.len() < 2 {
                return Err("need at least 2 accounts to swap IP".to_string());
            }
            let mut ids: Vec<String> = accounts.iter().map(|a| a.id.clone()).collect();
            ids.sort();
            let active = self.active();
            let next = if *self.stuck.lock().unwrap() {
                active.clone()
            } else {
                match ids.iter().position(|id| id == &active) {
                    Some(index) if index + 1 < ids.len() => ids[index + 1].clone(),
                    _ => ids[0].clone(),
                }
            };
            *self.active.lock().unwrap() = next.clone();
            Ok(next)
        }
    }

    struct FakeScanner {
        endpoints: Mutex<Vec<ServerEndpoint>>,
        selected: Mutex<String>,
    }

    impl FakeScanner {
        fn new() -> Self {
            Self {
                endpoints: Mutex::new(vec![ServerEndpoint {
                    addr: "162.159.192.1:2408".into(),
                    rtt_ms: 35,
                    scanned_at: "2026-12-11T00:00:00Z".into(),
                    ..ServerEndpoint::default()
                }]),
                selected: Mutex::new(String::new()),
            }
        }
    }

    impl ServerScanner for FakeScanner {
        fn list(&self) -> Result<Vec<ServerEndpoint>, String> {
            Ok(self.endpoints.lock().unwrap().clone())
        }

        fn scan(
            &self,
            _timeout: Duration,
            _ipv4: bool,
            _deep: bool,
            progress: ProgressFn,
        ) -> Result<Vec<ServerEndpoint>, String> {
            progress(50, "probing fake endpoint");
            let mut endpoints = self.endpoints.lock().unwrap();
            endpoints.push(ServerEndpoint {
                addr: "188.114.96.2:908".into(),
                rtt_ms: 12,
                scanned_at: "2026-12-11T00:00:01Z".into(),
                ..ServerEndpoint::default()
            });
            endpoints.sort_by_key(|e| e.rtt_ms);
            progress(100, "found 2 endpoints");
            Ok(endpoints.clone())
        }

        fn select(&self, addr: &str) -> Result<(), String> {
            if !self
                .endpoints
                .lock()
                .unwrap()
                .iter()
                .any(|e| e.addr == addr)
            {
                return Err(format!("unknown server: {addr}"));
            }
            *self.selected.lock().unwrap() = addr.to_string();
            Ok(())
        }
    }

    fn test_app_with_services(
        accounts: Arc<dyn AccountRegistry>,
        scanner: Arc<dyn ServerScanner>,
    ) -> Router {
        test_app_with_services_driver(accounts, scanner, Arc::new(MockDriver::new())).0
    }

    fn test_app_with_services_driver(
        accounts: Arc<dyn AccountRegistry>,
        scanner: Arc<dyn ServerScanner>,
        driver: Arc<dyn LaneDriver>,
    ) -> (Router, Arc<PoolManager>) {
        let options = PoolOptions {
            enabled: true,
            size: 2,
            rotate_stagger_ms: 0,
            template: Some(LaneTemplate {
                id_prefix: "lane-".into(),
                base_socks: 28000,
                base_http: 28050,
            }),
            ..PoolOptions::default()
        };
        let manager = PoolManager::new(options, driver);
        manager.start();
        let app = router_services(
            manager.clone(),
            "test-token",
            Arc::new(Control::new()),
            None,
            Services {
                accounts: Some(accounts),
                scanner: Some(scanner),
                proxy_auth_mode: "token".into(),
                api_auth_loopback: false,
            },
        );
        (app, manager)
    }

    async fn wait_job(app: &Router, id: &str) -> serde_json::Value {
        for _ in 0..100 {
            let (status, job) = call(
                app,
                "GET",
                &format!("/api/v1/jobs/{id}"),
                Some("test-token"),
                None,
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            if job["state"] != "running" {
                return job;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("job {id} did not finish");
    }

    #[tokio::test]
    async fn account_registry_flows_through_real_jobs_and_state() {
        let app =
            test_app_with_services(Arc::new(FakeRegistry::new()), Arc::new(FakeScanner::new()));
        let (status, accounts) =
            call(&app, "GET", "/api/v1/accounts", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(accounts["accounts"].as_array().unwrap().len(), 1);
        assert_eq!(accounts["active"], "");

        let (status, created) = call(
            &app,
            "POST",
            "/api/v1/accounts",
            Some("test-token"),
            Some("{\"count\":2}"),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let job_id = created["job_id"].as_str().unwrap().to_string();
        let job = wait_job(&app, &job_id).await;
        assert_eq!(job["state"], "done");
        assert_eq!(job["progress"], 100);
        assert_eq!(job["kind"], "register");

        let (_, accounts) = call(&app, "GET", "/api/v1/accounts", Some("test-token"), None).await;
        assert_eq!(accounts["accounts"].as_array().unwrap().len(), 3);

        let (status, activated) = call(
            &app,
            "PUT",
            "/api/v1/accounts/active",
            Some("test-token"),
            Some("{\"id\":\"acct-2\"}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(activated["active"], "acct-2");
        let (_, status_body) = call(&app, "GET", "/api/v1/status", Some("test-token"), None).await;
        assert_eq!(status_body["active_account_id"], "acct-2");

        let (status, swapped) = call(
            &app,
            "POST",
            "/api/v1/swap-ip",
            Some("test-token"),
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(swapped["swapped"], true);
        assert_eq!(swapped["active"], "acct-3");
        let (status, ui_swapped) = call(
            &app,
            "POST",
            "/api/v1/ui/swap-ip",
            Some("test-token"),
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ui_swapped, serde_json::json!({"swapped": true}));
        let (_, status_body) = call(&app, "GET", "/api/v1/status", Some("test-token"), None).await;
        assert_eq!(status_body["active_account_id"], "acct-1");

        let (status, rotated) = call(
            &app,
            "PUT",
            "/api/v1/accounts/rotate",
            Some("test-token"),
            Some("{\"mode\":\"interval\",\"interval_s\":120}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(rotated["mode"], "interval");
        let (_, status_body) = call(&app, "GET", "/api/v1/status", Some("test-token"), None).await;
        assert_eq!(status_body["rotate_mode"], "interval");
        assert_eq!(status_body["rotate_interval_s"], 120);

        let (status, _) = call(
            &app,
            "PUT",
            "/api/v1/accounts/rotate",
            Some("test-token"),
            Some("{\"mode\":\"interval\",\"interval_s\":5}"),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, deleted) = call(
            &app,
            "DELETE",
            "/api/v1/accounts/acct-1",
            Some("test-token"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(deleted["deleted"], "acct-1");
        let (status, _) = call(
            &app,
            "DELETE",
            "/api/v1/accounts/missing",
            Some("test-token"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let (status, _) = call(
            &app,
            "PUT",
            "/api/v1/accounts/active",
            Some("test-token"),
            Some("{\"id\":\"missing\"}"),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn v1_accounts_reports_the_go_account_limit() {
        let app = test_app_with_services(
            Arc::new(FakeRegistry::with_ids(&["acct-a", "acct-b"])),
            Arc::new(FakeScanner::new()),
        );
        let (status, body) = call(&app, "GET", "/api/v1/accounts", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["accounts"].as_array().unwrap().len(), 2);
        assert_eq!(body["limit"], 1000);
        assert_eq!(body["slots"], 998);
    }

    #[tokio::test]
    async fn mode_get_round_trips_the_armed_mode() {
        let (app, _) = test_app();
        let (status, body) = call(&app, "GET", "/api/v1/mode", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["mode"], "proxy");
        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/mode",
            Some("test-token"),
            Some("{\"mode\":\"proxy\"}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["mode"], "proxy");
        let (status, body) = call(&app, "GET", "/api/v1/mode", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["mode"], "proxy");
        // TUN is not implemented; the route still reports honestly instead of
        // pretending the VPN came up (docs/DROPPED evidence).
        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/mode",
            Some("test-token"),
            Some("{\"mode\":\"vpn\"}"),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
        assert_eq!(body["error"]["code"], "NOT_IMPLEMENTED");
    }

    #[tokio::test]
    async fn pool_stats_status_and_servers_expose_the_go_fields() {
        let app =
            test_app_with_services(Arc::new(FakeRegistry::new()), Arc::new(FakeScanner::new()));
        let (status, stats) =
            call(&app, "GET", "/api/v1/pool/stats", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        for key in [
            "enabled",
            "state",
            "size",
            "total",
            "serving",
            "up",
            "starting",
            "down",
            "unique_egresses",
            "anycast_egresses",
            "acquire_total",
            "acquire_ok",
            "acquire_fail",
            "release_total",
            "rotate_total",
            "restarts",
            "backends",
            "lanes",
        ] {
            assert!(
                stats.get(key).is_some(),
                "pool/stats missing {key}: {stats}"
            );
        }
        assert!(stats["unique_egresses"].is_u64());
        assert!(stats["anycast_egresses"].is_u64());
        let backend = &stats["backends"][0];
        assert!(backend["managed"].is_boolean() || backend["managed"].is_null());

        let (status, body) = call(&app, "GET", "/api/v1/status", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        for key in [
            "connected",
            "active_account_id",
            "public_ip",
            "warp_on",
            "latency_ms",
            "socks_addr",
            "http_addr",
            "server",
            "rotate_mode",
            "rotate_interval_s",
            "mode",
            "tun_up",
            "tun_adapter",
            "connecting",
            "connect_step",
            "helper_ram_mb",
            "helper_heap_mb",
            "main_ram_mb",
            "admin",
            "version",
            "pool_enabled",
            "pool_active",
            "pool_backends",
            "pool_size",
            "pool_unique",
            "pool_anycast",
            "pool_rotation",
            "proxy_auth_mode",
            "proxy_requests",
            "proxy_failures",
            "proxy_rejected",
            "egress_semantics",
        ] {
            assert!(body.get(key).is_some(), "status missing {key}: {body}");
        }
        assert_eq!(body["pool_active"], stats["serving"]);

        let (status, body) = call(&app, "GET", "/api/v1/servers", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        let servers = body["servers"].as_array().unwrap();
        assert_eq!(servers.len(), 1);
        for key in ["addr", "rtt_ms", "scanned_at"] {
            assert!(servers[0].get(key).is_some(), "server missing {key}");
        }
    }

    #[tokio::test]
    async fn swap_ip_needs_two_accounts() {
        let app =
            test_app_with_services(Arc::new(FakeRegistry::new()), Arc::new(FakeScanner::new()));
        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/swap-ip",
            Some("test-token"),
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"]["code"], "Conflict");
        assert_eq!(
            body["error"]["message"],
            "need at least 2 accounts to swap IP"
        );
        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/ui/swap-ip",
            Some("test-token"),
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"]["code"], "Conflict");
    }

    #[tokio::test]
    async fn swap_ip_activates_next_account_and_redraws_serving_lanes() {
        let registry = Arc::new(FakeRegistry::with_ids(&["acct-a", "acct-b"]));
        registry.activate("acct-a").unwrap();
        let driver = Arc::new(CountingDriver::default());
        let (app, _manager) = test_app_with_services_driver(
            registry.clone(),
            Arc::new(FakeScanner::new()),
            driver.clone(),
        );
        let starts_before = driver.starts.load(Ordering::SeqCst);
        let stops_before = driver.stops.load(Ordering::SeqCst);

        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/swap-ip",
            Some("test-token"),
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["swapped"], true);
        assert_eq!(body["active"], "acct-b");
        assert_eq!(registry.active(), "acct-b");
        assert!(
            driver.starts.load(Ordering::SeqCst) >= starts_before + 2,
            "swap must restart the serving lanes, not only flip the active id"
        );
        assert!(driver.stops.load(Ordering::SeqCst) >= stops_before + 2);
    }

    #[tokio::test]
    async fn swap_ip_without_an_alternative_is_a_conflict_not_a_success() {
        let registry = Arc::new(FakeRegistry::with_ids(&["acct-a", "acct-b"]));
        registry.activate("acct-a").unwrap();
        *registry.stuck.lock().unwrap() = true;
        let driver = Arc::new(CountingDriver::default());
        let (app, _manager) = test_app_with_services_driver(
            registry.clone(),
            Arc::new(FakeScanner::new()),
            driver.clone(),
        );
        let starts_before = driver.starts.load(Ordering::SeqCst);

        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/swap-ip",
            Some("test-token"),
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"]["code"], "Conflict");
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap()
                .contains("no alternative account"),
            "{body}"
        );
        assert_eq!(registry.active(), "acct-a");
        assert_eq!(
            driver.starts.load(Ordering::SeqCst),
            starts_before,
            "a refused swap must not redraw the lanes"
        );
    }

    #[tokio::test]
    async fn disconnect_disables_the_pool() {
        let (app, manager) = test_app();
        assert!(manager.enabled());
        let (status, body) =
            call(&app, "POST", "/api/v1/disconnect", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "disconnected");
        assert!(!manager.enabled());
        assert_eq!(manager.lane_count(), 0);

        // Go disconnect is idempotent; a second call still reports success.
        let (status, body) =
            call(&app, "POST", "/api/v1/disconnect", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "disconnected");
        assert!(!manager.enabled());
    }

    #[tokio::test]
    async fn scanner_flows_return_measured_cache_rows_only() {
        let app =
            test_app_with_services(Arc::new(FakeRegistry::new()), Arc::new(FakeScanner::new()));
        let (status, servers) =
            call(&app, "GET", "/api/v1/servers", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(servers["servers"].as_array().unwrap().len(), 1);
        assert_eq!(servers["servers"][0]["addr"], "162.159.192.1:2408");
        assert!(servers["servers"][0].get("colo").is_none());

        let (status, scan) = call(
            &app,
            "POST",
            "/api/v1/servers/scan",
            Some("test-token"),
            Some("{\"timeout_ms\":1000}"),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let scan_id = scan["scan_id"].as_str().unwrap().to_string();
        let job = wait_job(&app, &scan_id).await;
        assert_eq!(job["state"], "done");
        assert_eq!(job["message"], "found 2 endpoints");
        assert_eq!(job["kind"], "scan");

        let (_, servers) = call(&app, "GET", "/api/v1/servers", Some("test-token"), None).await;
        assert_eq!(servers["servers"].as_array().unwrap().len(), 2);
        let (status, selected) = call(
            &app,
            "PUT",
            "/api/v1/server",
            Some("test-token"),
            Some("{\"addr\":\"188.114.96.2:908\"}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(selected["selected"], "188.114.96.2:908");
        let (status, _) = call(
            &app,
            "PUT",
            "/api/v1/server",
            Some("test-token"),
            Some("{\"addr\":\"203.0.113.9:2408\"}"),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn v2_country_is_honest_409() {
        let (app, _) = test_app();
        let (status, body) = call(
            &app,
            "POST",
            "/api/v2/pool/acquire",
            Some("test-token"),
            Some("{\"n\":1,\"country\":\"NL\"}"),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"]["code"], "COUNTRY_UNSUPPORTED");
    }

    struct FakeUiHost {
        autostart: Mutex<bool>,
        supported: bool,
    }

    impl FakeUiHost {
        fn new() -> Self {
            Self {
                autostart: Mutex::new(false),
                supported: true,
            }
        }

        fn unsupported() -> Self {
            Self {
                autostart: Mutex::new(false),
                supported: false,
            }
        }
    }

    impl UiHost for FakeUiHost {
        fn autostart(&self) -> Result<bool, UiHostError> {
            if !self.supported {
                return Err(UiHostError::Unsupported(
                    "autostart is not supported on this host".into(),
                ));
            }
            Ok(*self.autostart.lock().unwrap())
        }

        fn set_autostart(&self, enabled: bool) -> Result<bool, UiHostError> {
            if !self.supported {
                return Err(UiHostError::Unsupported(
                    "autostart is not supported on this host".into(),
                ));
            }
            *self.autostart.lock().unwrap() = enabled;
            Ok(enabled)
        }

        fn open_config_dir(&self) -> Result<String, UiHostError> {
            if !self.supported {
                return Err(UiHostError::Conflict("no config directory".into()));
            }
            Ok("D:/stand/config".into())
        }

        fn connect(&self, _server: Option<String>) -> Result<(), UiHostError> {
            if !self.supported {
                return Err(UiHostError::Unsupported("connect unavailable".into()));
            }
            Ok(())
        }

        fn disconnect(&self) -> Result<(), UiHostError> {
            if !self.supported {
                return Err(UiHostError::Unsupported("disconnect unavailable".into()));
            }
            Ok(())
        }

        fn set_mode(&self, mode: &str) -> Result<String, UiHostError> {
            if !self.supported {
                return Err(UiHostError::Unsupported("mode unavailable".into()));
            }
            match mode {
                "proxy" | "vpn" => Ok(mode.to_string()),
                other => Err(UiHostError::BadRequest(format!(
                    "invalid mode {other:?} (want proxy|vpn)"
                ))),
            }
        }
    }

    fn test_app_with_host(host: Arc<dyn UiHost>) -> Router {
        let options = PoolOptions {
            enabled: true,
            size: 4,
            rotate_stagger_ms: 0,
            template: Some(LaneTemplate {
                id_prefix: "lane-".into(),
                base_socks: 28000,
                base_http: 28050,
            }),
            ..PoolOptions::default()
        };
        let manager = PoolManager::new(options, Arc::new(MockDriver::new()));
        manager.start();
        router_services_with_ui(
            manager,
            "test-token",
            Arc::new(Control::new()),
            None,
            Services::default(),
            host,
        )
    }

    #[tokio::test]
    async fn ui_aliases_require_bearer_and_return_contract_shapes() {
        let app = test_app_with_host(Arc::new(FakeUiHost::new()));

        let (status, _) = call(&app, "GET", "/api/v1/ui/status", None, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, _) = call(&app, "GET", "/api/v1/ui/status", Some("wrong"), None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let (status, body) = call(&app, "GET", "/api/v1/ui/status", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        for key in [
            "connected",
            "active_account_id",
            "public_ip",
            "warp_on",
            "latency_ms",
            "socks_addr",
            "http_addr",
            "server",
            "rotate_mode",
            "rotate_interval_s",
            "mode",
            "tun_up",
            "connecting",
            "helper_ram_mb",
            "helper_heap_mb",
            "main_ram_mb",
            "admin",
            "version",
            "pool_enabled",
            "pool_active",
            "pool_size",
            "pool_unique",
            "pool_anycast",
            "pool_rotation",
            "proxy_auth_mode",
            "proxy_requests",
            "proxy_failures",
            "proxy_rejected",
            "egress_semantics",
        ] {
            assert!(body.get(key).is_some(), "Status missing {key}: {body}");
        }
        assert_eq!(body["pool_size"], 4);
        assert_eq!(body["pool_active"], 4);

        let (status, pool) = call(&app, "GET", "/api/v1/ui/pool", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        let mut keys: Vec<&str> = pool
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort();
        assert_eq!(keys, ["epoch", "health", "pool", "stats"]);
        assert!(pool["epoch"].as_u64().unwrap() >= 1);
        assert_eq!(pool["pool"].as_object().unwrap().len(), 4);
        assert_eq!(pool["pool"]["enabled"], true);
        assert_eq!(pool["pool"]["size"], 4);
        assert_eq!(pool["stats"]["up"], 4);
        assert_eq!(pool["health"]["healthy"], true);

        let (status, lanes) = call(&app, "GET", "/api/v1/ui/lanes", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(lanes["epoch"].as_u64().unwrap() >= 1);
        let lanes = lanes["lanes"].as_array().unwrap();
        assert_eq!(lanes.len(), 4);
        for key in [
            "id",
            "proxy",
            "public_ip",
            "group64",
            "state",
            "score",
            "last_ok_ms",
            "last_error",
        ] {
            assert!(lanes[0].get(key).is_some(), "Lane missing {key}");
        }
        assert_eq!(lanes[0]["state"], "up");

        let (status, leases) =
            call(&app, "GET", "/api/v1/ui/leases", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(leases["leases"].as_array().unwrap().is_empty());

        let (status, accounts) =
            call(&app, "GET", "/api/v1/ui/accounts", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(accounts["limit"], 1000);
        assert!(accounts["accounts"].as_array().unwrap().is_empty());
        assert_eq!(accounts["active"], "");

        let (status, logs) = call(
            &app,
            "GET",
            "/api/v1/ui/logs?n=10",
            Some("test-token"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(logs["logs"].is_array());

        let (status, activity) = call(
            &app,
            "GET",
            "/api/v1/ui/activity?n=10",
            Some("test-token"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(activity["activity"].is_array());

        let (status, connections) = call(
            &app,
            "GET",
            "/api/v1/ui/connections",
            Some("test-token"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(connections["count"], 0);

        let (status, servers) =
            call(&app, "GET", "/api/v1/ui/servers", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(servers["servers"].is_array());

        let (status, body) = call(
            &app,
            "GET",
            "/api/v1/ui/jobs/nope",
            Some("test-token"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"]["code"], "Not Found");

        let (status, settings) = call(
            &app,
            "GET",
            "/api/v1/ui/pool/settings",
            Some("test-token"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(settings.as_object().unwrap().len(), 4);
        assert_eq!(settings["size"], 4);

        let (status, rotated) = call(
            &app,
            "POST",
            "/api/v1/ui/pool/rotate",
            Some("test-token"),
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(rotated["rotated"], 4);
        assert!(rotated["respawned"].as_u64().unwrap() >= 1);

        let (status, activity) = call(
            &app,
            "GET",
            "/api/v1/ui/activity?n=0",
            Some("test-token"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(activity["activity"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["action"] == "pool.rotate"));
    }

    #[tokio::test]
    async fn ui_autostart_reports_the_host_state_and_refuses_when_unsupported() {
        let app = test_app_with_host(Arc::new(FakeUiHost::new()));
        let (status, body) = call(
            &app,
            "GET",
            "/api/v1/ui/autostart",
            Some("test-token"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["enabled"], false);

        let (status, body) = call(
            &app,
            "PUT",
            "/api/v1/ui/autostart",
            Some("test-token"),
            Some("{\"enabled\":true}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["enabled"], true);
        let (_, body) = call(
            &app,
            "GET",
            "/api/v1/ui/autostart",
            Some("test-token"),
            None,
        )
        .await;
        assert_eq!(body["enabled"], true);

        let (status, _) = call(
            &app,
            "PUT",
            "/api/v1/ui/autostart",
            Some("test-token"),
            Some("{\"enabled\":true,\"extra\":1}"),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let app = test_app_with_host(Arc::new(FakeUiHost::unsupported()));
        let (status, body) = call(
            &app,
            "GET",
            "/api/v1/ui/autostart",
            Some("test-token"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
        assert_eq!(body["error"]["code"], "NOT_IMPLEMENTED");
    }

    #[tokio::test]
    async fn ui_host_actions_are_explicit_and_never_fake_a_success() {
        let app = test_app_with_host(Arc::new(FakeUiHost::new()));
        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/ui/connect",
            Some("test-token"),
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(body["status"], "connecting");

        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/ui/disconnect",
            Some("test-token"),
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "disconnected");

        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/ui/mode",
            Some("test-token"),
            Some("{\"mode\":\"vpn\"}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["mode"], "vpn");

        let (status, _) = call(
            &app,
            "POST",
            "/api/v1/ui/mode",
            Some("test-token"),
            Some("{\"mode\":\"bogus\"}"),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/ui/open-config-dir",
            Some("test-token"),
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["opened"], "D:/stand/config");

        let app = test_app_with_host(Arc::new(FakeUiHost::unsupported()));
        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/ui/connect",
            Some("test-token"),
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
        assert_eq!(body["error"]["code"], "NOT_IMPLEMENTED");
        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/ui/mode",
            Some("test-token"),
            Some("{\"mode\":\"vpn\"}"),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
        assert_eq!(body["error"]["code"], "NOT_IMPLEMENTED");
    }

    async fn read_sse_event(app: &Router, since: u64, wanted: &str) -> (String, String) {
        let request = HttpRequest::builder()
            .method("GET")
            .uri(format!("/api/v1/ui/leases/events?since={since}"))
            .header(header::AUTHORIZATION, "Bearer test-token")
            .body(Body::empty())
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .unwrap()
                .to_str()
                .unwrap(),
            "text/event-stream"
        );
        assert_eq!(
            response
                .headers()
                .get("x-accel-buffering")
                .unwrap()
                .to_str()
                .unwrap(),
            "no"
        );
        let mut body = response.into_body();
        let mut buffer = String::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let frame = tokio::time::timeout(remaining, body.frame())
                .await
                .expect("SSE frame within 5s")
                .expect("SSE body is open")
                .expect("SSE frame decodes");
            if let Ok(data) = frame.into_data() {
                buffer.push_str(&String::from_utf8_lossy(&data));
            }
            while let Some(position) = buffer.find("\n\n") {
                let block = buffer[..position].to_string();
                buffer.drain(..position + 2);
                if block.starts_with(':') || block.starts_with("retry:") {
                    continue;
                }
                let event = block
                    .lines()
                    .find_map(|line| line.strip_prefix("event: "))
                    .unwrap_or("")
                    .to_string();
                let data = block
                    .lines()
                    .find_map(|line| line.strip_prefix("data: "))
                    .unwrap_or("")
                    .to_string();
                if event == wanted {
                    return (event, data);
                }
            }
        }
    }

    #[tokio::test]
    async fn ui_sse_stream_emits_an_immediate_status_frame() {
        let app = test_app_with_host(Arc::new(FakeUiHost::new()));
        let (event, data) = read_sse_event(&app, 0, "status").await;
        assert_eq!(event, "status");
        let status: serde_json::Value = serde_json::from_str(&data).expect("SSE data is JSON");
        assert_eq!(status["pool_size"], 4);
        assert!(status["version"].is_string());
        assert!(status.get("egress_semantics").is_some());
    }

    #[tokio::test]
    async fn ui_sse_cursor_older_than_retention_reports_a_gap() {
        let app = test_app_with_host(Arc::new(FakeUiHost::new()));
        let (event, data) = read_sse_event(&app, 5, "gap").await;
        assert_eq!(event, "gap");
        let gap: serde_json::Value = serde_json::from_str(&data).unwrap();
        assert_eq!(gap["dropped_before"], 5);
        assert_eq!(gap["oldest"], 6);
    }
    /// Driver whose accounts are real directories owned by the dataplane.
    struct AccountDriver {
        seq: TestAtomicU64,
    }

    impl LaneDriver for AccountDriver {
        fn name(&self) -> &'static str {
            "account"
        }
        fn start(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
            let n = self.seq.fetch_add(1, Ordering::SeqCst);
            Ok(ProbeInfo {
                public_ip: Some(format!("2a09:bac:77:88::{n:x}")),
                colo: Some("MOCK".into()),
                country: Some("MD".into()),
                endpoint: Some(format!("mock:{}", lane.slot)),
            })
        }
        fn probe(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
            self.start(lane)
        }
        fn bound_account(&self, slot: usize) -> Option<String> {
            Some(format!(
                "C:\\warp\\accounts\\00000000-0000-0000-0000-{:012}",
                slot + 1
            ))
        }
        fn spare_accounts(&self) -> Option<usize> {
            Some(3)
        }
        fn registered_accounts(&self) -> Option<usize> {
            Some(5)
        }
        fn owns_accounts(&self) -> bool {
            true
        }
    }

    fn account_app(loopback_auth: bool) -> (Router, Arc<PoolManager>) {
        let options = PoolOptions {
            enabled: true,
            size: 2,
            template: Some(LaneTemplate {
                id_prefix: "lane-".into(),
                base_socks: 28000,
                base_http: 28050,
            }),
            ..PoolOptions::default()
        };
        let manager = PoolManager::new(
            options,
            Arc::new(AccountDriver {
                seq: TestAtomicU64::new(0),
            }),
        );
        manager.start();
        let app = router_services(
            manager.clone(),
            "test-token",
            Arc::new(Control::new()),
            None,
            Services {
                accounts: None,
                scanner: None,
                proxy_auth_mode: "token".into(),
                api_auth_loopback: loopback_auth,
            },
        );
        (app, manager)
    }

    #[tokio::test]
    async fn stats_is_open_and_maps_every_lane_to_its_bound_account() {
        let (app, manager) = account_app(false);
        let (status, body) = call(&app, "GET", "/stats", None, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["total"], 2);
        assert_eq!(body["up"], 2);
        assert_eq!(body["spares"], 3);
        let lanes = body["lanes"].as_array().unwrap();
        assert_eq!(lanes.len(), 2);
        for (i, lane) in lanes.iter().enumerate() {
            assert_eq!(lane["i"], i);
            assert_eq!(lane["state"], "up");
            let slot = lane["slot"].as_str().unwrap();
            assert!(slot.contains("accounts"), "slot is the account dir: {slot}");
            assert_eq!(lane["account"], slot);
            assert!(!lane["public_ip"].as_str().unwrap().is_empty());
            assert!(lane["rotations"].is_number());
        }
        // Static pool stats still carry the account-free identity check.
        assert_eq!(manager.lane_count(), 2);
        // No token was sent: the token-mode router must still reject other
        // control routes while `/stats` stays open like the Go stand.
        let (status, _) = call(&app, "GET", "/api/v1/pool", None, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn loopback_auth_mode_accepts_tokenless_control_requests() {
        let (app, _) = account_app(true);
        let (status, body) = call(&app, "GET", "/api/v1/pool", None, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["size"], 2);
    }

    #[tokio::test]
    async fn v1_rotate_honors_n_and_reports_the_true_count() {
        let (app, manager) = test_app();
        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/pool/rotate?n=2",
            Some("test-token"),
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["rotated"], 2);
        assert_eq!(body["requested"], 2);
        let rotations: u64 = manager
            .lane_details()
            .iter()
            .map(|lane| lane.rotations)
            .sum();
        assert_eq!(rotations, 2, "rotated count must match lanes restarted");
        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/pool/rotate",
            Some("test-token"),
            Some("{}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["requested"], 5);
        assert_eq!(
            body["rotated"], 4,
            "all four serving lanes, bounded by pool size"
        );
    }
    #[tokio::test]
    async fn status_reports_only_serving_lanes() {
        let (app, manager) = test_app();
        let (status, body) = call(&app, "GET", "/api/v1/status", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["connected"], true);
        assert_eq!(body["warp_on"], true);
        assert_eq!(body["pool_active"], 4);
        assert!(!body["public_ip"].as_str().unwrap().is_empty());
        assert!(!body["socks_addr"].as_str().unwrap().is_empty());

        manager.set_enabled(false).unwrap();
        let (status, body) = call(&app, "GET", "/api/v1/status", Some("test-token"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body["connected"], false,
            "zero serving lanes cannot be green"
        );
        assert_eq!(body["warp_on"], false);
        assert_eq!(body["public_ip"], "");
        assert_eq!(body["pool_active"], 0);
    }
}
