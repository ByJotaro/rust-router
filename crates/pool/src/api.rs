//! Axum control API: Go-compatible `/api/v1/pool/*` plus the additive
//! `/api/v2/pool/*` lease layer.
//!
//! Contracts were derived from the Go daemon (`warp-router/.worktrees/impl`):
//! `internal/server/handlers.go`, `internal/server/v2pool.go`,
//! `internal/pool/pool.go` and `internal/pool/leases.go`, and checked against
//! `docs/CONTRACTS.md` (sections 1 and 2).
//!
//! Additive extension: `POST /api/v2/pool/mark` lets an operator or the gate
//! report a lane verdict (ok / 429 / error) without binding it to a lease.

use std::sync::Arc;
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

use crate::control::Control;
use crate::driver::ProbeInfo;
use crate::error::{PoolError, PoolErrorKind};
use crate::front::{ConnView, ProxyMetrics};
use crate::lane::BackendView;
use crate::manager::{PoolManager, RedrawSelector};

const EVENT_LONG_POLL: Duration = Duration::from_secs(8);
const EVENT_POLL_SLICE: Duration = Duration::from_millis(250);
const MAX_BODY_BYTES: usize = 1024 * 1024;

#[derive(Clone)]
pub struct AppState {
    pub pool: Arc<PoolManager>,
    pub token: Arc<String>,
    pub control: Arc<Control>,
    pub metrics: Option<Arc<ProxyMetrics>>,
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
    let state = AppState {
        pool,
        token: Arc::new(token.into()),
        control,
        metrics,
    };
    Router::new()
        .route("/health", get(health))
        .route("/healthz", get(healthz))
        .route("/api/v1/health", get(health))
        .route("/api/v1/status", get(v1_status))
        .route(
            "/api/v1/accounts",
            get(v1_accounts).post(v1_accounts_create),
        )
        .route("/api/v1/accounts/active", put(v1_accounts_active))
        .route("/api/v1/accounts/rotate", put(v1_accounts_rotate))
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
        .route("/api/v1/pool/health", get(v1_pool_health))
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
    if matches!(path, "/health" | "/healthz" | "/api/v1/health") {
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
    #[serde(skip_serializing_if = "String::is_empty")]
    tun_adapter: String,
    connecting: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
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
    let status = state.pool.status();
    let stats = state.pool.stats();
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
    json_response(
        StatusCode::OK,
        &StatusBody {
            connected: false,
            active_account_id: String::new(),
            public_ip: String::new(),
            warp_on: false,
            latency_ms: 0,
            socks_addr,
            http_addr,
            server: String::new(),
            colo: String::new(),
            rotate_mode: "manual".to_string(),
            rotate_interval_s: 0,
            mode: "proxy".to_string(),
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
            pool_active: stats.up,
            pool_backends: status.backends,
            pool_size: status.size,
            pool_unique: stats.unique_egresses,
            pool_anycast: stats.anycast_egresses,
            pool_rotation: state.pool.rotation(),
            proxy_auth_mode: "token".to_string(),
            proxy_requests: requests,
            proxy_failures: failures,
            proxy_rejected: rejected,
            egress_semantics: EGRESS_SEMANTICS,
        },
    )
}

#[derive(Serialize)]
struct AccountView {
    id: String,
    created_at: String,
    virtual_ip: String,
    active: bool,
}

#[derive(Serialize)]
struct AccountsBody {
    accounts: Vec<AccountView>,
    active: String,
}

/// No WARP account registry exists in this build. Returning an empty list is
/// honest: configuring pool account ids is not the same as a registered WARP
/// identity with a virtual IP.
async fn v1_accounts() -> Response {
    json_response(
        StatusCode::OK,
        &AccountsBody {
            accounts: Vec::new(),
            active: String::new(),
        },
    )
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
    let count = req.count.max(1);
    let job = state.control.failed_job(
        "accounts",
        "acct",
        format!(
            "account registration is unavailable: this build has no WARP dataplane driver \
             (requested {count}, delay {}s)",
            req.delay_s
        ),
    );
    state.control.record_activity(
        "accounts.register",
        format!("count={count} delay_s={}", req.delay_s),
        false,
        &job.message,
    );
    json_response(StatusCode::ACCEPTED, &json!({ "job_id": job.id }))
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
    let message = format!("unknown account: {}", req.id);
    state.control.record_activity(
        "accounts.activate",
        format!("id={}", req.id),
        false,
        &message,
    );
    v1_error(PoolError::bad_request(message))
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
    if req.mode == "manual" {
        state.control.record_activity(
            "accounts.rotate",
            format!("mode=manual interval_s={}", req.interval_s),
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
        format!("mode={} interval_s={}", req.mode, req.interval_s),
        false,
        &message,
    );
    v1_error(PoolError::bad_request(message))
}

async fn v1_accounts_delete(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    if id.is_empty() {
        return v1_error(PoolError::bad_request("id required"));
    }
    let message = format!("unknown account: {id}");
    state
        .control
        .record_activity("accounts.delete", format!("id={id}"), false, &message);
    v1_error(PoolError::bad_request(message))
}

#[derive(Serialize)]
struct ServersBody {
    servers: Vec<Value>,
}

/// The endpoint scanner is not ported yet; an empty list is the real state.
async fn v1_servers() -> Response {
    json_response(
        StatusCode::OK,
        &ServersBody {
            servers: Vec::new(),
        },
    )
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
    json_response(StatusCode::ACCEPTED, &json!({ "scan_id": job.id }))
}

async fn v1_job(State(state): State<AppState>, Path(id): Path<String>) -> Response {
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
    n.unwrap_or(200).clamp(0, 1000) as usize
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
    let message = format!("unknown server: {}", req.addr);
    state.control.record_activity(
        "servers.select",
        format!("addr={}", req.addr),
        false,
        &message,
    );
    v1_error(PoolError::bad_request(message))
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
    if let Err(err) = state.pool.set_enabled(req.enabled) {
        state.control.record_activity(
            "pool.set",
            format!("enabled={} size={}", req.enabled, req.size),
            false,
            &err.message,
        );
        return v1_error(err);
    }
    if req.size > 0 {
        if let Err(err) = state.pool.set_size(req.size) {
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

async fn v1_rotate(State(state): State<AppState>) -> Response {
    match state.pool.rotate() {
        Ok(n) => {
            state
                .control
                .record_activity("pool.rotate", format!("respawned={n}"), true, "");
            json_response(StatusCode::OK, &json!({"rotated": true, "respawned": n}))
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
    match state.pool.redraw(selector) {
        Ok(res) => {
            let mut body = json!({
                "redrawn": true,
                "slot": res.slot,
                "id": res.id,
                "http_addr": res.http_addr,
                "state": res.state,
            });
            if !res.public_ip.is_empty() {
                body["public_ip"] = json!(res.public_ip);
            }
            state.control.record_activity(
                "pool.redraw",
                format!("slot={} id={} state={}", res.slot, res.id, res.state),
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
    let mut value = serde_json::to_value(state.pool.stats()).unwrap_or_else(|_| json!({}));
    if let Some(metrics) = &state.metrics {
        let snap = metrics.snapshot();
        if snap.running {
            value["front_http"] = json!(format!("http://{}", snap.http_addr));
            value["front_socks"] = json!(snap.socks_addr);
        }
    }
    json_response(StatusCode::OK, &value)
}

async fn v1_pool_health(State(state): State<AppState>) -> Response {
    let mut value = serde_json::to_value(state.pool.health()).unwrap_or_else(|_| json!({}));
    if let Some(metrics) = &state.metrics {
        if metrics.snapshot().running {
            value["front"] = serde_json::to_value(metrics.health()).unwrap_or(Value::Null);
        }
    }
    json_response(StatusCode::OK, &value)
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
    match state.pool.acquire_leases(
        n,
        ttl_s,
        (!req.affinity.is_empty()).then_some(req.affinity),
        (!req.owner.is_empty()).then_some(req.owner),
    ) {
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
    match state.pool.rotate() {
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
    use crate::driver::MockDriver;
    use crate::manager::{LaneTemplate, PoolOptions};
    use axum::body::Body;
    use axum::http::Request as HttpRequest;
    use http_body_util::BodyExt;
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

    #[tokio::test]
    async fn v2_events_returns_samples() {
        let (app, manager) = test_app();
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
    async fn v1_enabling_an_enabled_pool_is_conflict() {
        let (app, _) = test_app();
        let (status, body) = call(
            &app,
            "POST",
            "/api/v1/pool",
            Some("test-token"),
            Some("{\"enabled\":true,\"size\":4}"),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"]["message"], "pool already enabled");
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
}
