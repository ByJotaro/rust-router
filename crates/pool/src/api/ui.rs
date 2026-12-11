//! `/api/v1/ui/*`: the panel's thin aliases over v1/v2
//! (`docs/CONTRACTS.md` sections 4.1 and 4.2).
//!
//! Every alias calls the same handler/service the Go-compatible surface uses;
//! the only new logic is the documented envelope shapes (`pool`, `lanes`,
//! `accounts.limit`, `activity`), the SSE fan-out over the manager/control
//! rings, and the host-platform seam (autostart, config folder, connect/mode).
//!
//! Capabilities this daemon build genuinely lacks are reported as structured
//! `501 NOT_IMPLEMENTED` (or `409 CONFLICT` when the state cannot support the
//! call); none of the aliases fabricate a success.

use std::collections::HashMap;
use std::convert::Infallible;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes};
use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::Router;
use futures_util::Stream;
use serde::Deserialize;
use serde_json::{json, Value};

use super::{
    accounts_snapshot, decode_optional, decode_required, error_response, health_value,
    json_response, server_error, stats_value, status_snapshot, AccountView, AppState, NQuery,
    ACCOUNT_LIMIT,
};
use crate::control::ActivityEntry;

const SSE_TICK: Duration = Duration::from_secs(1);
const SSE_KEEPALIVE: Duration = Duration::from_secs(15);
#[cfg(windows)]
const AUTOSTART_ENTRY: &str = "wrouter";

/// Register the full `/api/v1/ui/*` surface. Callers merge this into the
/// control router; every route inherits the bearer-auth middleware.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/ui/status", get(super::v1_status))
        .route("/api/v1/ui/pool", get(ui_pool))
        .route("/api/v1/ui/lanes", get(ui_lanes))
        .route("/api/v1/ui/leases", get(super::v2_leases))
        .route(
            "/api/v1/ui/accounts",
            get(ui_accounts).post(super::v1_accounts_create),
        )
        .route("/api/v1/ui/accounts/active", put(super::v1_accounts_active))
        .route(
            "/api/v1/ui/accounts/{id}",
            delete(super::v1_accounts_delete),
        )
        .route("/api/v1/ui/logs", get(super::v1_logs))
        .route("/api/v1/ui/activity", get(ui_activity))
        .route("/api/v1/ui/connections", get(super::v1_connections))
        .route("/api/v1/ui/servers", get(super::v1_servers))
        .route("/api/v1/ui/jobs/{id}", get(super::v1_job))
        .route("/api/v1/ui/connect", post(ui_connect))
        .route("/api/v1/ui/disconnect", post(ui_disconnect))
        .route("/api/v1/ui/mode", post(ui_mode))
        .route(
            "/api/v1/ui/rotate/accounts",
            post(super::v1_accounts_rotate),
        )
        .route(
            "/api/v1/ui/autostart",
            get(ui_autostart_get).put(ui_autostart_put),
        )
        .route("/api/v1/ui/swap-ip", post(super::v1_ui_swap_ip))
        .route("/api/v1/ui/open-config-dir", post(ui_open_config_dir))
        .route(
            "/api/v1/ui/pool/settings",
            get(super::v1_pool_status).post(super::v1_pool_set),
        )
        .route("/api/v1/ui/pool/rotate", post(super::v1_rotate))
        .route("/api/v1/ui/pool/redraw", post(super::v1_redraw))
        .route("/api/v1/ui/pool/retunnel", post(super::v1_retunnel))
        .route("/api/v1/ui/pool/stats", get(super::v1_stats))
        .route("/api/v1/ui/pool/health", get(super::v1_pool_health))
        .route("/api/v1/ui/scan", post(super::v1_scan))
        .route("/api/v1/ui/scan/deep", post(super::v1_scan_deep))
        .route("/api/v1/ui/server", put(super::v1_server_select))
        .route("/api/v1/ui/leases/events", get(ui_leases_events))
}

// ---------------------------------------------------------------------
// composite shapes
// ---------------------------------------------------------------------

/// `GET /api/v1/ui/pool`: one snapshot for the panel's pool card.
fn pool_value(state: &AppState) -> Value {
    json!({
        "epoch": state.pool.epoch(),
        "pool": state.pool.status(),
        "stats": stats_value(state),
        "health": health_value(state),
    })
}

async fn ui_pool(State(state): State<AppState>) -> Response {
    json_response(StatusCode::OK, &pool_value(&state))
}

/// `GET /api/v1/ui/lanes`: the shared [`rr_common::Lane`] shape, state
/// vocabulary `starting|up|cooldown|dead`.
async fn ui_lanes(State(state): State<AppState>) -> Response {
    let snapshot = state.pool.snapshot();
    json_response(
        StatusCode::OK,
        &json!({"epoch": snapshot.epoch, "lanes": snapshot.lanes}),
    )
}

#[derive(serde::Serialize)]
struct UiAccountsBody {
    accounts: Vec<AccountView>,
    active: String,
    limit: usize,
}

async fn ui_accounts(State(state): State<AppState>) -> Response {
    match accounts_snapshot(&state) {
        Ok((accounts, active)) => json_response(
            StatusCode::OK,
            &UiAccountsBody {
                accounts,
                active,
                limit: ACCOUNT_LIMIT,
            },
        ),
        Err(response) => response,
    }
}

async fn ui_activity(State(state): State<AppState>, Query(query): Query<NQuery>) -> Response {
    json_response(
        StatusCode::OK,
        &json!({"activity": state.control.activity(super::bounded_n(query.n))}),
    )
}

// ---------------------------------------------------------------------
// host platform seam: autostart, config folder, connect/mode
// ---------------------------------------------------------------------

/// A host-platform failure with the HTTP class the UI should surface.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UiHostError {
    BadRequest(String),
    Conflict(String),
    Unsupported(String),
    Failed(String),
}

/// Host operations the daemon exposes to the panel. The real implementation
/// is [`LocalUiHost`]; tests inject a deterministic fake.
pub trait UiHost: Send + Sync {
    fn autostart(&self) -> Result<bool, UiHostError>;
    fn set_autostart(&self, enabled: bool) -> Result<bool, UiHostError>;
    fn open_config_dir(&self) -> Result<String, UiHostError>;
    fn connect(&self, server: Option<String>) -> Result<(), UiHostError>;
    fn disconnect(&self) -> Result<(), UiHostError>;
    fn set_mode(&self, mode: &str) -> Result<String, UiHostError>;
}

/// The local daemon: HKCU Run on Windows, the `--config` folder for
/// "open config dir", and no system tunnel engine (connect/mode are explicit
/// unsupported errors, never a fake success).
pub struct LocalUiHost;

#[cfg(windows)]
const RUN_KEY: &str = r"HKCU\Software\Microsoft\Windows\CurrentVersion\Run";

#[cfg(windows)]
fn run_reg(args: &[&str]) -> Result<std::process::Output, UiHostError> {
    use std::os::windows::process::CommandExt;
    let mut command = std::process::Command::new("reg.exe");
    // CREATE_NO_WINDOW: toggling autostart must not flash a console.
    command.creation_flags(0x0800_0000);
    command
        .args(args)
        .output()
        .map_err(|err| UiHostError::Failed(format!("reg.exe: {err}")))
}

#[cfg(windows)]
fn registry_has_entry() -> Result<bool, UiHostError> {
    let output = run_reg(&["query", RUN_KEY, "/v", AUTOSTART_ENTRY])?;
    Ok(output.status.success())
}

/// `--config` from the daemon's own command line (and the
/// `WROUTER_CONFIG_DIR` override used by stands without a config file).
fn config_path() -> Option<std::path::PathBuf> {
    let mut args = std::env::args_os().skip(1);
    while let Some(arg) = args.next() {
        let text = arg.to_string_lossy();
        if text == "--config" {
            return args.next().map(std::path::PathBuf::from);
        }
        if let Some(path) = text.strip_prefix("--config=") {
            return Some(std::path::PathBuf::from(path));
        }
    }
    std::env::var_os("WROUTER_CONFIG").map(std::path::PathBuf::from)
}

fn open_target(path: &std::path::Path) -> Result<(), UiHostError> {
    #[cfg(windows)]
    let mut command = {
        let mut command = std::process::Command::new("explorer.exe");
        use std::os::windows::process::CommandExt;
        command.creation_flags(0x0800_0000);
        command
    };
    #[cfg(not(windows))]
    let mut command = std::process::Command::new("xdg-open");
    command
        .arg(path)
        .spawn()
        .map(|_| ())
        .map_err(|err| UiHostError::Failed(format!("open config dir failed: {err}")))
}

impl LocalUiHost {
    #[cfg(windows)]
    fn autostart_command() -> Result<String, UiHostError> {
        let exe = std::env::current_exe()
            .map_err(|err| UiHostError::Failed(format!("current exe: {err}")))?;
        let mut command = format!("\"{}\"", exe.display());
        if let Some(config) = config_path() {
            command.push_str(&format!(" --config \"{}\"", config.display()));
        }
        Ok(command)
    }

    #[cfg(windows)]
    fn platform_autostart(&self) -> Result<bool, UiHostError> {
        registry_has_entry()
    }

    #[cfg(not(windows))]
    fn platform_autostart(&self) -> Result<bool, UiHostError> {
        Err(UiHostError::Unsupported(
            "autostart is only implemented on Windows".into(),
        ))
    }

    #[cfg(windows)]
    fn platform_set_autostart(&self, enabled: bool) -> Result<bool, UiHostError> {
        if enabled {
            let command = Self::autostart_command()?;
            let output = run_reg(&[
                "add",
                RUN_KEY,
                "/v",
                AUTOSTART_ENTRY,
                "/t",
                "REG_SZ",
                "/d",
                &command,
                "/f",
            ])?;
            if !output.status.success() {
                return Err(UiHostError::Failed("reg.exe add failed".into()));
            }
        } else {
            let output = run_reg(&["delete", RUN_KEY, "/v", AUTOSTART_ENTRY, "/f"])?;
            if !output.status.success() && registry_has_entry()? {
                return Err(UiHostError::Failed("reg.exe delete failed".into()));
            }
        }
        registry_has_entry()
    }

    #[cfg(not(windows))]
    fn platform_set_autostart(&self, _enabled: bool) -> Result<bool, UiHostError> {
        Err(UiHostError::Unsupported(
            "autostart is only implemented on Windows".into(),
        ))
    }
}

impl UiHost for LocalUiHost {
    fn autostart(&self) -> Result<bool, UiHostError> {
        self.platform_autostart()
    }

    fn set_autostart(&self, enabled: bool) -> Result<bool, UiHostError> {
        self.platform_set_autostart(enabled)
    }

    fn open_config_dir(&self) -> Result<String, UiHostError> {
        let dir = config_path()
            .and_then(|path| path.parent().map(|parent| parent.to_path_buf()))
            .or_else(|| std::env::var_os("WROUTER_CONFIG_DIR").map(std::path::PathBuf::from))
            .ok_or_else(|| {
                UiHostError::Conflict(
                    "daemon was not started with --config; no config directory".into(),
                )
            })?;
        if !dir.is_dir() {
            return Err(UiHostError::Conflict(
                "configured config directory does not exist".into(),
            ));
        }
        open_target(&dir)?;
        Ok(dir.display().to_string())
    }

    fn connect(&self, _server: Option<String>) -> Result<(), UiHostError> {
        Err(UiHostError::Unsupported(
            "connect is not implemented by this daemon build: it serves a pool API only".into(),
        ))
    }

    fn disconnect(&self) -> Result<(), UiHostError> {
        Err(UiHostError::Unsupported(
            "disconnect is not implemented by this daemon build: there is no system tunnel".into(),
        ))
    }

    fn set_mode(&self, mode: &str) -> Result<String, UiHostError> {
        match mode {
            "proxy" => Ok("proxy".into()),
            "vpn" => Err(UiHostError::Unsupported(
                "vpn/tun mode is not implemented by this daemon build; proxy is the only mode"
                    .into(),
            )),
            other => Err(UiHostError::BadRequest(format!(
                "invalid mode {other:?} (want proxy|vpn)"
            ))),
        }
    }
}

fn host_error(err: UiHostError) -> Response {
    match err {
        UiHostError::BadRequest(message) => {
            error_response(StatusCode::BAD_REQUEST, "BAD_REQUEST", message)
        }
        UiHostError::Conflict(message) => error_response(StatusCode::CONFLICT, "CONFLICT", message),
        UiHostError::Unsupported(message) => {
            error_response(StatusCode::NOT_IMPLEMENTED, "NOT_IMPLEMENTED", message)
        }
        UiHostError::Failed(message) => {
            error_response(StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL", message)
        }
    }
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct ConnectReq {
    server: String,
}

async fn ui_connect(State(state): State<AppState>, body: Bytes) -> Response {
    let req: ConnectReq = match decode_optional(&body) {
        Ok(req) => req,
        Err(err) => return super::v1_error(err),
    };
    let host = state.ui.clone();
    let server = req.server.trim().to_string();
    let result =
        tokio::task::spawn_blocking(move || host.connect((!server.is_empty()).then_some(server)))
            .await;
    match result {
        Ok(Ok(())) => json_response(StatusCode::ACCEPTED, &json!({"status": "connecting"})),
        Ok(Err(err)) => host_error(err),
        Err(err) => server_error(format!("connect task failed: {err}")),
    }
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct EmptyReq {}

async fn ui_disconnect(State(state): State<AppState>, body: Bytes) -> Response {
    if let Err(err) = decode_optional::<EmptyReq>(&body) {
        return super::v1_error(err);
    }
    let host = state.ui.clone();
    match tokio::task::spawn_blocking(move || host.disconnect()).await {
        Ok(Ok(())) => json_response(StatusCode::OK, &json!({"status": "disconnected"})),
        Ok(Err(err)) => host_error(err),
        Err(err) => server_error(format!("disconnect task failed: {err}")),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ModeReq {
    mode: String,
}

async fn ui_mode(State(state): State<AppState>, body: Bytes) -> Response {
    let req: ModeReq = match decode_required(&body) {
        Ok(req) => req,
        Err(err) => return super::v1_error(err),
    };
    let host = state.ui.clone();
    let mode = req.mode;
    let result = tokio::task::spawn_blocking(move || host.set_mode(&mode)).await;
    match result {
        Ok(Ok(mode)) => json_response(StatusCode::OK, &json!({"mode": mode})),
        Ok(Err(err)) => host_error(err),
        Err(err) => server_error(format!("mode task failed: {err}")),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AutostartReq {
    enabled: bool,
}

async fn ui_autostart_get(State(state): State<AppState>) -> Response {
    let host = state.ui.clone();
    match tokio::task::spawn_blocking(move || host.autostart()).await {
        Ok(Ok(enabled)) => json_response(StatusCode::OK, &json!({"enabled": enabled})),
        Ok(Err(err)) => host_error(err),
        Err(err) => server_error(format!("autostart task failed: {err}")),
    }
}

async fn ui_autostart_put(State(state): State<AppState>, body: Bytes) -> Response {
    let req: AutostartReq = match decode_required(&body) {
        Ok(req) => req,
        Err(err) => return super::v1_error(err),
    };
    let host = state.ui.clone();
    match tokio::task::spawn_blocking(move || host.set_autostart(req.enabled)).await {
        Ok(Ok(enabled)) => json_response(StatusCode::OK, &json!({"enabled": enabled})),
        Ok(Err(err)) => host_error(err),
        Err(err) => server_error(format!("autostart task failed: {err}")),
    }
}

async fn ui_open_config_dir(State(state): State<AppState>, body: Bytes) -> Response {
    if let Err(err) = decode_optional::<EmptyReq>(&body) {
        return super::v1_error(err);
    }
    let host = state.ui.clone();
    match tokio::task::spawn_blocking(move || host.open_config_dir()).await {
        Ok(Ok(opened)) => json_response(StatusCode::OK, &json!({"opened": opened})),
        Ok(Err(err)) => host_error(err),
        Err(err) => server_error(format!("open config dir task failed: {err}")),
    }
}

// ---------------------------------------------------------------------
// SSE: `/api/v1/ui/leases/events`
// ---------------------------------------------------------------------

#[derive(Deserialize, Default)]
#[serde(default)]
struct EventsQuery {
    since: Option<u64>,
}

struct EventStream(tokio::sync::mpsc::Receiver<Result<Bytes, Infallible>>);

impl Stream for EventStream {
    type Item = Result<Bytes, Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

async fn ui_leases_events(
    State(state): State<AppState>,
    Query(query): Query<EventsQuery>,
    headers: HeaderMap,
) -> Response {
    let header_cursor = headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok());
    let cursor = header_cursor.or(query.since).unwrap_or(0);
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, Infallible>>(64);
    tokio::spawn(stream_events(state, tx, cursor));
    let mut response_headers = HeaderMap::new();
    response_headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream"),
    );
    response_headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    response_headers.insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
    response_headers.insert(
        HeaderName::from_static("x-accel-buffering"),
        HeaderValue::from_static("no"),
    );
    (response_headers, Body::from_stream(EventStream(rx))).into_response()
}

fn sse_frame(id: u64, event: &str, data: &Value) -> Bytes {
    let data = serde_json::to_string(data).unwrap_or_else(|_| "{}".to_string());
    Bytes::from(format!("id: {id}\nevent: {event}\ndata: {data}\n\n"))
}

type SseSender = tokio::sync::mpsc::Sender<Result<Bytes, Infallible>>;

async fn send_event(tx: &SseSender, next_id: &mut u64, event: &str, data: &Value) -> bool {
    if tx.send(Ok(sse_frame(*next_id, event, data))).await.is_err() {
        return false;
    }
    *next_id = next_id.saturating_add(1);
    true
}

/// `stats.uptime_s` advances every second on its own; it is not a pool
/// transition, so change detection ignores it while the event still carries
/// the full snapshot.
fn pool_fingerprint(value: &Value) -> Value {
    let mut fingerprint = value.clone();
    if let Some(stats) = fingerprint.get_mut("stats").and_then(Value::as_object_mut) {
        stats.remove("uptime_s");
    }
    fingerprint
}

fn status_json(state: &AppState) -> Value {
    serde_json::to_value(status_snapshot(state)).unwrap_or(Value::Null)
}

fn lane_map(state: &AppState) -> HashMap<String, Value> {
    state
        .pool
        .snapshot()
        .lanes
        .into_iter()
        .map(|lane| {
            let id = lane.id.clone();
            (id, serde_json::to_value(lane).unwrap_or(Value::Null))
        })
        .collect()
}

fn lease_map(state: &AppState) -> HashMap<String, Value> {
    let Ok((leases, _)) = state.pool.live_leases() else {
        return HashMap::new();
    };
    leases
        .into_iter()
        .map(|lease| {
            let id = lease.lease_id.clone();
            (id, serde_json::to_value(lease).unwrap_or(Value::Null))
        })
        .collect()
}

type ActivityKey = (String, String, String, bool, String);

fn activity_key(entry: &ActivityEntry) -> ActivityKey {
    (
        entry.time.clone(),
        entry.action.clone(),
        entry.detail.clone(),
        entry.ok,
        entry.err.clone(),
    )
}

fn activity_after<'a>(
    entries: &'a [ActivityEntry],
    seen: Option<&ActivityKey>,
) -> &'a [ActivityEntry] {
    let Some(seen) = seen else {
        return entries;
    };
    match entries
        .iter()
        .rposition(|entry| &activity_key(entry) == seen)
    {
        Some(position) => &entries[position + 1..],
        // The ring rolled over since the last tick: everything present is new.
        None => entries,
    }
}

fn logs_after<'a>(logs: &'a [String], seen: Option<&str>) -> &'a [String] {
    let Some(seen) = seen else {
        return logs;
    };
    match logs.iter().rposition(|line| line == seen) {
        Some(position) => &logs[position + 1..],
        None => logs,
    }
}

async fn stream_events(state: AppState, tx: SseSender, cursor: u64) {
    let mut next_id = cursor.saturating_add(1);
    if tx
        .send(Ok(Bytes::from_static(b"retry: 3000\n\n")))
        .await
        .is_err()
    {
        return;
    }
    if cursor > 0 {
        // This stream has no durable backlog: any resume cursor is older than
        // what it can replay, so say so instead of silently skipping events.
        let gap = json!({"dropped_before": cursor, "oldest": next_id});
        if !send_event(&tx, &mut next_id, "gap", &gap).await {
            return;
        }
    }
    let mut status = status_json(&state);
    if !send_event(&tx, &mut next_id, "status", &status).await {
        return;
    }
    let mut pool = pool_value(&state);
    let mut pool_seen = pool_fingerprint(&pool);
    let mut lanes = lane_map(&state);
    let mut leases = lease_map(&state);
    let mut activity_seen: Option<ActivityKey> = state.control.activity(1).last().map(activity_key);
    let mut log_seen: Option<String> = state.control.logs(1).last().cloned();
    let mut last_sent = Instant::now();
    let mut tick = tokio::time::interval(SSE_TICK);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = tx.closed() => return,
        }
        if tx.is_closed() {
            return;
        }
        let now = Instant::now();
        let mut sent = false;

        let current_status = status_json(&state);
        if current_status != status {
            status = current_status;
            if !send_event(&tx, &mut next_id, "status", &status).await {
                return;
            }
            sent = true;
        }

        let current_pool = pool_value(&state);
        let current_pool_seen = pool_fingerprint(&current_pool);
        if current_pool_seen != pool_seen {
            pool = current_pool;
            pool_seen = current_pool_seen;
            if !send_event(&tx, &mut next_id, "pool", &pool).await {
                return;
            }
            sent = true;
        }

        let current_lanes = lane_map(&state);
        for (id, value) in &current_lanes {
            if lanes.get(id) != Some(value) {
                if !send_event(&tx, &mut next_id, "lane", value).await {
                    return;
                }
                sent = true;
            }
        }
        lanes = current_lanes;

        let current_leases = lease_map(&state);
        for (id, value) in &current_leases {
            if leases.get(id) != Some(value) {
                if !send_event(&tx, &mut next_id, "lease", value).await {
                    return;
                }
                sent = true;
            }
        }
        for (id, value) in &leases {
            if !current_leases.contains_key(id) {
                if !send_event(&tx, &mut next_id, "lease", value).await {
                    return;
                }
                sent = true;
            }
        }
        leases = current_leases;

        let activity = state.control.activity(200);
        for entry in activity_after(&activity, activity_seen.as_ref()) {
            if !send_event(
                &tx,
                &mut next_id,
                "activity",
                &serde_json::to_value(entry).unwrap_or(Value::Null),
            )
            .await
            {
                return;
            }
            sent = true;
        }
        if let Some(last) = activity.last() {
            activity_seen = Some(activity_key(last));
        }

        let logs = state.control.logs(200);
        for line in logs_after(&logs, log_seen.as_deref()) {
            if !send_event(
                &tx,
                &mut next_id,
                "log",
                &json!({"level": "info", "line": line}),
            )
            .await
            {
                return;
            }
            sent = true;
        }
        if let Some(last) = logs.last() {
            log_seen = Some(last.clone());
        }

        if sent {
            last_sent = now;
        }
        if now.duration_since(last_sent) >= SSE_KEEPALIVE {
            if tx
                .send(Ok(Bytes::from_static(b": keepalive\n\n")))
                .await
                .is_err()
            {
                return;
            }
            last_sent = now;
        }
    }
}
