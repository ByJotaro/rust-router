//! OpenAI-compatible HTTP surface: `/v1/chat/completions` (stream and
//! non-stream) and `/v1/models`.
//!
//! The handler never parses with a size limit: the client's request is read
//! whole and forwarded whole. Streaming responses are relayed as they arrive;
//! only the non-stream tool filter and the think-only retry read a full body.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use axum::body::{to_bytes, Body};
use axum::extract::{Request, State};
use axum::http::header::{AUTHORIZATION, CACHE_CONTROL, CONNECTION, CONTENT_TYPE, RETRY_AFTER};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::{get, post};
use axum::Router as AxumRouter;
use bytes::Bytes;
use http_body_util::Full;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client as HyperClient;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::{broadcast, mpsc};

use crate::error::GatewayError;
use crate::ledger::{Ledger, RequestRecord, ResponseRecord};
use crate::pool_client::PoolClient;
use crate::router::{usage_from_body, Config, Router, UpstreamBody, UpstreamResponse};
use crate::store_ledger::StoreLedger;
use crate::stream::{relay_non_sse, relay_sse, RelayOptions, RelayOutcome, SseSink};
use crate::tools::{
    declared_tool_names, fill_reasoning_as_answer, filter_declared_tool_calls,
    retry_body_after_empty, think_only_body,
};
use crate::ui_api::{self, ActiveGuard, GatewayMetrics, LogLevel, LogRing, UiEvent};

const THINK_ONLY_RETRIES: u32 = 2;

/// Last pool snapshot plus the honest reason it may be stale.
pub struct PoolState {
    pub view: crate::ui_api::PoolView,
    pub warning: Option<String>,
    pub configured: bool,
}

impl Default for PoolState {
    fn default() -> Self {
        Self {
            view: crate::ui_api::PoolView::default(),
            warning: None,
            configured: false,
        }
    }
}

pub struct Gateway {
    pub router: Arc<Router>,
    pub ledger: Arc<dyn Ledger>,
    pub store: Option<Arc<StoreLedger>>,
    pub pool: Option<Arc<PoolClient>>,
    pub pool_state: Mutex<PoolState>,
    pub admin_token: Option<String>,
    /// Token accepted by the UI listener only. Defaults to `admin_token`.
    pub ui_token: Option<String>,
    pub api_keys: Vec<String>,
    /// Admin/UI listener (separate from the OpenAI listener).
    pub ui_listen: Option<String>,
    pub data_root: String,
    pub metrics: Arc<GatewayMetrics>,
    pub logs: Arc<LogRing>,
    pub events: broadcast::Sender<UiEvent>,
    pub(crate) revoked_keys: Mutex<HashSet<String>>,
    pub(crate) client: HyperClient<HttpConnector, Full<Bytes>>,
    counter: AtomicU64,
}

impl Gateway {
    pub fn new(cfg: Config, ledger: Arc<dyn Ledger>) -> Arc<Self> {
        Self::build(cfg, ledger, None, None)
    }

    /// SQLite-backed totals in the panel, with the same router contract.
    pub fn new_with_store(
        cfg: Config,
        ledger: Arc<dyn Ledger>,
        store: Option<Arc<StoreLedger>>,
    ) -> Arc<Self> {
        Self::build(cfg, ledger, store, None)
    }

    /// Test hook: inject a router already carrying gate clients and a pool.
    pub fn new_with_router(
        cfg: Config,
        ledger: Arc<dyn Ledger>,
        store: Option<Arc<StoreLedger>>,
        router: Router,
    ) -> Arc<Self> {
        Self::build(cfg, ledger, store, Some(router))
    }

    fn build(
        cfg: Config,
        ledger: Arc<dyn Ledger>,
        store: Option<Arc<StoreLedger>>,
        router: Option<Router>,
    ) -> Arc<Self> {
        let admin_token = cfg
            .admin_token
            .clone()
            .filter(|t| !t.trim().is_empty());
        let api_keys = cfg.api_keys.clone();
        let ui_token = cfg
            .ui_token
            .clone()
            .filter(|t| !t.trim().is_empty())
            .or_else(|| admin_token.clone());
        let ui_listen = cfg.ui_listen.clone();
        let data_root = cfg.data_root.clone();
        let (events, _) = broadcast::channel(1024);
        let injected_pool = router.as_ref().and_then(|r| r.pool().cloned());
        let pool = injected_pool.or_else(|| {
            cfg.pool_url
                .as_ref()
                .filter(|u| !u.trim().is_empty())
                .map(|url| PoolClient::new(url.clone(), cfg.pool_token.clone()))
        });
        let router = router.unwrap_or_else(|| {
            let r = Router::new(cfg.clone(), ledger.clone());
            match &pool {
                Some(pool) => r.with_pool(pool.clone()),
                None => r,
            }
        });
        let mut pool_state = PoolState::default();
        if pool.is_some() {
            pool_state.configured = true;
        } else if !cfg.pool_static.is_empty() {
            let out = PoolClient::static_view(&cfg.pool_static);
            pool_state.view = out.view;
            pool_state.warning = out.warning;
            pool_state.configured = true;
        }
        Arc::new(Self {
            router: Arc::new(router),
            ledger,
            store,
            pool,
            pool_state: Mutex::new(pool_state),
            admin_token,
            ui_token,
            api_keys,
            ui_listen,
            data_root,
            metrics: Arc::new(GatewayMetrics::new()),
            logs: Arc::new(LogRing::default()),
            events,
            revoked_keys: Mutex::new(HashSet::new()),
            client: ui_api::new_http_client(),
            counter: AtomicU64::new(1),
        })
    }

    /// Authenticated panel API router (mount on the UI listener).
    pub fn ui_app(self: &Arc<Self>) -> AxumRouter {
        ui_api::router(self.clone())
    }

    pub fn app(self: &Arc<Self>) -> AxumRouter {
        AxumRouter::new()
            .route("/v1/chat/completions", post(chat_completions))
            .route("/v1/models", get(models))
            .route("/healthz", get(|| async { "ok" }))
            .with_state(self.clone())
    }

    fn next_id(&self) -> String {
        let ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);
        let n = self.counter.fetch_add(1, Ordering::Relaxed);
        format!("gw-{ms}-{n}")
    }

    fn authorized(&self, headers: &HeaderMap) -> bool {
        if self.admin_token.is_none() && self.api_keys.is_empty() {
            return true;
        }
        let Some(value) = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok()) else {
            return false;
        };
        let Some(token) = value.strip_prefix("Bearer ").map(str::trim) else {
            return false;
        };
        if token.is_empty() {
            return false;
        }
        if self.admin_token.as_deref() == Some(token) {
            return true;
        }
        let revoked = self
            .revoked_keys
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.api_keys
            .iter()
            .any(|k| k == token && !revoked.contains(k))
    }
}

#[derive(Deserialize)]
struct ChatRequest {
    model: String,
    #[serde(default)]
    stream: bool,
}

async fn chat_completions(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    // Auth first: reject unknown callers before reading a large body.
    if !gw.authorized(req.headers()) {
        let err = GatewayError::Unauthorized("missing bearer token".into());
        return error_response(&err);
    }
    let rid = req
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let body = match to_bytes(req.into_body(), usize::MAX).await {
        Ok(b) => b,
        Err(e) => {
            let err = GatewayError::BadRequest(format!("failed to read request body: {e}"));
            return error_response(&err);
        }
    };
    let parsed: ChatRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => {
            let err = GatewayError::BadRequest(format!("request body is not valid JSON: {e}"));
            return error_response(&err);
        }
    };
    if parsed.model.trim().is_empty() {
        let err = GatewayError::BadRequest("field 'model' is required".into());
        return error_response(&err);
    }

    let id = gw.next_id();
    let started = Instant::now();
    let active = gw.metrics.begin();
    gw.log(
        LogLevel::Info,
        "gateway",
        format!(
            "{id} model={} stream={} body_bytes={}",
            parsed.model,
            parsed.stream,
            body.len()
        ),
    );
    gw.ledger.request(RequestRecord {
        id: id.clone(),
        rid,
        method: "POST".into(),
        path: "/v1/chat/completions".into(),
        model: parsed.model.clone(),
        stream: parsed.stream,
        body: body.clone(),
    });

    let declared = declared_tool_names(&body);
    let first = match gw.router.call(&id, &parsed.model, body.clone(), parsed.stream).await {
        Ok(r) => r,
        Err(e) => {
            gw.metrics.record(started.elapsed(), 0, 0, true);
            gw.emit_stats();
            gw.log(
                LogLevel::Error,
                "gateway",
                format!("{id} upstream error: {}", e.message()),
            );
            record_error(&gw, &id, &e);
            return error_response(&e);
        }
    };

    if parsed.stream {
        stream_response(gw, id, parsed.model, body, declared, first, started, active)
    } else {
        non_stream_response(gw, id, parsed.model, body, declared, first, started, active).await
    }
}

fn stream_response(
    gw: Arc<Gateway>,
    id: String,
    model: String,
    body: Bytes,
    declared: Option<std::collections::HashSet<String>>,
    first: UpstreamResponse,
    started: Instant,
    active: ActiveGuard,
) -> Response {
    gw.ledger.response(
        &id,
        ResponseRecord {
            status: 200,
            headers: vec![("content-type".into(), "text/event-stream".into())],
            streamed: true,
            body: Bytes::new(),
        },
    );

    let (tx, mut rx) = mpsc::unbounded_channel::<Result<Bytes, std::io::Error>>();
    let router = gw.router.clone();
    let ledger = gw.ledger.clone();
    let task_id = id.clone();
    let task_model = model.clone();
    let provider = first.provider.clone();
    tokio::spawn(async move {
        let mut sink = ChannelSink { tx };
        let mut resp = first;
        let mut suppress_reasoning = false;
        let mut usage = crate::stream::Usage::default();
        let mut errored = false;
        'attempts: for attempt in 0..=THINK_ONLY_RETRIES {
            let final_attempt = attempt >= THINK_ONLY_RETRIES;
            let opts = RelayOptions {
                final_attempt,
                reasoning_as_answer: false,
                allowed_tools: declared.as_ref(),
                suppress_reasoning,
            };
            let outcome = relay_one(resp, &mut sink, opts).await;
            if outcome.think_only && !final_attempt {
                let retry_body = Bytes::from(retry_body_after_empty(&body));
                match router
                    .call(&task_id, &task_model, retry_body, true)
                    .await
                {
                    Ok(next) => {
                        resp = next;
                        suppress_reasoning = true;
                        continue;
                    }
                    Err(e) => {
                        // SSE headers are already on the wire: an empty stop
                        // would read as a completed turn. Name the failure.
                        let payload = json!({"error": {"type": "upstream_retry_failed", "message": e.message()}});
                        let _ = sink.event(payload.to_string().as_bytes());
                        let _ = sink.event(b"[DONE]");
                        errored = true;
                        break 'attempts;
                    }
                }
            }
            usage = outcome.usage;
            break;
        }
        // Always close the ledger turn, even without usage in the stream: the
        // SQLite row must not stay pending after the body ends.
        ledger.usage(&task_id, &usage);
        gw.metrics.record(
            started.elapsed(),
            usage.prompt_tokens.max(0) as u64,
            usage.completion_tokens.max(0) as u64,
            errored,
        );
        gw.emit_stats();
        gw.log(
            if errored { LogLevel::Error } else { LogLevel::Info },
            "gateway",
            format!(
                "{task_id} stream done provider={provider} tokens={}/{}",
                usage.prompt_tokens, usage.completion_tokens
            ),
        );
        drop(active);
    });

    let stream = futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx));
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/event-stream")
        .header(CACHE_CONTROL, "no-cache")
        .header(CONNECTION, "keep-alive")
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| error_response(&GatewayError::Transport("response build failed".into())))
}

async fn non_stream_response(
    gw: Arc<Gateway>,
    id: String,
    model: String,
    body: Bytes,
    declared: Option<std::collections::HashSet<String>>,
    first: UpstreamResponse,
    started: Instant,
    active: ActiveGuard,
) -> Response {
    let mut resp = first;
    for attempt in 0..=THINK_ONLY_RETRIES {
        let final_attempt = attempt >= THINK_ONLY_RETRIES;
        let raw = std::mem::replace(&mut resp.body, UpstreamBody::Bytes(Bytes::new()));
        let data = match raw.collect().await {
            Ok(b) => b,
            Err(e) => {
                let err = GatewayError::Transport(e);
                gw.metrics.record(started.elapsed(), 0, 0, true);
                gw.emit_stats();
                gw.log(
                    LogLevel::Error,
                    "gateway",
                    format!("{id} response read failed: {}", err.message()),
                );
                record_error(&gw, &id, &err);
                return error_response(&err);
            }
        };
        // Filter BEFORE the think-only decision: a body whose only output was
        // an undeclared call becomes empty after the drop and must retry.
        let mut data = filter_declared_tool_calls(&data, declared.as_ref()).into_owned();
        if final_attempt {
            // A final reasoning-only answer must not reach the client as an
            // empty stop; the model's own words keep the turn usable.
            data = fill_reasoning_as_answer(&data);
        }
        if !final_attempt && think_only_body(&data) {
            let retry_body = Bytes::from(retry_body_after_empty(&body));
            match gw.router.call(&id, &model, retry_body, false).await {
                Ok(next) => {
                    resp = next;
                    continue;
                }
                Err(e) => {
                    gw.metrics.record(started.elapsed(), 0, 0, true);
                    gw.emit_stats();
                    gw.log(
                        LogLevel::Error,
                        "gateway",
                        format!("{id} retry error: {}", e.message()),
                    );
                    record_error(&gw, &id, &e);
                    return error_response(&e);
                }
            }
        }

        gw.ledger.response(
            &id,
            ResponseRecord {
                status: resp.status,
                headers: resp.headers.clone(),
                streamed: false,
                body: Bytes::from(data.clone()),
            },
        );
        let usage = usage_from_body(&data).unwrap_or_default();
        gw.ledger.usage(&id, &usage);
        let (tokens_in, tokens_out) = (
            usage.prompt_tokens.max(0) as u64,
            usage.completion_tokens.max(0) as u64,
        );
        gw.metrics
            .record(started.elapsed(), tokens_in, tokens_out, false);
        gw.emit_stats();
        gw.log(
            LogLevel::Info,
            "gateway",
            format!(
                "{id} done model={model} provider={} tokens={tokens_in}/{tokens_out}",
                resp.provider
            ),
        );
        let mut builder = Response::builder()
            .status(StatusCode::from_u16(resp.status).unwrap_or(StatusCode::OK))
            .header(CONTENT_TYPE, "application/json");
        if let Some(ra) = resp.retry_after.as_deref() {
            builder = builder.header(RETRY_AFTER, ra);
        }
        return builder
            .body(Body::from(data))
            .unwrap_or_else(|_| error_response(&GatewayError::Transport("response build failed".into())));
    }
    let err = GatewayError::Transport("non-stream retry loop exhausted".into());
    gw.metrics.record(started.elapsed(), 0, 0, true);
    gw.emit_stats();
    gw.log(
        LogLevel::Error,
        "gateway",
        format!("{id} failed: {}", err.message()),
    );
    drop(active);
    error_response(&err)
}

async fn models(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if !gw.authorized(req.headers()) {
        return error_response(&GatewayError::Unauthorized("missing bearer token".into()));
    }
    let created = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let data: Vec<serde_json::Value> = gw
        .router
        .models()
        .into_iter()
        .map(|id| {
            json!({
                "id": id,
                "object": "model",
                "created": created,
                "owned_by": "ai-router",
            })
        })
        .collect();
    let body = json!({"object": "list", "data": data});
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}

/// Relay one upstream response into the SSE sink. A non-SSE body (a provider
/// that ignored `stream:true`) is converted to delta chunks.
async fn relay_one(
    resp: UpstreamResponse,
    sink: &mut dyn SseSink,
    opts: RelayOptions<'_>,
) -> RelayOutcome {
    if resp.is_sse() {
        match resp.body {
            UpstreamBody::Stream(s) => relay_sse(s, sink, opts).await,
            UpstreamBody::Bytes(b) => relay_non_sse(&b, sink, opts.allowed_tools),
        }
    } else {
        let final_attempt = opts.final_attempt;
        let allowed = opts.allowed_tools;
        let collected = resp.body.collect().await;
        match collected {
            Ok(b) => relay_non_sse(&b, sink, allowed),
            Err(_) if !final_attempt => RelayOutcome {
                usage: Default::default(),
                think_only: true,
            },
            Err(_) => {
                let _ = sink.event(br#"{"choices":[{"delta":{},"finish_reason":"stop"}]}"#);
                let _ = sink.event(b"[DONE]");
                RelayOutcome::default()
            }
        }
    }
}

struct ChannelSink {
    tx: mpsc::UnboundedSender<Result<Bytes, std::io::Error>>,
}

impl SseSink for ChannelSink {
    fn event(&mut self, payload: &[u8]) -> Result<(), String> {
        let mut framed = Vec::with_capacity(payload.len() + 8);
        framed.extend_from_slice(b"data: ");
        framed.extend_from_slice(payload);
        framed.extend_from_slice(b"\n\n");
        self.tx
            .send(Ok(Bytes::from(framed)))
            .map_err(|_| "client closed".to_string())
    }

    fn raw(&mut self, bytes: &[u8]) -> Result<(), String> {
        self.tx
            .send(Ok(Bytes::copy_from_slice(bytes)))
            .map_err(|_| "client closed".to_string())
    }
}

fn record_error(gw: &Gateway, id: &str, err: &GatewayError) {
    let (status, _, _) = err.http_parts();
    gw.ledger.response(
        id,
        ResponseRecord {
            status,
            headers: vec![("content-type".into(), "application/json".into())],
            streamed: false,
            body: Bytes::from(err.message()),
        },
    );
}

fn error_response(err: &GatewayError) -> Response {
    let (status, code, typ) = err.http_parts();
    let body = json!({
        "error": {
            "message": err.message(),
            "type": typ,
            "code": code,
        }
    });
    let mut builder = Response::builder()
        .status(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY))
        .header(CONTENT_TYPE, "application/json");
    if let Some(ra) = err.client_retry_after() {
        builder = builder.header(RETRY_AFTER, ra);
    }
    builder
        .body(Body::from(body.to_string()))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

/// Bind `listen` and serve the gateway until the process stops.
pub async fn serve(listen: &str, gateway: Arc<Gateway>) -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind(listen).await?;
    tracing::info!(listen, "gateway listening");
    axum::serve(listener, gateway.app()).await
}

/// Bind the admin/UI listener and serve the authenticated panel API.
pub async fn serve_ui(listen: &str, gateway: Arc<Gateway>) -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind(listen).await?;
    serve_ui_listener(listener, gateway).await
}

/// Serve the panel API on an already-bound listener (fail-fast startup).
pub async fn serve_ui_listener(
    listener: tokio::net::TcpListener,
    gateway: Arc<Gateway>,
) -> std::io::Result<()> {
    let addr = listener.local_addr()?;
    tracing::info!(addr = %addr, "ui api listening");
    axum::serve(listener, gateway.ui_app()).await
}
