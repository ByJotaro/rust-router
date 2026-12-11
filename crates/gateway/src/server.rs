//! OpenAI-compatible HTTP surface: `/v1/chat/completions` (stream and
//! non-stream) and `/v1/models`.
//!
//! The handler never parses with a size limit: the client's request is read
//! whole and forwarded whole. Streaming responses are relayed as they arrive;
//! only the non-stream tool filter and the think-only retry read a full body.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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
use rr_control::{
    data_plane_scopes, ControlStore, GlobalLimits, Idempotency, IdempotencyLookup, KeyAuthError,
    KeyRecord, KeyService, MemoryControlStore, NewKey, QuotaConfig, QuotaGate, QuotaGrant,
    QuotaLimits, Scope, SystemClock,
};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::{broadcast, mpsc};

use crate::error::GatewayError;
use crate::ledger::{Ledger, RequestRecord, ResponseRecord};
use crate::pool_client::PoolClient;
use crate::router::{
    usage_from_body, Config, ControlConfig, Router, UpstreamBody, UpstreamResponse,
    VirtualKeyConfig,
};
use crate::store_ledger::StoreLedger;
use crate::stream::{relay_non_sse, relay_sse, RelayOptions, RelayOutcome, SseSink};
use crate::tools::{
    declared_tool_names, fill_reasoning_as_answer, filter_declared_tool_calls,
    retry_body_after_empty, think_only_body,
};
use crate::ui_api::{self, ActiveGuard, GatewayMetrics, LogLevel, LogRing, UiEvent};

const THINK_ONLY_RETRIES: u32 = 2;

/// Last pool snapshot plus the honest reason it may be stale.
#[derive(Default)]
pub struct PoolState {
    pub view: crate::ui_api::PoolView,
    pub warning: Option<String>,
    pub configured: bool,
}

/// Optional key/quota/idempotency plane. Built once at startup; the memory
/// store is deliberate for the gateway process (the SQLite store owns durable
/// request/usage history, not live quota leases).
pub struct ControlPlane {
    pub keys: KeyService,
    pub quota: QuotaGate,
    pub idempotency: Option<Idempotency>,
    pub virtual_keys: usize,
}

#[derive(Clone, Debug)]
enum AuthKind {
    Admin,
    Key(KeyRecord),
}

/// Per-request control state. A keyed request owns a quota grant; an admin
/// request is admitted without consuming a virtual-key budget.
#[derive(Clone)]
struct ControlRequest {
    control: Arc<ControlPlane>,
    scope: String,
    request_hash: String,
    idem_key: Option<String>,
    grant: Option<QuotaGrant>,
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
    /// Virtual keys, quotas and idempotency. `None` keeps the legacy
    /// admin-token/`api_keys` authentication and unlimited requests.
    pub control: Option<Arc<ControlPlane>>,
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

fn build_control(
    cfg: &ControlConfig,
    virtual_keys: &[VirtualKeyConfig],
) -> Option<Arc<ControlPlane>> {
    let has_limits = cfg.global_requests_per_day.is_some()
        || cfg.global_tokens_per_day.is_some()
        || cfg.global_max_concurrency.is_some();
    if virtual_keys.is_empty() && cfg.idempotency_ttl_seconds == 0 && !has_limits {
        return None;
    }
    let store: Arc<dyn ControlStore> = Arc::new(MemoryControlStore::new());
    let clock = Arc::new(SystemClock);
    let keys = KeyService::new(store.clone(), clock.clone());
    for vk in virtual_keys {
        if vk.secret.trim().is_empty() {
            tracing::warn!(name = %vk.name, "virtual key has an empty secret; skipped");
            continue;
        }
        let spec = NewKey {
            name: if vk.name.trim().is_empty() {
                "virtual-key".to_string()
            } else {
                vk.name.clone()
            },
            scopes: data_plane_scopes(),
            models: vk.models.clone(),
            quota: QuotaLimits {
                requests_per_day: vk.requests_per_day,
                tokens_per_day: vk.tokens_per_day,
                max_concurrency: vk.max_concurrency,
            },
            ..NewKey::default()
        };
        if let Err(e) = keys.register(vk.secret.clone(), spec) {
            tracing::warn!(name = %vk.name, error = %e, "virtual key registration failed");
        }
    }
    let quota = QuotaGate::new(
        store.clone(),
        clock.clone(),
        QuotaConfig {
            global: GlobalLimits {
                requests_per_day: cfg.global_requests_per_day,
                tokens_per_day: cfg.global_tokens_per_day,
                max_concurrency: cfg.global_max_concurrency,
            },
            ..QuotaConfig::default()
        },
    );
    let idempotency = (cfg.idempotency_ttl_seconds > 0).then(|| {
        Idempotency::new(
            store,
            clock,
            Duration::from_secs(cfg.idempotency_ttl_seconds),
        )
    });
    tracing::info!(
        virtual_keys = virtual_keys.len(),
        idempotency = cfg.idempotency_ttl_seconds > 0,
        "gateway control plane enabled"
    );
    Some(Arc::new(ControlPlane {
        keys,
        quota,
        idempotency,
        virtual_keys: virtual_keys.len(),
    }))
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
        let admin_token = cfg.admin_token.clone().filter(|t| !t.trim().is_empty());
        let api_keys = cfg.api_keys.clone();
        let control = build_control(&cfg.control, &cfg.virtual_keys);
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
            control,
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
            .route("/v1/responses", post(responses))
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

    fn auth_required(&self) -> bool {
        self.admin_token.is_some()
            || !self.api_keys.is_empty()
            || self
                .control
                .as_ref()
                .is_some_and(|control| control.virtual_keys > 0)
    }

    fn bearer(headers: &HeaderMap) -> Option<&str> {
        let value = headers.get(AUTHORIZATION)?.to_str().ok()?;
        let token = value.strip_prefix("Bearer ").map(str::trim)?;
        (!token.is_empty()).then_some(token)
    }

    /// Authenticate a data-plane call. An unknown virtual key is a 401; a key
    /// that exists but lacks the scope/model is a 403. A control-store failure
    /// is a 502, never a silent allow.
    fn authenticate(
        &self,
        headers: &HeaderMap,
        scope: Scope,
        model: Option<&str>,
    ) -> Result<AuthKind, GatewayError> {
        if !self.auth_required() {
            return Ok(AuthKind::Admin);
        }
        let token = Self::bearer(headers)
            .ok_or_else(|| GatewayError::Unauthorized("missing bearer token".into()))?;
        if self.admin_token.as_deref() == Some(token) {
            return Ok(AuthKind::Admin);
        }
        let revoked = self
            .revoked_keys
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self
            .api_keys
            .iter()
            .any(|k| k == token && !revoked.contains(k))
        {
            return Ok(AuthKind::Admin);
        }
        drop(revoked);
        let Some(control) = &self.control else {
            return Err(GatewayError::Unauthorized("invalid API key".into()));
        };
        match control.keys.verify(token, scope, model) {
            Ok(record) => Ok(AuthKind::Key(record)),
            Err(KeyAuthError::Missing)
            | Err(KeyAuthError::Unknown)
            | Err(KeyAuthError::Disabled)
            | Err(KeyAuthError::Expired) => {
                Err(GatewayError::Unauthorized("invalid API key".into()))
            }
            Err(KeyAuthError::Scope { .. } | KeyAuthError::Model { .. }) => Err(
                GatewayError::Forbidden("API key cannot use this endpoint/model".into()),
            ),
            Err(KeyAuthError::Control(e)) => Err(GatewayError::Transport(format!(
                "control store failed: {e}"
            ))),
        }
    }

    /// Admit a keyed request, replay an idempotent non-stream result, and
    /// reserve the key's quota. `Ok(None)` means no control plane is active.
    fn begin_control(
        &self,
        auth: &AuthKind,
        headers: &HeaderMap,
        body: &[u8],
        stream: bool,
    ) -> Result<Option<ControlRequest>, Response> {
        let Some(control) = self.control.clone() else {
            return Ok(None);
        };
        let key = match auth {
            AuthKind::Admin => None,
            AuthKind::Key(record) => Some(record.clone()),
        };
        let scope = key
            .as_ref()
            .map(|k| k.id.as_str().to_string())
            .unwrap_or_else(|| "admin".to_string());
        let request_hash = rr_control::hash_request(body);
        let idem_key = if stream || control.idempotency.is_none() {
            None
        } else {
            headers
                .get("x-request-id")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_string)
                .or_else(|| Some(request_hash.clone()))
        };
        if let (Some(idem_key), Some(idem)) = (&idem_key, &control.idempotency) {
            match idem.lookup(&scope, idem_key, &request_hash) {
                Ok(IdempotencyLookup::Replay(record)) => {
                    let replay = Response::builder()
                        .status(StatusCode::from_u16(record.status).unwrap_or(StatusCode::OK))
                        .header(CONTENT_TYPE, record.content_type)
                        .header("x-idempotent-replay", "true")
                        .body(Body::from(record.body))
                        .map_err(|_| {
                            error_response(&GatewayError::Transport(
                                "replay response build failed".into(),
                            ))
                        })?;
                    return Err(replay);
                }
                Ok(IdempotencyLookup::Conflict { .. }) => {
                    return Err(error_response(&GatewayError::Upstream {
                        status: 409,
                        message: "idempotency key reused with a different body".into(),
                        retry_after: None,
                        attempts: 0,
                        retry_ms: 0,
                    }));
                }
                Ok(IdempotencyLookup::Miss) => {}
                Err(e) => {
                    return Err(error_response(&GatewayError::Transport(format!(
                        "idempotency lookup failed: {e}"
                    ))));
                }
            }
        }
        let grant = match key.as_ref() {
            Some(record) => match control.quota.reserve(record, estimate_tokens(body)) {
                Ok(grant) => Some(grant),
                Err(e) => {
                    return Err(error_response(&GatewayError::Upstream {
                        status: 429,
                        message: format!("account usage limit reached: {e}"),
                        retry_after: Some("30".into()),
                        attempts: 0,
                        retry_ms: 0,
                    }));
                }
            },
            None => None,
        };
        Ok(Some(ControlRequest {
            control,
            scope,
            request_hash,
            idem_key,
            grant,
        }))
    }
}

/// Conservative admission estimate: roughly four body bytes per prompt token
/// plus the output cap the caller asked for. The final commit uses the
/// upstream's real token counts.
fn estimate_tokens(body: &[u8]) -> u64 {
    let prompt = (body.len() as u64).saturating_div(4).saturating_add(1);
    let output = serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .and_then(|v| {
            v.get("max_completion_tokens")
                .or_else(|| v.get("max_tokens"))
                .or_else(|| v.get("max_output_tokens"))
                .and_then(serde_json::Value::as_u64)
        })
        .unwrap_or(1024);
    prompt.saturating_add(output)
}

impl ControlRequest {
    fn commit(&self, usage: &crate::stream::Usage) {
        if let Some(grant) = &self.grant {
            let actual = usage
                .prompt_tokens
                .max(0)
                .saturating_add(usage.completion_tokens.max(0)) as u64;
            if let Err(e) = self.control.quota.commit(grant, actual) {
                tracing::warn!(error = %e, "quota commit failed");
            }
        }
    }

    fn release(&self) {
        if let Some(grant) = &self.grant {
            if let Err(e) = self.control.quota.release(grant) {
                tracing::warn!(error = %e, "quota release failed");
            }
        }
    }

    fn remember(&self, status: u16, content_type: &str, body: &[u8]) {
        let (Some(idem), Some(key)) = (&self.control.idempotency, &self.idem_key) else {
            return;
        };
        if let Err(e) = idem.store(
            &self.scope,
            key,
            &self.request_hash,
            status,
            content_type,
            body.to_vec(),
        ) {
            tracing::warn!(error = %e, "idempotency store failed");
        }
    }
}

#[derive(Deserialize)]
struct ChatRequest {
    model: String,
    #[serde(default)]
    stream: bool,
}

async fn chat_completions(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    // Capture headers before consuming the request body: key scope and model
    // allowlists need the parsed model, while idempotency needs the headers.
    let headers = req.headers().clone();
    let rid = headers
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
    let auth = match gw.authenticate(&headers, Scope::Chat, Some(&parsed.model)) {
        Ok(auth) => auth,
        Err(e) => return error_response(&e),
    };
    let control = match gw.begin_control(&auth, &headers, &body, parsed.stream) {
        Ok(control) => control,
        Err(response) => return response,
    };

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
    let first = match gw
        .router
        .call(&id, &parsed.model, body.clone(), parsed.stream)
        .await
    {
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
            if let Some(control) = &control {
                control.release();
            }
            return error_response(&e);
        }
    };

    if parsed.stream {
        stream_response(
            gw,
            id,
            parsed.model,
            body,
            declared,
            first,
            started,
            active,
            control,
        )
    } else {
        non_stream_response(
            gw,
            id,
            parsed.model,
            body,
            declared,
            first,
            started,
            active,
            control,
        )
        .await
    }
}

#[allow(clippy::too_many_arguments)]
fn stream_response(
    gw: Arc<Gateway>,
    id: String,
    model: String,
    body: Bytes,
    declared: Option<std::collections::HashSet<String>>,
    first: UpstreamResponse,
    started: Instant,
    active: ActiveGuard,
    control: Option<ControlRequest>,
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
                match router.call(&task_id, &task_model, retry_body, true).await {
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
            if errored {
                LogLevel::Error
            } else {
                LogLevel::Info
            },
            "gateway",
            format!(
                "{task_id} stream done provider={provider} tokens={}/{}",
                usage.prompt_tokens, usage.completion_tokens
            ),
        );
        if let Some(control) = &control {
            if errored {
                control.release();
            } else {
                control.commit(&usage);
            }
        }
        drop(active);
    });

    let stream = futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx));
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/event-stream")
        .header(CACHE_CONTROL, "no-cache")
        .header(CONNECTION, "keep-alive")
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| {
            error_response(&GatewayError::Transport("response build failed".into()))
        })
}

#[allow(clippy::too_many_arguments)]
async fn non_stream_response(
    gw: Arc<Gateway>,
    id: String,
    model: String,
    body: Bytes,
    declared: Option<std::collections::HashSet<String>>,
    first: UpstreamResponse,
    started: Instant,
    active: ActiveGuard,
    control: Option<ControlRequest>,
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
                if let Some(control) = &control {
                    control.release();
                }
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
                    if let Some(control) = &control {
                        control.release();
                    }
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
        if let Some(control) = &control {
            control.commit(&usage);
            control.remember(resp.status, "application/json", &data);
        }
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
        return builder.body(Body::from(data)).unwrap_or_else(|_| {
            error_response(&GatewayError::Transport("response build failed".into()))
        });
    }
    let err = GatewayError::Transport("non-stream retry loop exhausted".into());
    gw.metrics.record(started.elapsed(), 0, 0, true);
    gw.emit_stats();
    gw.log(
        LogLevel::Error,
        "gateway",
        format!("{id} failed: {}", err.message()),
    );
    if let Some(control) = &control {
        control.release();
    }
    drop(active);
    error_response(&err)
}

/// Parse a Responses request, translate it to the chat wire shape and route it
/// through the same provider path as `/v1/chat/completions`. Responses clients
/// get Responses envelopes and SSE events back, never a chat-shaped body.
async fn responses(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    let headers = req.headers().clone();
    let rid = headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let body = match to_bytes(req.into_body(), usize::MAX).await {
        Ok(b) => b,
        Err(e) => {
            return error_response(&GatewayError::BadRequest(format!(
                "failed to read request body: {e}"
            )))
        }
    };
    let parsed = match rr_responses::parse_request(&body) {
        Ok(r) => r,
        Err(e) => return error_response(&GatewayError::BadRequest(e.to_string())),
    };
    let model = parsed.model.clone().unwrap_or_default();
    if model.trim().is_empty() {
        return error_response(&GatewayError::BadRequest(
            "field 'model' is required".into(),
        ));
    }
    let auth = match gw.authenticate(&headers, Scope::Responses, Some(&model)) {
        Ok(auth) => auth,
        Err(e) => {
            return responses_error_response(
                &rr_responses::ResponseContext::from_request(&parsed),
                &e,
            )
        }
    };
    let stream = parsed.stream();
    let chat_body = match rr_responses::to_chat(
        &parsed,
        &rr_responses::ChatRequestOptions {
            force_stream: stream,
            max_tokens_field: rr_responses::MaxTokensField::MaxCompletionTokens,
        },
    ) {
        Ok(v) => Bytes::from(rr_responses::json_bytes(&v)),
        Err(e) => return error_response(&GatewayError::BadRequest(e.to_string())),
    };
    let ctx = rr_responses::ResponseContext::from_request(&parsed);
    let control = match gw.begin_control(&auth, &headers, &body, stream) {
        Ok(control) => control,
        Err(response) => return response,
    };

    let id = gw.next_id();
    let started = Instant::now();
    let active = gw.metrics.begin();
    gw.log(
        LogLevel::Info,
        "gateway",
        format!(
            "{id} responses model={model} stream={stream} body_bytes={}",
            body.len()
        ),
    );
    gw.ledger.request(RequestRecord {
        id: id.clone(),
        rid,
        method: "POST".into(),
        path: "/v1/responses".into(),
        model: model.clone(),
        stream,
        body: chat_body.clone(),
    });

    let declared = declared_tool_names(&chat_body);
    let first = match gw.router.call(&id, &model, chat_body.clone(), stream).await {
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
            if let Some(control) = &control {
                control.release();
            }
            return responses_error_response(&ctx, &e);
        }
    };

    if stream {
        responses_stream(gw, id, ctx, first, started, active, control)
    } else {
        responses_non_stream(
            gw, id, model, chat_body, declared, ctx, first, started, active, control,
        )
        .await
    }
}

fn responses_error_response(ctx: &rr_responses::ResponseContext, err: &GatewayError) -> Response {
    let doc = rr_responses::error_response_document(ctx, "upstream_error", &err.message());
    let (status, _, _) = err.http_parts();
    Response::builder()
        .status(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY))
        .header(CONTENT_TYPE, "application/json")
        .body(Body::from(doc.to_string()))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

fn responses_stream(
    gw: Arc<Gateway>,
    id: String,
    ctx: rr_responses::ResponseContext,
    first: UpstreamResponse,
    started: Instant,
    active: ActiveGuard,
    control: Option<ControlRequest>,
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
    let ledger = gw.ledger.clone();
    let task_id = id.clone();
    let provider = first.provider.clone();
    tokio::spawn(async move {
        let mut sink = ChannelSink { tx };
        let mut translator = rr_responses::ChatToResponsesStream::new(ctx.clone());
        let mut errored = false;
        let resp = first;
        for frame in translator.start() {
            if sink.raw(&frame).is_err() {
                return;
            }
        }
        if resp.is_sse() {
            match resp.body {
                UpstreamBody::Stream(mut stream) => {
                    use futures_util::StreamExt;
                    while let Some(item) = stream.next().await {
                        match item {
                            Ok(chunk) => {
                                for frame in translator.push(&chunk) {
                                    if sink.raw(&frame).is_err() {
                                        return;
                                    }
                                }
                                if translator.is_terminal() {
                                    break;
                                }
                            }
                            Err(e) => {
                                let doc = rr_responses::error_response_document(
                                    &ctx,
                                    "upstream_error",
                                    &format!("upstream stream failed: {e}"),
                                );
                                let _ =
                                    sink.raw(&rr_responses::event_frame("response.failed", &doc));
                                errored = true;
                                break;
                            }
                        }
                    }
                }
                UpstreamBody::Bytes(bytes) => {
                    for frame in translator.push(&bytes) {
                        if sink.raw(&frame).is_err() {
                            return;
                        }
                    }
                }
            }
        } else {
            let bytes = match resp.body.collect().await {
                Ok(b) => b,
                Err(e) => {
                    let doc = rr_responses::error_response_document(
                        &ctx,
                        "upstream_error",
                        &format!("upstream response read failed: {e}"),
                    );
                    let _ = sink.raw(&rr_responses::event_frame("response.failed", &doc));
                    errored = true;
                    Bytes::new()
                }
            };
            if !errored {
                for frame in translator.push_json_completion(&bytes) {
                    if sink.raw(&frame).is_err() {
                        return;
                    }
                }
            }
        }
        if !errored {
            for frame in translator.finish() {
                if sink.raw(&frame).is_err() {
                    return;
                }
            }
        }
        let usage = translator
            .usage()
            .map(|u| crate::stream::Usage {
                prompt_tokens: u.input_tokens,
                completion_tokens: u.output_tokens,
                total_tokens: u.total_tokens,
                ..Default::default()
            })
            .unwrap_or_default();
        ledger.usage(&task_id, &usage);
        gw.metrics.record(
            started.elapsed(),
            usage.prompt_tokens.max(0) as u64,
            usage.completion_tokens.max(0) as u64,
            errored,
        );
        gw.emit_stats();
        gw.log(
            if errored {
                LogLevel::Error
            } else {
                LogLevel::Info
            },
            "gateway",
            format!(
                "{task_id} responses stream done provider={provider} tokens={}/{}",
                usage.prompt_tokens, usage.completion_tokens
            ),
        );
        if let Some(control) = &control {
            if errored {
                control.release();
            } else {
                control.commit(&usage);
            }
        }
        drop(active);
    });
    let stream = futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx));
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/event-stream")
        .header(CACHE_CONTROL, "no-cache")
        .header(CONNECTION, "keep-alive")
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| {
            error_response(&GatewayError::Transport("response build failed".into()))
        })
}

#[allow(clippy::too_many_arguments)]
async fn responses_non_stream(
    gw: Arc<Gateway>,
    id: String,
    model: String,
    body: Bytes,
    declared: Option<HashSet<String>>,
    ctx: rr_responses::ResponseContext,
    first: UpstreamResponse,
    started: Instant,
    active: ActiveGuard,
    control: Option<ControlRequest>,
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
                if let Some(control) = &control {
                    control.release();
                }
                return responses_error_response(&ctx, &err);
            }
        };
        let data = filter_declared_tool_calls(&data, declared.as_ref()).into_owned();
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
                    if let Some(control) = &control {
                        control.release();
                    }
                    return responses_error_response(&ctx, &e);
                }
            }
        }
        let out = match rr_responses::chat_completion_to_response(&data, &ctx) {
            Ok(v) => v,
            Err(e) => {
                let err = GatewayError::Transport(format!("Responses translation failed: {e}"));
                gw.metrics.record(started.elapsed(), 0, 0, true);
                gw.emit_stats();
                record_error(&gw, &id, &err);
                if let Some(control) = &control {
                    control.release();
                }
                return responses_error_response(&ctx, &err);
            }
        };
        let out = out.to_string();
        gw.ledger.response(
            &id,
            ResponseRecord {
                status: resp.status,
                headers: vec![("content-type".into(), "application/json".into())],
                streamed: false,
                body: Bytes::from(out.clone()),
            },
        );
        let usage = usage_from_body(&data).unwrap_or_default();
        gw.ledger.usage(&id, &usage);
        let (tokens_in, tokens_out) = (
            usage.prompt_tokens.max(0) as u64,
            usage.completion_tokens.max(0) as u64,
        );
        if let Some(control) = &control {
            control.commit(&usage);
            control.remember(resp.status, "application/json", out.as_bytes());
        }
        gw.metrics
            .record(started.elapsed(), tokens_in, tokens_out, false);
        gw.emit_stats();
        gw.log(
            LogLevel::Info,
            "gateway",
            format!(
                "{id} responses done model={model} provider={} tokens={tokens_in}/{tokens_out}",
                resp.provider
            ),
        );
        drop(active);
        return Response::builder()
            .status(StatusCode::from_u16(resp.status).unwrap_or(StatusCode::OK))
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(out))
            .unwrap_or_else(|_| {
                error_response(&GatewayError::Transport("response build failed".into()))
            });
    }
    let err = GatewayError::Transport("Responses non-stream retry loop exhausted".into());
    gw.metrics.record(started.elapsed(), 0, 0, true);
    gw.emit_stats();
    if let Some(control) = &control {
        control.release();
    }
    drop(active);
    responses_error_response(&ctx, &err)
}

async fn models(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(e) = gw.authenticate(req.headers(), Scope::Models, None) {
        return error_response(&e);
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
