//! OpenAI-compatible HTTP surface: `/v1/chat/completions`, `/v1/responses`
//! (plus the `/responses` alias), and `/v1/models`.
//!
//! Every data-plane request body is capped at 64 MiB, the same cap Go's
//! gateway enforces (`io.LimitReader(r.Body, 64<<20)` plus an explicit 413),
//! and a caller without a bearer token is refused before the body is read.
//! Streaming responses are relayed as they arrive; only the non-stream tool
//! filter and the think-only retry read a full upstream body.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::{to_bytes, Body};
use axum::extract::{Request, State};
use axum::http::header::{AUTHORIZATION, CACHE_CONTROL, CONNECTION, CONTENT_TYPE, RETRY_AFTER};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{get, post};
use axum::Router as AxumRouter;
use bytes::Bytes;
use http_body_util::{Full, LengthLimitError};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client as HyperClient;
use rr_control::{
    data_plane_scopes, ControlStore, GlobalLimits, Idempotency, IdempotencyLookup, KeyAuthError,
    KeyId, KeyRecord, KeyService, MemoryControlStore, NewKey, QuotaConfig, QuotaGate, QuotaGrant,
    QuotaLimits, Scope, SystemClock,
};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::mpsc;

use crate::error::GatewayError;
use crate::ledger::{Ledger, Price, RequestRecord, ResponseRecord};
use crate::pool_client::PoolClient;
use crate::router::{
    usage_from_body, Config, ControlConfig, PriceConfig, Router, UpstreamBody, UpstreamResponse,
    VirtualKeyConfig,
};
use crate::store_ledger::StoreLedger;
use crate::stream::{
    chunk_has_data, first_event_keepalive_timeout, first_event_timeout, relay_non_sse, relay_sse,
    RelayOptions, RelayOutcome, SseSink, StreamWatchdog,
};
use crate::tools::{
    declared_tool_names, fill_reasoning_as_answer, filter_declared_tool_calls,
    retry_body_after_empty, think_only_body,
};
use crate::ui_api::{self, ActiveGuard, EventHub, GatewayMetrics, LogLevel, LogRing, StatusGate};

const THINK_ONLY_RETRIES: u32 = 2;
/// Extra attempts on a fresh lane when an upstream 200 sends no first SSE event.
const FIRST_EVENT_RETRIES: u32 = 2;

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
    pub store: Arc<dyn ControlStore>,
    pub keys: KeyService,
    pub quota: QuotaGate,
    pub idempotency: Option<Idempotency>,
    pub virtual_keys: usize,
    /// USD price per provider million tokens, copied from `Config.prices`.
    /// Used only to charge the per-key spend budget; the ledger owns the
    /// authoritative request cost.
    prices: HashMap<String, Price>,
    /// Serializes the read-modify-write of a key's lifetime spend counter.
    /// The gateway is one process; the SQLite record remains the source of
    /// truth across restarts.
    spend_lock: Mutex<()>,
}

impl ControlPlane {
    fn charge_key(&self, key: &KeyId, cents: i64) {
        if cents <= 0 {
            return;
        }
        let _guard = self
            .spend_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match self.store.key_get(key) {
            Ok(Some(mut record)) => {
                record.spent_cents = record.spent_cents.saturating_add(cents);
                if let Err(e) = self.store.key_put(record) {
                    tracing::warn!(error = %e, key = %key, "key spend update failed");
                }
            }
            Ok(None) => tracing::warn!(key = %key, "key spend update: key disappeared"),
            Err(e) => tracing::warn!(error = %e, key = %key, "key spend read failed"),
        }
    }

    fn cost_cents(&self, provider: &str, prompt_tokens: i64, completion_tokens: i64) -> i64 {
        self.prices
            .get(provider)
            .map(|price| price.cents(prompt_tokens, completion_tokens))
            .unwrap_or(0)
    }
}

#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)]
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

/// Test seam for the DeepAI desktop sign-in: production leaves this empty and
/// `deepai_login_action` runs the real loopback listener plus exchange.
pub type DeepaiMint =
    Arc<dyn Fn() -> Result<crate::deepai::MintedKey, String> + Send + Sync + 'static>;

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
    /// Config file the process was started with. The panel's config editor
    /// persists provider edits back to this path; `None` means the daemon
    /// runs on built-in defaults and has no file to write.
    pub config_path: Mutex<Option<PathBuf>>,
    pub metrics: Arc<GatewayMetrics>,
    pub logs: Arc<LogRing>,
    pub events: Arc<EventHub>,
    /// Status frames compare against the last announced snapshot; uptime is
    /// excluded so a ticking clock does not churn the replay ring.
    pub(crate) status_gate: Mutex<StatusGate>,
    /// Process start, for the status frame's `uptime_s`.
    pub started: Instant,
    pub(crate) revoked_keys: Mutex<HashSet<String>>,
    pub(crate) client: HyperClient<HttpConnector, Full<Bytes>>,
    /// Overrides the real DeepAI mint in tests; `None` in production.
    pub(crate) deepai_mint: Mutex<Option<DeepaiMint>>,
    counter: AtomicU64,
}

fn build_control(
    cfg: &ControlConfig,
    virtual_keys: &[VirtualKeyConfig],
    prices: &HashMap<String, PriceConfig>,
    durable: Option<Arc<dyn ControlStore>>,
) -> Option<Arc<ControlPlane>> {
    let has_limits = cfg.global_requests_per_day.is_some()
        || cfg.global_tokens_per_day.is_some()
        || cfg.global_max_concurrency.is_some();
    if virtual_keys.is_empty()
        && cfg.idempotency_ttl_seconds == 0
        && !has_limits
        && durable.is_none()
    {
        return None;
    }
    let store: Arc<dyn ControlStore> =
        durable.unwrap_or_else(|| Arc::new(MemoryControlStore::new()));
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
            budget_cents: vk.budget_cents,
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
            store.clone(),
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
        store,
        keys,
        quota,
        idempotency,
        virtual_keys: virtual_keys.len(),
        prices: prices
            .iter()
            .map(|(name, price)| {
                (
                    name.clone(),
                    Price {
                        input_per_1m: price.cost_per_1m_in,
                        output_per_1m: price.cost_per_1m_out,
                    },
                )
            })
            .collect(),
        spend_lock: Mutex::new(()),
    }))
}

impl Gateway {
    pub fn new(cfg: Config, ledger: Arc<dyn Ledger>) -> Arc<Self> {
        Self::build(cfg, ledger, None, None, None)
    }

    /// SQLite-backed totals in the panel, with the same router contract.
    pub fn new_with_store(
        cfg: Config,
        ledger: Arc<dyn Ledger>,
        store: Option<Arc<StoreLedger>>,
    ) -> Arc<Self> {
        Self::build(cfg, ledger, store, None, None)
    }

    /// Like [`Self::new_with_store`], but the key/quota/idempotency plane
    /// persists through `control_store` instead of process memory.
    pub fn new_with_control_store(
        cfg: Config,
        ledger: Arc<dyn Ledger>,
        store: Option<Arc<StoreLedger>>,
        control_store: Option<Arc<dyn ControlStore>>,
    ) -> Arc<Self> {
        Self::build(cfg, ledger, store, None, control_store)
    }

    /// Test hook: inject a router already carrying gate clients and a pool.
    pub fn new_with_router(
        cfg: Config,
        ledger: Arc<dyn Ledger>,
        store: Option<Arc<StoreLedger>>,
        router: Router,
    ) -> Arc<Self> {
        Self::build(cfg, ledger, store, Some(router), None)
    }

    fn build(
        cfg: Config,
        ledger: Arc<dyn Ledger>,
        store: Option<Arc<StoreLedger>>,
        router: Option<Router>,
        control_store: Option<Arc<dyn ControlStore>>,
    ) -> Arc<Self> {
        let admin_token = cfg.admin_token.clone().filter(|t| !t.trim().is_empty());
        let api_keys = cfg.api_keys.clone();
        let control = build_control(&cfg.control, &cfg.virtual_keys, &cfg.prices, control_store);
        let ui_token = cfg
            .ui_token
            .clone()
            .filter(|t| !t.trim().is_empty())
            .or_else(|| admin_token.clone());
        let ui_listen = cfg.ui_listen.clone();
        let data_root = cfg.data_root.clone();
        let started = Instant::now();
        let events = Arc::new(EventHub::new());
        let injected_pool = router.as_ref().and_then(|r| r.pool().cloned());
        let pool = injected_pool.or_else(|| {
            cfg.pool_url
                .as_ref()
                .filter(|u| !u.trim().is_empty())
                .map(|url| {
                    PoolClient::new_with_api(
                        url.clone(),
                        cfg.pool_token.clone(),
                        cfg.pool_api.clone(),
                    )
                })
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
            config_path: Mutex::new(None),
            metrics: Arc::new(GatewayMetrics::new()),
            logs: Arc::new(LogRing::default()),
            events,
            status_gate: Mutex::new(StatusGate::default()),
            started,
            revoked_keys: Mutex::new(HashSet::new()),
            client: ui_api::new_http_client(),
            deepai_mint: Mutex::new(None),
            counter: AtomicU64::new(1),
        })
    }

    /// Remember the config file the daemon was started with. The config
    /// editor uses it as the save target; callers that run from defaults
    /// simply never call this.
    pub fn set_config_path(&self, path: impl Into<PathBuf>) {
        *self
            .config_path
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(path.into());
    }

    /// Replace the DeepAI mint with a test double. Production never calls it,
    /// so the real loopback sign-in remains the only live path.
    pub fn set_deepai_mint<F>(&self, mint: F)
    where
        F: Fn() -> Result<crate::deepai::MintedKey, String> + Send + Sync + 'static,
    {
        *self
            .deepai_mint
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Arc::new(mint));
    }

    /// Config file backing this gateway, when it was started from one.
    pub fn config_path(&self) -> Option<PathBuf> {
        self.config_path
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Authenticated panel API router (mount on the UI listener).
    pub fn ui_app(self: &Arc<Self>) -> AxumRouter {
        ui_api::router(self.clone())
    }

    pub fn app(self: &Arc<Self>) -> AxumRouter {
        AxumRouter::new()
            .route("/v1/chat/completions", post(chat_completions))
            .route("/v1/responses", post(responses))
            // Go serves the Responses API on both paths (gateway.go).
            .route("/responses", post(responses))
            .route("/v1/models", get(models))
            .route("/admin/pool", get(admin_pool))
            .route("/admin/pool/rotate", post(admin_pool_rotate))
            // Go's GUI rotates the egress proxy; the Rust pool is the same
            // single shared egress set, so the diagnostic aliases share one
            // handler and one explicit provider-scoped refusal.
            .route("/admin/rotate", post(admin_pool_rotate))
            .route("/admin/proxy/rotate", post(admin_pool_rotate))
            .route("/admin/reload-book", post(admin_reload_book))
            .route("/admin/status", get(admin_status))
            .route("/admin/stats", get(admin_stats))
            .route("/admin/health", get(admin_health))
            .route("/admin/health/test", post(admin_health_test))
            .route("/admin/usage", get(admin_usage))
            .route("/admin/daily", get(admin_daily))
            .route("/admin/requests", get(admin_requests))
            .route("/admin/requests/{id}", get(admin_request_detail))
            .route("/admin/proxies", get(admin_proxies))
            .route("/admin/config", get(admin_config))
            .route("/admin/reload", post(admin_reload_unavailable))
            .route("/admin/modules", get(admin_modules_unavailable))
            .route(
                "/admin/modules/{name}/{action}",
                post(admin_module_action_unavailable),
            )
            .route(
                "/admin/actions/{action}",
                post(admin_module_action_unavailable),
            )
            .route("/admin/deepai/login", post(admin_deepai_login))
            .route(
                "/admin/opencode/config-merge",
                post(admin_opencode_merge_unavailable),
            )
            .route("/admin/proxy/connect", post(admin_proxy_connect))
            .route("/admin/proxy/disconnect", post(admin_proxy_disconnect))
            .route("/admin/bypass", get(admin_bypass_state))
            .route("/admin/bypass/run", post(admin_bypass_run))
            .route("/admin/bypass/apply", post(admin_bypass_apply))
            .route("/admin/bypass/reset", post(admin_bypass_reset))
            .route("/healthz", get(|| async { "ok" }))
            .layer(middleware::from_fn(echo_request_id))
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
        if self
            .admin_token
            .as_deref()
            .is_some_and(|expected| secrets_equal(expected, token))
        {
            return Ok(AuthKind::Admin);
        }
        let revoked = self
            .revoked_keys
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self
            .api_keys
            .iter()
            .any(|k| secrets_equal(k, token) && !revoked.contains(k))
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
            Err(KeyAuthError::Budget { limit, used }) => Err(GatewayError::Upstream {
                status: 429,
                message: format!("account spend budget reached: used {used} of {limit} cents"),
                retry_after: None,
                attempts: 0,
                retry_ms: 0,
            }),
            Err(KeyAuthError::Control(e)) => Err(GatewayError::Transport(format!(
                "control store failed: {e}"
            ))),
        }
    }

    /// First-phase authentication, run before the request body is read.
    ///
    /// Mirrors Go's early `authenticate` call in `handleChat`/`handleResponses`
    /// (`internal/gateway/gateway.go`): it only proves a bearer token was
    /// presented. The token is verified against the key store after parsing,
    /// because scope and model allowlists need the requested model.
    fn pre_authenticate(&self, headers: &HeaderMap) -> Result<(), GatewayError> {
        if !self.auth_required() {
            return Ok(());
        }
        Self::bearer(headers)
            .map(|_| ())
            .ok_or_else(|| GatewayError::Unauthorized("missing bearer token".into()))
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
                        .header("X-AiRouter-Idempotent", "replay")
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
    fn commit(&self, usage: &crate::stream::Usage, provider: &str) {
        if let Some(grant) = &self.grant {
            let actual = usage
                .prompt_tokens
                .max(0)
                .saturating_add(usage.completion_tokens.max(0)) as u64;
            if let Err(e) = self.control.quota.commit(grant, actual) {
                tracing::warn!(error = %e, "quota commit failed");
            }
            let cents =
                self.control
                    .cost_cents(provider, usage.prompt_tokens, usage.completion_tokens);
            self.control.charge_key(&grant.key, cents);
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

/// Shared request-body cap, byte-for-byte the Go gateway's
/// `io.LimitReader(r.Body, 64<<20)` + explicit 413
/// (`internal/gateway/gateway.go`, `internal/gateway/responses_in.go`).
/// A text-only 500k-character prompt is ~2-5 MB, so only oversized image
/// payloads ever reach the cap.
const MAX_BODY_BYTES: usize = 64 << 20;

/// Go's chat 413 message (it names the image case because that is the only
/// payload class that reaches the cap).
const BODY_TOO_LARGE_CHAT: &str =
    "request body exceeds 64MB cap (text-only 500k fits ~2-5MB; images excluded)";

/// Go's responses 413 message.
const BODY_TOO_LARGE_RESPONSES: &str = "request body exceeds 64MB cap";

enum BodyRead {
    Body(Bytes),
    TooLarge,
    Failed(String),
}

/// Read a request body under the shared cap.
///
/// Reads one byte past the cap so a body of exactly the cap is
/// distinguishable from a smaller one; Go rejects `len(body) == cap` too.
async fn read_body(body: Body) -> BodyRead {
    match to_bytes(body, MAX_BODY_BYTES.saturating_add(1)).await {
        Ok(bytes) if bytes.len() >= MAX_BODY_BYTES => BodyRead::TooLarge,
        Ok(bytes) => BodyRead::Body(bytes),
        Err(e) if is_length_limit(&e) => BodyRead::TooLarge,
        Err(e) => BodyRead::Failed(e.to_string()),
    }
}

/// `to_bytes` reports an over-limit body as `LengthLimitError` somewhere in
/// the error chain; any other error is a transport failure.
fn is_length_limit(err: &axum::Error) -> bool {
    use std::error::Error as _;
    let mut source: Option<&(dyn std::error::Error + 'static)> = err.source();
    while let Some(current) = source {
        if current.is::<LengthLimitError>() {
            return true;
        }
        source = current.source();
    }
    false
}

/// OpenAI-shaped 413 for an oversized chat body (Go `writeErr`).
fn payload_too_large_response(message: &str) -> Response {
    let body = json!({
        "error": {
            "message": message,
            "type": "invalid_request_error",
            "code": "payload_too_large",
        }
    });
    Response::builder()
        .status(StatusCode::PAYLOAD_TOO_LARGE)
        .header(CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

/// `AI_ROUTER_ALLOW_ALL_TOOLS=1` is the operator escape hatch from Go's
/// gateway: it disables the declared-tool filter on every relay path (the
/// filter re-marshals tool-call frames, a loss surface the operator may
/// choose to avoid). Unset or any other value keeps the filter unchanged.
fn allow_all_tools() -> bool {
    std::env::var("AI_ROUTER_ALLOW_ALL_TOOLS")
        .map(|value| value == "1")
        .unwrap_or(false)
}

/// The declared-tool allowlist for one request, honouring the operator
/// switch. `None` disables filtering (fail-open), `Some(set)` filters to the
/// client's own tools.
fn request_tool_allowlist(body: &[u8]) -> Option<HashSet<String>> {
    if allow_all_tools() {
        None
    } else {
        declared_tool_names(body)
    }
}

async fn chat_completions(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    // Capture headers before consuming the request body: key scope and model
    // allowlists need the parsed model, while idempotency needs the headers.
    let headers = req.headers().clone();
    let rid = headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    // Auth FIRST (Go handleChat): an unauthenticated caller is refused before
    // a 64 MiB body is read. The full key/scope check runs after parsing
    // because it needs the requested model.
    if let Err(e) = gw.pre_authenticate(&headers) {
        return error_response(&e);
    }
    let body = match read_body(req.into_body()).await {
        BodyRead::Body(b) => b,
        BodyRead::TooLarge => return payload_too_large_response(BODY_TOO_LARGE_CHAT),
        BodyRead::Failed(e) => {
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
    let vk = match &auth {
        AuthKind::Key(record) => record.id.to_string(),
        AuthKind::Admin => String::new(),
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

    let declared = request_tool_allowlist(&body);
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
            let (status, _, _) = e.http_parts();
            gw.emit_turn_event(
                &id,
                &parsed.model,
                "",
                "",
                "/v1/chat/completions",
                status,
                started.elapsed(),
                &Default::default(),
                &e.message(),
            );
            if let Some(control) = &control {
                control.release();
            }
            let response = error_response(&e);
            return apply_telemetry(response, &gw, &vk, &parsed.model, "", started);
        }
    };

    if parsed.stream {
        stream_response(
            gw,
            id,
            parsed.model,
            vk,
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
            vk,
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
    vk: String,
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
    let task_upstream_model = first.model.clone();
    let provider = first.provider.clone();
    let telemetry_provider = provider.clone();
    let telemetry_gw = gw.clone();
    let gated = gw.router.provider_uses_gate(&first.provider);
    tokio::spawn(async move {
        let mut sink = ChannelSink { tx };
        let mut resp = first;
        let mut suppress_reasoning = false;
        let mut usage = crate::stream::Usage::default();
        let mut errored = false;
        let mut think_retries = 0u32;
        let mut first_event_retries = 0u32;
        let max_attempts = THINK_ONLY_RETRIES + FIRST_EVENT_RETRIES + 1;
        'attempts: for _ in 0..max_attempts {
            let final_attempt = think_retries >= THINK_ONLY_RETRIES;
            let opts = RelayOptions {
                final_attempt,
                reasoning_as_answer: false,
                allowed_tools: declared.as_ref(),
                suppress_reasoning,
                first_event_timeout: gated.then(first_event_timeout),
                first_event_keepalive_timeout: gated.then(first_event_keepalive_timeout),
            };
            let outcome = relay_one(resp, &mut sink, opts).await;
            if outcome.first_event_timed_out && first_event_retries < FIRST_EVENT_RETRIES {
                first_event_retries += 1;
                gw.log(
                    LogLevel::Warn,
                    "gateway",
                    format!(
                        "{task_id} no first SSE event; retrying on another lane ({first_event_retries}/{FIRST_EVENT_RETRIES})"
                    ),
                );
                match router.call(&task_id, &task_model, body.clone(), true).await {
                    Ok(next) => {
                        resp = next;
                        continue;
                    }
                    Err(e) => {
                        let payload = json!({"error": {"type": "upstream_retry_failed", "message": e.message()}});
                        let _ = sink.event(payload.to_string().as_bytes());
                        let _ = sink.event(b"[DONE]");
                        errored = true;
                        break 'attempts;
                    }
                }
            }
            if outcome.first_event_timed_out {
                let payload = json!({"error": {"type": "upstream_first_event_timeout", "message": "upstream 200 sent no SSE event within the first-event window"}});
                let _ = sink.event(payload.to_string().as_bytes());
                let _ = sink.event(b"[DONE]");
                errored = true;
                usage = outcome.usage;
                break 'attempts;
            }
            if outcome.think_only && think_retries < THINK_ONLY_RETRIES {
                think_retries += 1;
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
        gw.emit_turn_event(
            &task_id,
            &task_model,
            &task_upstream_model,
            &provider,
            "/v1/chat/completions",
            200,
            started.elapsed(),
            &usage,
            "",
        );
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
                control.commit(&usage, &provider);
            }
        }
        drop(active);
    });

    let stream = futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx));
    let response = Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/event-stream")
        .header(CACHE_CONTROL, "no-cache")
        .header(CONNECTION, "keep-alive")
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| {
            error_response(&GatewayError::Transport("response build failed".into()))
        });
    apply_telemetry(
        response,
        &telemetry_gw,
        &vk,
        &model,
        &telemetry_provider,
        started,
    )
}

#[allow(clippy::too_many_arguments)]
async fn non_stream_response(
    gw: Arc<Gateway>,
    id: String,
    model: String,
    vk: String,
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
                let (status, _, _) = err.http_parts();
                gw.emit_turn_event(
                    &id,
                    &model,
                    &resp.model,
                    &resp.provider,
                    "/v1/chat/completions",
                    status,
                    started.elapsed(),
                    &Default::default(),
                    &err.message(),
                );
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
                    let (status, _, _) = e.http_parts();
                    gw.emit_turn_event(
                        &id,
                        &model,
                        &resp.model,
                        &resp.provider,
                        "/v1/chat/completions",
                        status,
                        started.elapsed(),
                        &Default::default(),
                        &e.message(),
                    );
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
        let error_text = if (200..300).contains(&resp.status) {
            String::new()
        } else {
            String::from_utf8_lossy(&data).chars().take(200).collect()
        };
        gw.emit_turn_event(
            &id,
            &model,
            &resp.model,
            &resp.provider,
            "/v1/chat/completions",
            resp.status,
            started.elapsed(),
            &usage,
            &error_text,
        );
        let (tokens_in, tokens_out) = (
            usage.prompt_tokens.max(0) as u64,
            usage.completion_tokens.max(0) as u64,
        );
        if let Some(control) = &control {
            control.commit(&usage, &resp.provider);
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
        let response = builder.body(Body::from(data)).unwrap_or_else(|_| {
            error_response(&GatewayError::Transport("response build failed".into()))
        });
        return apply_telemetry(response, &gw, &vk, &model, &resp.provider, started);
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
    let path = req.uri().path().to_string();
    let rid = headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    // Auth FIRST (Go handleResponses): refuse an unauthenticated caller
    // before a 64 MiB body is read. The key/scope check runs after parsing.
    if let Err(e) = gw.pre_authenticate(&headers) {
        let (status, code, _) = e.http_parts();
        return responses_plain_error(status, code, &e.message());
    }
    let body = match read_body(req.into_body()).await {
        BodyRead::Body(b) => b,
        BodyRead::TooLarge => {
            return responses_plain_error(
                StatusCode::PAYLOAD_TOO_LARGE.as_u16(),
                "payload_too_large",
                BODY_TOO_LARGE_RESPONSES,
            )
        }
        BodyRead::Failed(e) => {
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
    let vk = match &auth {
        AuthKind::Key(record) => record.id.to_string(),
        AuthKind::Admin => String::new(),
    };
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
        path: path.clone(),
        model: model.clone(),
        stream,
        body: chat_body.clone(),
    });

    let declared = request_tool_allowlist(&chat_body);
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
            let (status, _, _) = e.http_parts();
            gw.emit_turn_event(
                &id,
                &model,
                "",
                "",
                &path,
                status,
                started.elapsed(),
                &Default::default(),
                &e.message(),
            );
            if let Some(control) = &control {
                control.release();
            }
            let response = responses_error_response(&ctx, &e);
            return apply_telemetry(response, &gw, &vk, &model, "", started);
        }
    };

    if stream {
        responses_stream(
            gw, id, path, ctx, declared, vk, first, started, active, control,
        )
    } else {
        responses_non_stream(
            gw, id, model, vk, path, chat_body, declared, ctx, first, started, active, control,
        )
        .await
    }
}

/// Responses-path error for failures the gateway itself decides (missing
/// bearer, oversized body), matching Go's `writeResponsesErr`:
/// `{"error":{"code","message","type"}}` with the honest status — the
/// Response envelope is reserved for upstream outcomes.
fn responses_plain_error(status: u16, code: &str, message: &str) -> Response {
    let typ = if status >= 500 {
        "server_error"
    } else if status == 429 {
        "rate_limit_error"
    } else {
        "invalid_request_error"
    };
    let body = json!({
        "error": {"code": code, "message": message, "type": typ}
    });
    let mut builder = Response::builder()
        .status(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST))
        .header(CONTENT_TYPE, "application/json");
    if status == 429 || status == 503 {
        if let Some(retry_after) = crate::error::client_retry_after(status, None) {
            builder = builder.header(RETRY_AFTER, retry_after);
        }
    }
    builder
        .body(Body::from(body.to_string()))
        .unwrap_or_else(|_| Response::new(Body::empty()))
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

#[allow(clippy::too_many_arguments)]
fn responses_stream(
    gw: Arc<Gateway>,
    id: String,
    path: String,
    ctx: rr_responses::ResponseContext,
    declared: Option<HashSet<String>>,
    vk: String,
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
    let task_path = path;
    let task_model = ctx.model.clone();
    let telemetry_model = ctx.model.clone();
    let task_upstream_model = first.model.clone();
    let provider = first.provider.clone();
    let telemetry_provider = provider.clone();
    let telemetry_gw = gw.clone();
    tokio::spawn(async move {
        let mut sink = ChannelSink { tx };
        let mut translator =
            rr_responses::ChatToResponsesStream::new(ctx.clone()).with_allowed_tools(declared);
        let mut watchdog = StreamWatchdog::from_env();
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
                    loop {
                        let item = match watchdog.wait_timeout() {
                            Some(limit) => match tokio::time::timeout(limit, stream.next()).await {
                                Err(_) => {
                                    let reason = if watchdog.absolute_expired() {
                                        "upstream absolute stream cap reached"
                                    } else {
                                        "upstream idle timeout"
                                    };
                                    Some(Err(reason.to_string()))
                                }
                                Ok(item) => item,
                            },
                            None => stream.next().await,
                        };
                        let Some(item) = item else { break };
                        match item {
                            Ok(chunk) => {
                                if chunk_has_data(&chunk) {
                                    watchdog.progress();
                                }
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
        gw.emit_turn_event(
            &task_id,
            &task_model,
            &task_upstream_model,
            &provider,
            &task_path,
            200,
            started.elapsed(),
            &usage,
            "",
        );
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
                control.commit(&usage, &provider);
            }
        }
        drop(active);
    });
    let stream = futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx));
    let response = Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/event-stream")
        .header(CACHE_CONTROL, "no-cache")
        .header(CONNECTION, "keep-alive")
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| {
            error_response(&GatewayError::Transport("response build failed".into()))
        });
    apply_telemetry(
        response,
        &telemetry_gw,
        &vk,
        &telemetry_model,
        &telemetry_provider,
        started,
    )
}

#[allow(clippy::too_many_arguments)]
async fn responses_non_stream(
    gw: Arc<Gateway>,
    id: String,
    model: String,
    vk: String,
    path: String,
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
                let (status, _, _) = err.http_parts();
                gw.emit_turn_event(
                    &id,
                    &model,
                    &resp.model,
                    &resp.provider,
                    &path,
                    status,
                    started.elapsed(),
                    &Default::default(),
                    &err.message(),
                );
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
                    let (status, _, _) = e.http_parts();
                    gw.emit_turn_event(
                        &id,
                        &model,
                        &resp.model,
                        &resp.provider,
                        &path,
                        status,
                        started.elapsed(),
                        &Default::default(),
                        &e.message(),
                    );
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
                let (status, _, _) = err.http_parts();
                gw.emit_turn_event(
                    &id,
                    &model,
                    &resp.model,
                    &resp.provider,
                    &path,
                    status,
                    started.elapsed(),
                    &Default::default(),
                    &err.message(),
                );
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
        let error_text = if (200..300).contains(&resp.status) {
            String::new()
        } else {
            String::from_utf8_lossy(&data).chars().take(200).collect()
        };
        gw.emit_turn_event(
            &id,
            &model,
            &resp.model,
            &resp.provider,
            &path,
            resp.status,
            started.elapsed(),
            &usage,
            &error_text,
        );
        let (tokens_in, tokens_out) = (
            usage.prompt_tokens.max(0) as u64,
            usage.completion_tokens.max(0) as u64,
        );
        if let Some(control) = &control {
            control.commit(&usage, &resp.provider);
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
        let response = Response::builder()
            .status(StatusCode::from_u16(resp.status).unwrap_or(StatusCode::OK))
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(out))
            .unwrap_or_else(|_| {
                error_response(&GatewayError::Transport("response build failed".into()))
            });
        return apply_telemetry(response, &gw, &vk, &model, &resp.provider, started);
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
                first_event_timed_out: false,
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

/// Length-checked constant-time comparison for legacy static secrets.
fn secrets_equal(expected: &str, got: &str) -> bool {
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

/// Every data-plane response echoes the caller's `X-Request-ID`, matching the
/// Go gateway contract. A missing id is not invented here; the handler's own
/// id remains in the ledger.
async fn echo_request_id(req: Request, next: Next) -> Response {
    let rid = req
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let mut response = next.run(req).await;
    if let Some(rid) = rid {
        if let Ok(value) = http::HeaderValue::from_str(&rid) {
            response.headers_mut().insert("x-request-id", value);
        }
    }
    response
}

fn admin_json(status: StatusCode, value: &serde_json::Value) -> Response {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .body(Body::from(value.to_string()))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

/// Go's admin surface requires the admin token (or a static API key), never a
/// virtual key. Mirrors `Server.authenticate` + `admin` in Go.
fn admin_guard(gw: &Gateway, headers: &HeaderMap) -> Result<(), Response> {
    if !gw.auth_required() {
        return Ok(());
    }
    let Some(token) = Gateway::bearer(headers) else {
        return Err(error_response(&GatewayError::Unauthorized(
            "missing bearer token".into(),
        )));
    };
    if gw
        .admin_token
        .as_deref()
        .is_some_and(|expected| secrets_equal(expected, token))
        || gw.api_keys.iter().any(|k| secrets_equal(k, token))
    {
        Ok(())
    } else {
        Err(error_response(&GatewayError::Forbidden(
            "admin token required".into(),
        )))
    }
}

/// Parsed query string for the admin diagnostics. The gateway takes `Request`
/// (not a typed extractor) so the admin guard runs before any parameter error
/// can leak through a default rejection response.
fn admin_query(req: &Request) -> HashMap<String, String> {
    let Some(query) = req.uri().query() else {
        return HashMap::new();
    };
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (admin_percent_decode(key), admin_percent_decode(value))
        })
        .collect()
}

fn admin_percent_decode(raw: &str) -> String {
    fn hex(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        }
    }
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'%' if index + 2 < bytes.len() => {
                match (hex(bytes[index + 1]), hex(bytes[index + 2])) {
                    (Some(high), Some(low)) => {
                        out.push(high * 16 + low);
                        index += 3;
                    }
                    _ => {
                        out.push(b'%');
                        index += 1;
                    }
                }
            }
            b'+' => {
                out.push(b' ');
                index += 1;
            }
            byte => {
                out.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn admin_error(status: StatusCode, code: &str, message: impl Into<String>) -> Response {
    let typ = if status.is_server_error() {
        "server_error"
    } else {
        "invalid_request_error"
    };
    admin_json(
        status,
        &json!({
            "error": {
                "message": message.into(),
                "type": typ,
                "code": code,
            }
        }),
    )
}

/// Stable structured refusal for a Go subsystem this build does not carry.
/// `replacement` names the live Rust route that does the work when the Go
/// handler was relocated rather than dropped.
fn admin_unavailable(
    code: &str,
    message: impl Into<String>,
    replacement: Option<&str>,
) -> Response {
    let mut error = json!({
        "message": message.into(),
        "type": "server_error",
        "code": code,
    });
    if let Some(replacement) = replacement {
        error["replacement"] = json!(replacement);
    }
    admin_json(StatusCode::NOT_IMPLEMENTED, &json!({"error": error}))
}

fn admin_query_u32(
    params: &HashMap<String, String>,
    key: &str,
    default: u32,
) -> Result<u32, Response> {
    match params
        .get(key)
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
    {
        None => Ok(default),
        Some(raw) => raw.parse().map_err(|_| {
            admin_error(
                StatusCode::BAD_REQUEST,
                "bad_request",
                format!("query parameter {key} must be a non-negative integer"),
            )
        }),
    }
}

fn admin_store_required(gw: &Gateway) -> Result<(), Response> {
    if gw.store.is_some() {
        Ok(())
    } else {
        Err(admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "store_unavailable",
            "SQLite ledger is not configured; the requested journal has no rows to report",
        ))
    }
}

/// The egress journal stores the pool's raw proxy string, which can carry
/// userinfo. The admin view strips it on read; the same `redact_url` rule the
/// request journal uses.
fn admin_redact_egress(mut data: serde_json::Value) -> serde_json::Value {
    if let Some(rows) = data.get_mut("rows").and_then(|value| value.as_array_mut()) {
        for row in rows {
            if let Some(proxy) = row.get("proxy").and_then(|value| value.as_str()) {
                let redacted = crate::ledger::redact_url(proxy);
                row["proxy"] = json!(redacted);
            }
        }
    }
    data
}

/// Newest request-journal rows exposed by `/admin/pool`. Go keeps a
/// 200-entry process ring and returns the newest 40; the Rust journal is the
/// SQLite request table, so the same bound is a query limit.
const ADMIN_RECENT_CALLS: u32 = 40;

/// One completed turn as the admin surface exposes it. Credentials never
/// appear: the journal redacts upstream records on write, and the proxy URL
/// is passed through the same `redact_url` on read in case a row predates
/// that rule.
fn admin_recent_call(row: &rr_store::RequestRow) -> serde_json::Value {
    json!({
        "id": row.id,
        "rid": &row.rid,
        "ts": &row.ts,
        "model": &row.model,
        "provider": &row.provider,
        "status": &row.status,
        "http_status": row.http_status,
        "duration_ms": row.duration_ms,
        "proxy": crate::ledger::redact_url(&row.proxy),
        "error": &row.error,
        "prompt_tokens": row.prompt_tokens,
        "completion_tokens": row.completion_tokens,
    })
}

/// Newest completed turns from the process request journal, newest first.
/// `request_logs` orders by descending id and is bounded by the query limit;
/// the `take` keeps the response bounded even if a store ignores it. A read
/// failure is logged and yields an empty tail instead of failing the whole
/// diagnostic endpoint.
fn admin_recent_calls(gw: &Gateway) -> Vec<serde_json::Value> {
    let Some(store) = &gw.store else {
        return Vec::new();
    };
    match store.request_logs(ADMIN_RECENT_CALLS) {
        Ok(rows) => rows
            .iter()
            .take(ADMIN_RECENT_CALLS as usize)
            .map(admin_recent_call)
            .collect(),
        Err(err) => {
            tracing::warn!(error = %err, "admin pool: request journal read failed");
            Vec::new()
        }
    }
}

async fn admin_pool(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    let recent_calls = admin_recent_calls(&gw);
    let Some(pool) = &gw.pool else {
        let (configured, total) = {
            let state = gw
                .pool_state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            (state.configured, state.view.total)
        };
        let detail = if configured {
            format!("no live pool API: {total} static lane(s) configured")
        } else {
            "pool is not configured".to_string()
        };
        return admin_json(
            StatusCode::OK,
            &json!({"pool": null, "recent_calls": recent_calls, "detail": detail}),
        );
    };
    match pool.status_json().await {
        Ok(value) => admin_json(
            StatusCode::OK,
            &json!({"pool": value, "recent_calls": recent_calls}),
        ),
        Err(err) => error_response(&GatewayError::Upstream {
            status: 502,
            message: err,
            retry_after: None,
            attempts: 0,
            retry_ms: 0,
        }),
    }
}

async fn admin_pool_rotate(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    let provider = admin_query(&req)
        .remove("provider")
        .unwrap_or_default()
        .trim()
        .to_string();
    if !provider.is_empty() {
        return admin_json(
            StatusCode::NOT_IMPLEMENTED,
            &json!({
                "error": {
                    "message": "provider-scoped rotation is not implemented; the Rust pool is a single shared egress set",
                    "type": "server_error",
                    "code": "not_implemented"
                }
            }),
        );
    }
    let rotated = match &gw.pool {
        Some(pool) => match pool.rotate().await {
            Ok(()) => true,
            Err(err) => {
                return error_response(&GatewayError::Upstream {
                    status: 502,
                    message: err,
                    retry_after: None,
                    attempts: 0,
                    retry_ms: 0,
                })
            }
        },
        None => false,
    };
    admin_json(
        StatusCode::OK,
        &json!({"rotated": rotated, "provider": provider}),
    )
}

impl Gateway {
    /// Live refresh of the egress pool state behind `POST /admin/reload-book`.
    ///
    /// Go's endpoint re-reads a file-backed egress book into the live CLI
    /// transport. This build has no such file: wrouter owns the live lanes
    /// and the gateway only holds their cached panel view. The refresh
    /// therefore reads the current v2 pool snapshot, updates that view, and
    /// reports the pool's own up-lane count. It is read-only on the pool
    /// (snapshot, not rotate/redraw), so in-flight turns keep their leases.
    pub async fn refresh_live_pool(&self) -> Result<usize, String> {
        let Some(pool) = &self.pool else {
            return Err("no pool configured".into());
        };
        match pool.snapshot().await {
            Ok(out) => {
                let up = out.view.up;
                if let Some(store) = &self.store {
                    let lanes: Vec<rr_common::Lane> = out
                        .view
                        .lanes
                        .iter()
                        .map(crate::ui_api::lane_view_to_common)
                        .collect();
                    store.replace_lanes(&lanes, 0);
                }
                let mut state = self
                    .pool_state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                state.view = out.view;
                state.warning = out.warning;
                state.configured = true;
                Ok(up)
            }
            Err(err) => {
                let mut state = self
                    .pool_state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                state.warning = Some(format!("pool refresh failed: {err}"));
                state.configured = true;
                Err(err)
            }
        }
    }
}

async fn admin_reload_book(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    if gw.pool.is_none() {
        let (configured, total) = {
            let state = gw
                .pool_state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            (state.configured, state.view.total)
        };
        // A static lane list is configuration, not a live pool: there is no
        // endpoint to re-read or probe, and claiming a successful reload (or
        // a 502 for a deliberately static setup) would be dishonest.
        let detail = if configured {
            format!("no live pool API: {total} static lane(s) configured; liveness is not probed")
        } else {
            "no pool configured".to_string()
        };
        return admin_json(
            StatusCode::OK,
            &json!({"reloaded": false, "lanes": null, "detail": detail}),
        );
    }
    match gw.refresh_live_pool().await {
        Ok(lanes) => admin_json(StatusCode::OK, &json!({"reloaded": true, "lanes": lanes})),
        Err(err) => error_response(&GatewayError::Upstream {
            status: 502,
            message: format!("pool refresh failed: {err}"),
            retry_after: None,
            attempts: 0,
            retry_ms: 0,
        }),
    }
}

/// Go GUI `Status`: the same secret-free daemon summary the panel snapshot
/// carries, without the rest of the snapshot.
async fn admin_status(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    admin_json(StatusCode::OK, &json!(gw.status()))
}

/// Go GUI stats: persisted totals plus the in-process 5-minute window.
async fn admin_stats(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    admin_json(StatusCode::OK, &json!(gw.gateway_stats()))
}

/// Liveness plus the honest module answer. The Go build serves this from the
/// module SDK listener (`GET /health`); the Rust gateway has no hub/module
/// server, so the module half is reported as unavailable instead of zeroed.
async fn admin_health(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    let status = gw.status();
    admin_json(
        StatusCode::OK,
        &json!({
            "ok": true,
            "daemon": status.daemon,
            "version": status.version,
            "uptime_s": status.uptime_s,
            "gateway": status.gateway,
            "config": status.config,
            "admin_configured": status.admin_configured,
            "hub": {
                "configured": status.hub_configured,
                "online": status.hub_online,
            },
            "pool": status.pool,
            "module_api": {
                "available": false,
                "detail": "the Go module SDK (/health, /actions/{name}) is not ported; no hub registration or action mux runs in this process",
            },
        }),
    )
}

/// Go GUI `HealthCheck(provider)`: a bounded live `GET /models` per provider,
/// served by the same cached implementation as the panel action. An empty
/// provider list is a successful empty sweep, not a fake healthy claim.
async fn admin_health_test(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    let provider = admin_query(&req).remove("provider").unwrap_or_default();
    let result = gw
        .run_action(ui_api::UiAction::Healthcheck { provider })
        .await;
    if result.ok {
        return admin_json(StatusCode::OK, &result.data);
    }
    let message = result.message;
    if message.contains("unknown provider") {
        admin_error(StatusCode::NOT_FOUND, "not_found", message)
    } else {
        admin_error(StatusCode::BAD_GATEWAY, "healthcheck_failed", message)
    }
}

/// Go GUI `UsageAnalytics`: the SQLite aggregate over 90 or 365 days. The
/// narrower window is deliberate: those are the two rollups the store
/// implementation computes.
async fn admin_usage(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    let mut days = match admin_query_u32(&admin_query(&req), "days", 90) {
        Ok(days) => days,
        Err(response) => return response,
    };
    if days == 0 {
        days = 90;
    }
    if days != 90 && days != 365 {
        return admin_error(
            StatusCode::BAD_REQUEST,
            "bad_days",
            "days must be 90 or 365; the Go 1..730 window is not implemented by this store",
        );
    }
    if let Err(response) = admin_store_required(&gw) {
        return response;
    }
    let result = gw
        .run_action(ui_api::UiAction::UsageAnalytics { days })
        .await;
    if result.ok {
        admin_json(StatusCode::OK, &result.data)
    } else {
        admin_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "usage_query_failed",
            result.message,
        )
    }
}

/// Go GUI `DailyUsage`: the per-day rollup over an arbitrary 1..730 window
/// (the action clamps it).
async fn admin_daily(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    let days = match admin_query_u32(&admin_query(&req), "days", 90) {
        Ok(days) => days,
        Err(response) => return response,
    };
    if let Err(response) = admin_store_required(&gw) {
        return response;
    }
    let result = gw.run_action(ui_api::UiAction::DailyUsage { days }).await;
    if result.ok {
        admin_json(StatusCode::OK, &result.data)
    } else {
        admin_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "daily_query_failed",
            result.message,
        )
    }
}

/// Go GUI `Logs`/`LogsByQuery`: the request journal, newest first. `q` and
/// `query` are accepted for the two Go spellings.
async fn admin_requests(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    let params = admin_query(&req);
    let limit = match admin_query_u32(&params, "limit", 100) {
        Ok(limit) => limit,
        Err(response) => return response,
    };
    let offset = match admin_query_u32(&params, "offset", 0) {
        Ok(offset) => offset,
        Err(response) => return response,
    };
    if let Err(response) = admin_store_required(&gw) {
        return response;
    }
    let result = gw
        .run_action(ui_api::UiAction::QueryRequests {
            limit,
            offset,
            model: params.get("model").cloned().unwrap_or_default(),
            status: params.get("status").cloned().unwrap_or_default(),
            since: params.get("since").cloned().unwrap_or_default(),
            q: params
                .get("q")
                .or_else(|| params.get("query"))
                .cloned()
                .unwrap_or_default(),
        })
        .await;
    if result.ok {
        admin_json(StatusCode::OK, &result.data)
    } else {
        admin_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "request_query_failed",
            result.message,
        )
    }
}

/// Go GUI `LogByID`: one full journal row for the inspector.
async fn admin_request_detail(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    let raw = req
        .uri()
        .path()
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or_default();
    let id: i64 = match raw.parse() {
        Ok(id) if id > 0 => id,
        _ => {
            return admin_error(
                StatusCode::BAD_REQUEST,
                "bad_request",
                "request id must be a positive integer",
            )
        }
    };
    if let Err(response) = admin_store_required(&gw) {
        return response;
    }
    let result = gw.run_action(ui_api::UiAction::RequestDetail { id }).await;
    let ui_api::ActionResult {
        ok, message, data, ..
    } = result;
    if ok {
        let row = data.get("row").unwrap_or(&data);
        admin_json(StatusCode::OK, row)
    } else if message.contains("not found") {
        admin_error(StatusCode::NOT_FOUND, "not_found", message)
    } else {
        admin_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "request_detail_failed",
            message,
        )
    }
}

/// Go GUI `ProxiesLogs`: normalized egress events, newest first.
async fn admin_proxies(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    let params = admin_query(&req);
    let limit = match admin_query_u32(&params, "limit", 100) {
        Ok(limit) => limit,
        Err(response) => return response,
    };
    if let Err(response) = admin_store_required(&gw) {
        return response;
    }
    let result = gw
        .run_action(ui_api::UiAction::QueryEgress {
            limit,
            since: params.get("since").cloned().unwrap_or_default(),
        })
        .await;
    if result.ok {
        admin_json(StatusCode::OK, &admin_redact_egress(result.data))
    } else {
        admin_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "egress_query_failed",
            result.message,
        )
    }
}

/// Go GUI `GetConfig`: the redacted YAML of the file the daemon started
/// from. No built-in defaults are presented as a file.
async fn admin_config(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    let result = gw.run_action(ui_api::UiAction::ConfigGet).await;
    if result.ok {
        admin_json(StatusCode::OK, &result.data)
    } else {
        admin_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "config_unavailable",
            result.message,
        )
    }
}

/// Go GUI `ReloadConfig` is truthful in the Go build: globals need a restart.
/// The Rust gateway keeps that contract and says exactly what is and is not
/// hot-reloadable.
async fn admin_reload_unavailable(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    admin_unavailable(
        "config_reload_unavailable",
        "global config hot-reload is not implemented: provider/model edits apply live, but listen, auth and data-root changes require a daemon restart; GET /admin/config reports the redacted file when the daemon was started from one",
        None,
    )
}

/// Go module SDK `GET /health` and the GUI Modules panel have no Rust
/// replacement: no hub registration, action mux or module lifecycle exists.
async fn admin_modules_unavailable(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    admin_unavailable(
        "module_api_unavailable",
        "the Go module SDK is not ported: arouter has no hub registration, /actions mux, or modules start/stop/auto control; no module state is reported",
        None,
    )
}

async fn admin_module_action_unavailable(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    let path = req.uri().path().trim_start_matches('/').to_string();
    admin_unavailable(
        "module_api_unavailable",
        format!(
            "{path} is unavailable: the Go module SDK/action mux is not ported; the gateway serves OpenAI-compatible traffic and its own /admin diagnostics only"
        ),
        None,
    )
}

/// Go GUI `DeepAILogin`: browser sign-in, loopback code capture, exchange and
/// provider-key append. The route delegates to the same action the panel uses,
/// so both surfaces mint through one implementation.
async fn admin_deepai_login(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    #[derive(Deserialize, Default)]
    #[serde(default)]
    struct Body {
        provider: String,
    }
    let body = match to_bytes(req.into_body(), 1 << 20).await {
        Ok(body) => body,
        Err(_) => return admin_bad_request("deepai login body is too large"),
    };
    let body: Body = if body.is_empty() {
        Body::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(body) => body,
            Err(err) => return admin_bad_request(&format!("invalid deepai login body: {err}")),
        }
    };
    admin_action_response(gw.deepai_login_action(&body.provider).await)
}

/// Go GUI `OpenCodeConfigMerge` rewrites an external agent's config file.
/// The gateway writes only its own config and data root.
async fn admin_opencode_merge_unavailable(
    State(gw): State<Arc<Gateway>>,
    req: Request,
) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    admin_unavailable(
        "opencode_config_merge_unavailable",
        "OpenCode config merge is not ported: the Go GUI rewrote an external agent's config file; the Rust gateway does not modify files outside its own config/data root",
        None,
    )
}

/// Go GUI `ProxyConnect`: the wrouter daemon owns the WARP engine, so the
/// gateway forwards the operator's request to its control plane.
async fn admin_proxy_connect(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    #[derive(Deserialize, Default)]
    #[serde(default)]
    struct Body {
        server: String,
    }
    let body = match to_bytes(req.into_body(), 1 << 20).await {
        Ok(body) => body,
        Err(_) => return admin_bad_request("proxy connect body is too large"),
    };
    let body: Body = if body.is_empty() {
        Body::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(body) => body,
            Err(err) => return admin_bad_request(&format!("invalid proxy connect body: {err}")),
        }
    };
    admin_action_response(gw.proxy_connect_action(&body.server).await)
}

/// Go GUI `ProxyDisconnect`, forwarded to wrouter's data-plane teardown.
async fn admin_proxy_disconnect(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    admin_action_response(gw.proxy_disconnect_action().await)
}

/// Manual emergency bypass: read the current sweep state (catalog, active
/// identity, lanes and verdict rows).
async fn admin_bypass_state(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    admin_action_response(gw.bypass_state_action())
}

/// Start one manual bypass sweep. The body carries the run options; the
/// response is the initial running state, poll `/admin/bypass` for rows.
async fn admin_bypass_run(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    #[derive(Deserialize, Default)]
    #[serde(default)]
    struct Body {
        fresh: u32,
        model: String,
        all_params: bool,
        base_only: bool,
        current_only: bool,
    }
    let body = match to_bytes(req.into_body(), 1 << 20).await {
        Ok(body) => body,
        Err(_) => return admin_bad_request("bypass run body is too large"),
    };
    let body: Body = if body.is_empty() {
        Body::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(body) => body,
            Err(err) => return admin_bad_request(&format!("invalid bypass run body: {err}")),
        }
    };
    admin_action_response(
        gw.bypass_run_options_action(crate::bypass_sweep::BypassOptions {
            fresh: body.fresh,
            model: body.model,
            all_params: body.all_params,
            base_only: body.base_only,
            current_only: body.current_only,
        }),
    )
}

/// Adopt one tested variant (`id` = the row's `variant`).
async fn admin_bypass_apply(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    #[derive(Deserialize, Default)]
    #[serde(default)]
    struct Body {
        id: String,
    }
    let body = match to_bytes(req.into_body(), 1 << 20).await {
        Ok(body) => body,
        Err(_) => return admin_bad_request("bypass apply body is too large"),
    };
    let body: Body = match serde_json::from_slice(&body) {
        Ok(body) => body,
        Err(err) => return admin_bad_request(&format!("invalid bypass apply body: {err}")),
    };
    if body.id.trim().is_empty() {
        return admin_bad_request("bypass apply needs a variant id");
    }
    admin_action_response(gw.bypass_apply_action(body.id.trim()))
}

/// Drop the persisted override and return to the built-in gate identity.
async fn admin_bypass_reset(State(gw): State<Arc<Gateway>>, req: Request) -> Response {
    if let Err(response) = admin_guard(&gw, req.headers()) {
        return response;
    }
    admin_action_response(gw.bypass_reset_action())
}

fn admin_action_response(result: crate::ui_api::ActionResult) -> Response {
    let status = if result.ok {
        StatusCode::OK
    } else {
        StatusCode::BAD_REQUEST
    };
    admin_json(status, &json!(result))
}

fn admin_bad_request(message: &str) -> Response {
    admin_json(
        StatusCode::BAD_REQUEST,
        &json!({
            "ok": false,
            "error": {"message": message, "type": "invalid_request_error", "code": "bad_request"}
        }),
    )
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

/// Copy the Go telemetry headers onto a response. `X-AiRouter-Key` is the
/// virtual key id, exactly Go's `vk`; an admin call has no key header.
fn apply_telemetry(
    mut response: Response,
    gw: &Gateway,
    vk: &str,
    model: &str,
    provider: &str,
    started: Instant,
) -> Response {
    if !gw.router.telemetry_enabled() {
        return response;
    }
    let headers = response.headers_mut();
    let mut put = |name: &'static str, value: &str| {
        if !value.is_empty() {
            if let Ok(value) = axum::http::HeaderValue::from_str(value) {
                headers.insert(axum::http::HeaderName::from_static(name), value);
            }
        }
    };
    put("x-airouter-provider", provider);
    put("x-airouter-key", vk);
    put("x-airouter-model", model);
    let latency = started.elapsed().as_millis().to_string();
    put("x-airouter-latency-ms", &latency);
    response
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn body_cap_rejects_the_cap_and_anything_beyond_it() {
        // Go rejects `len(body) == 64<<20` as well: the LimitReader cannot
        // tell a complete body from a truncated one.
        let at_cap = Body::from(vec![b'a'; MAX_BODY_BYTES]);
        assert!(matches!(read_body(at_cap).await, BodyRead::TooLarge));

        // Over the cap the read itself aborts with `LengthLimitError`; it
        // must map to 413, never to a 400 read failure.
        let beyond_cap = Body::from(vec![b'a'; MAX_BODY_BYTES + 4096]);
        assert!(matches!(read_body(beyond_cap).await, BodyRead::TooLarge));

        let small = Body::from(vec![b'a'; 1024]);
        assert!(matches!(
            read_body(small).await,
            BodyRead::Body(bytes) if bytes.len() == 1024
        ));
    }

    #[test]
    fn admin_recent_call_redacts_proxy_credentials_and_keeps_contract_fields() {
        let row = rr_store::RequestRow {
            id: 7,
            ts: "2026-12-11T10:00:00Z".into(),
            rid: "rid-7".into(),
            model: "journal-model".into(),
            provider: "journal-provider".into(),
            status: "error".into(),
            http_status: 429,
            duration_ms: 12,
            proxy: "http://user:pass@127.0.0.1:8080?token=sk-live-secret".into(),
            error: "free usage limit".into(),
            prompt_tokens: 3,
            completion_tokens: 4,
            ..Default::default()
        };
        let value = admin_recent_call(&row);
        assert_eq!(value["id"], 7);
        assert_eq!(value["rid"], "rid-7");
        assert_eq!(value["ts"], "2026-12-11T10:00:00Z");
        assert_eq!(value["model"], "journal-model");
        assert_eq!(value["provider"], "journal-provider");
        assert_eq!(value["status"], "error");
        assert_eq!(value["http_status"], 429);
        assert_eq!(value["duration_ms"], 12);
        assert_eq!(value["prompt_tokens"], 3);
        assert_eq!(value["completion_tokens"], 4);
        let proxy = value["proxy"].as_str().unwrap();
        assert!(proxy.contains("[redacted]"), "{proxy}");
        assert!(!proxy.contains("pass"), "{proxy}");
        assert!(!value.to_string().contains("sk-live-secret"));
    }
}
