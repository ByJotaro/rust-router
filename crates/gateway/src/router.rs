//! Model routing and upstream HTTP transport.
//!
//! Routing rules (parity with the Go router):
//! * `ai-router/` prefixes are stripped (repeatedly, so a double-prefixed id
//!   still routes);
//! * a whole id published verbatim by a provider wins over pin syntax;
//! * `provider/model` pins that provider when the model is allowed there;
//! * otherwise every provider that allows the model is a candidate, with
//!   providers that publish the composite id first.
//!
//! Transport rules: 401/408/429/5xx retry inside a provider (across keys when
//! configured) and then fall through to the next candidate; 307/308 (and
//! legacy redirect codes) are followed with the POST body intact, bounded to
//! three hops. No request body is ever truncated or capped.

use std::collections::{BTreeMap, HashMap};
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use http::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, LOCATION};
use http::{HeaderMap, HeaderValue, Method, Request, Uri};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde::{Deserialize, Serialize};

use crate::error::GatewayError;
use crate::ledger::{redact_upstream, Ledger, UpstreamRecord};
use crate::pool_client::{PoolClient, PoolLane};
use crate::stream::Usage;
use crate::tools::set_model;

const DEFAULT_ATTEMPTS: u32 = 4;
/// The free gate refuses a (session, egress) pair; the cure is another egress,
/// not a wait. One WARP fleet exposes ~12 distinct /64 groups per 50 accounts,
/// so four attempts miss a serving group in about a third of turns. Twelve
/// redraw+retry rounds cost a few seconds and cover the group space.
const GATE_ATTEMPTS_DEFAULT: u32 = 12;
const MAX_REDIRECTS: u32 = 3;

fn gate_attempts() -> u32 {
    std::env::var("AROUTER_GATE_ATTEMPTS")
        .ok()
        .and_then(|value| value.trim().parse::<u32>().ok())
        .filter(|value| (1..=64).contains(value))
        .unwrap_or(GATE_ATTEMPTS_DEFAULT)
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PriceConfig {
    #[serde(default)]
    pub cost_per_1m_in: f64,
    #[serde(default)]
    pub cost_per_1m_out: f64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub listen: Option<String>,
    #[serde(default)]
    pub admin_token: Option<String>,
    /// Bearer token for the admin/UI listener. Falls back to `admin_token`
    /// when unset, so one secret can protect both surfaces if desired.
    #[serde(default)]
    pub ui_token: Option<String>,
    /// Additional accepted client bearer tokens (legacy plaintext keys).
    #[serde(default)]
    pub api_keys: Vec<String>,
    /// Declared virtual keys. Secrets are hashed at startup; only hashes are
    /// kept in memory. An empty list leaves the legacy `api_keys` behaviour.
    #[serde(default)]
    pub virtual_keys: Vec<VirtualKeyConfig>,
    /// Gateway control-plane policy (idempotency, global quotas). Per-key
    /// budgets live on each `virtual_keys` entry.
    #[serde(default)]
    pub control: ControlConfig,
    #[serde(default)]
    pub providers: Vec<ProviderConfig>,
    /// USD per one million tokens, keyed by provider name. A provider without
    /// a row keeps cost_cents at zero; no price is invented.
    #[serde(default)]
    pub prices: HashMap<String, PriceConfig>,
    #[serde(default)]
    pub mock: bool,
    #[serde(default)]
    pub mock_listen: Option<String>,
    /// Admin/UI listener for the authenticated panel API.
    #[serde(default)]
    pub ui_listen: Option<String>,
    /// State directory reported to the panel and used for on-disk stores.
    #[serde(default)]
    pub data_root: String,
    /// Ledger sink: `sqlite` (default), `jsonl`, `both`, or `none`.
    #[serde(default)]
    pub ledger: String,
    /// wrouter control API base (e.g. `http://127.0.0.1:18787`).
    #[serde(default)]
    pub pool_url: Option<String>,
    /// Bearer token for the pool control API.
    #[serde(default)]
    pub pool_token: Option<String>,
    /// Static lane entries, used only when `pool_url` is absent.
    #[serde(default)]
    pub pool_static: Vec<String>,
}

impl Config {
    /// The local stand: one mock provider on 19100.
    pub fn mock_default() -> Self {
        Self {
            listen: Some("127.0.0.1:19001".into()),
            admin_token: None,
            ui_token: None,
            api_keys: Vec::new(),
            virtual_keys: Vec::new(),
            control: ControlConfig::default(),
            providers: vec![ProviderConfig {
                name: "mock".into(),
                base_url: "http://127.0.0.1:19100/v1".into(),
                models: vec![
                    "mock".into(),
                    "mock-tools".into(),
                    "mock-split".into(),
                    "mock-invent".into(),
                    "mock-text".into(),
                    "mock-reasoning".into(),
                    "mock-empty".into(),
                    "mock-redirect".into(),
                ],
                api_keys: Vec::new(),
                transport: "direct".into(),
                proxy: None,
                ..ProviderConfig::default()
            }],
            mock: true,
            mock_listen: Some("127.0.0.1:19100".into()),
            ui_listen: Some("127.0.0.1:19002".into()),
            data_root: String::new(),
            ledger: String::new(),
            pool_url: None,
            pool_token: None,
            prices: Default::default(),
            pool_static: Vec::new(),
        }
    }

    pub fn load(path: &std::path::Path) -> Result<Self, String> {
        let raw = std::fs::read_to_string(path)
            .map_err(|e| format!("read config {}: {e}", path.display()))?;
        serde_yaml::from_str(&raw).map_err(|e| format!("parse config {}: {e}", path.display()))
    }

    pub fn with_providers(mut self, providers: Vec<ProviderConfig>) -> Self {
        self.providers = providers;
        self
    }
}

/// One declared virtual key. The plaintext `secret` is accepted only from the
/// config file (or an environment-backed deployment secret); it is hashed at
/// startup and never returned by the gateway.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct VirtualKeyConfig {
    pub name: String,
    pub secret: String,
    /// Model allowlist. Empty means every model the gateway publishes.
    pub models: Vec<String>,
    pub requests_per_day: Option<u64>,
    pub tokens_per_day: Option<u64>,
    pub max_concurrency: Option<u32>,
}

/// Daemon-wide control policy. All limits are opt-in; a default `ControlConfig`
/// keeps the historical "authenticated means allowed" behaviour.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ControlConfig {
    /// Replay window for `X-Request-ID` / body-hash idempotency. Zero disables
    /// idempotency and leaves every request independent.
    pub idempotency_ttl_seconds: u64,
    /// Shared daily request budget across virtual keys.
    pub global_requests_per_day: Option<u64>,
    /// Shared daily token budget across virtual keys.
    pub global_tokens_per_day: Option<u64>,
    /// Shared in-flight request cap across virtual keys.
    pub global_max_concurrency: Option<u32>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ProviderConfig {
    pub name: String,
    /// Base URL including the API version, e.g. `http://127.0.0.1:19100/v1`.
    pub base_url: String,
    /// Explicit admission list. Empty means wildcard (any model id), which is
    /// how the Go config expresses a catch-all provider.
    #[serde(default)]
    pub models: Vec<String>,
    #[serde(default)]
    pub api_keys: Vec<String>,
    /// `direct` (default) or `gate`: send the attempt through
    /// [`rr_gate::GateClient`], optionally via `proxy` (a lane HTTP proxy).
    #[serde(default)]
    pub transport: String,
    /// HTTP proxy for the gate transport. This is the pool-lane boundary; the
    /// router treats it as an opaque CONNECT front.
    #[serde(default)]
    pub proxy: Option<String>,
    /// `bearer` (default), `none`, `public` or `api-key`. Matches the Go
    /// provider auth modes: public always sends `Bearer public`, api-key uses
    /// the `api-key` header (DeepAI Code).
    #[serde(default)]
    pub auth_mode: String,
    /// Static upstream headers applied after auth (DeepAI Code lane).
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// Custom User-Agent; required by UA-gated lanes.
    #[serde(default)]
    pub user_agent: String,
    /// Models this provider must never serve, even if `models` is a wildcard.
    #[serde(default)]
    pub disabled_models: Vec<String>,
    /// Per-model reasoning effort enforced as a floor (Go `model_reasoning`).
    #[serde(default)]
    pub model_reasoning: BTreeMap<String, String>,
}

impl ProviderConfig {
    pub fn uses_gate(&self) -> bool {
        self.transport.eq_ignore_ascii_case("gate")
    }

    pub fn allows(&self, model: &str) -> bool {
        if self.disabled_models.iter().any(|d| d == "*" || d == model) {
            return false;
        }
        self.models.is_empty() || self.models.iter().any(|m| m == "*" || m == model)
    }

    /// Provider publishes this exact id (used for whole-id precedence).
    pub fn publishes(&self, model: &str) -> bool {
        !self.models.is_empty() && self.models.iter().any(|m| m != "*" && m == model)
    }
}

pub enum UpstreamBody {
    Bytes(Bytes),
    Stream(Pin<Box<dyn Stream<Item = Result<Bytes, String>> + Send>>),
}

impl UpstreamBody {
    pub async fn collect(self) -> Result<Bytes, String> {
        match self {
            UpstreamBody::Bytes(b) => Ok(b),
            UpstreamBody::Stream(mut s) => {
                let mut out: Vec<u8> = Vec::new();
                use futures_util::StreamExt;
                while let Some(item) = s.next().await {
                    out.extend_from_slice(&item?);
                }
                Ok(Bytes::from(out))
            }
        }
    }
}

pub struct UpstreamResponse {
    pub provider: String,
    pub model: String,
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub content_type: String,
    pub retry_after: Option<String>,
    pub body: UpstreamBody,
}

impl UpstreamResponse {
    pub fn is_sse(&self) -> bool {
        crate::stream::is_sse(&self.content_type)
    }
}

type HttpClient = Client<HttpConnector, Full<Bytes>>;

pub struct Router {
    cfg: Config,
    /// Live provider list. Starts as the config list (or the persisted panel
    /// overlay) and is replaced as one unit by an admin edit, so a request
    /// never sees a half-applied provider table.
    providers: RwLock<Vec<ProviderConfig>>,
    /// Serializes the read-modify-persist-write sequence of admin edits.
    provider_write: Mutex<()>,
    /// Where panel edits persist. `None` in configs without a data root (unit
    /// tests); edits then live for the process only.
    overlay_path: Option<std::path::PathBuf>,
    /// Non-fatal overlay load problem, surfaced to the panel.
    overlay_warning: Mutex<Option<String>>,
    client: HttpClient,
    ledger: Arc<dyn Ledger>,
    runtimes: Mutex<HashMap<String, ProviderRuntime>>,
    pool: Option<Arc<PoolClient>>,
    /// Gate clients keyed by provider name. Built lazily for `transport: gate`
    /// providers; tests may inject a plain-TCP client with [`Router::with_gate_client`].
    gate_clients: Mutex<HashMap<String, Arc<rr_gate::GateClient>>>,
}

#[derive(Deserialize, Serialize)]
struct ProviderOverlay {
    #[serde(default)]
    providers: Vec<ProviderConfig>,
}

#[derive(Default)]
struct ProviderRuntime {
    requests: AtomicU64,
    errors: AtomicU64,
    last_latency_ms: AtomicU64,
    /// Per-key attempt counters, keyed by the hash of the secret. The panel
    /// only ever sees the hash and a mask; raw keys never leave the router.
    keys: Mutex<HashMap<String, KeyRuntime>>,
}

#[derive(Default)]
struct KeyRuntime {
    requests: AtomicU64,
    errors: AtomicU64,
    /// Unix ms of the last attempt that used this key; 0 means never used.
    last_used_ms: AtomicI64,
}

/// Per-provider counters exposed to the panel.
#[derive(Clone, Debug)]
pub struct ProviderSnapshot {
    pub name: String,
    pub base_url: String,
    pub models: Vec<String>,
    pub requests: u64,
    pub errors: u64,
    pub latency_ms: u64,
    pub keys: Vec<ProviderKeySnapshot>,
}

#[derive(Clone, Debug)]
pub struct ProviderKeySnapshot {
    pub id: String,
    pub masked: String,
    pub enabled: bool,
    pub requests: u64,
    pub errors: u64,
    pub last_used_ms: Option<i64>,
}

/// Counts one upstream attempt against the key that was actually selected.
/// A guard, so every early return and retry is recorded exactly once; success
/// paths call [`KeyAttempt::success`] before returning.
struct KeyAttempt<'a> {
    router: &'a Router,
    provider: String,
    key_id: String,
    started_ms: i64,
    ok: bool,
}

impl KeyAttempt<'_> {
    fn success(&mut self) {
        self.ok = true;
    }
}

impl Drop for KeyAttempt<'_> {
    fn drop(&mut self) {
        self.router
            .record_key_attempt(&self.provider, &self.key_id, self.ok, self.started_ms);
    }
}

fn key_id(key: &str) -> String {
    rr_control::hash_secret(key).as_str().to_string()
}

fn unix_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl Router {
    pub fn new(cfg: Config, ledger: Arc<dyn Ledger>) -> Self {
        // A mock stand must stay deterministic: never let an overlay from an
        // earlier run replace the mock provider table.
        let overlay_path = (!cfg.mock && !cfg.data_root.trim().is_empty())
            .then(|| std::path::Path::new(cfg.data_root.trim()).join("providers.yaml"));
        let mut overlay_warning = None;
        let mut providers = cfg.providers.clone();
        if let Some(path) = &overlay_path {
            match std::fs::read_to_string(path) {
                Ok(raw) => match serde_yaml::from_str::<ProviderOverlay>(&raw) {
                    Ok(overlay) => providers = overlay.providers,
                    Err(e) => {
                        overlay_warning = Some(format!(
                            "providers: {} is unreadable ({e}); using the config table",
                            path.display()
                        ));
                    }
                },
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    overlay_warning = Some(format!(
                        "providers: cannot read {} ({e}); using the config table",
                        path.display()
                    ));
                }
            }
        }
        Self {
            cfg,
            providers: RwLock::new(providers),
            provider_write: Mutex::new(()),
            overlay_path,
            overlay_warning: Mutex::new(overlay_warning),
            client: Client::builder(TokioExecutor::new()).build_http(),
            ledger,
            runtimes: Mutex::new(HashMap::new()),
            pool: None,
            gate_clients: Mutex::new(HashMap::new()),
        }
    }

    fn providers_snapshot(&self) -> Vec<ProviderConfig> {
        self.providers
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// A provider by name from the live table (panel and test-provider paths).
    pub fn provider(&self, name: &str) -> Option<ProviderConfig> {
        self.providers
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .find(|p| p.name == name)
            .cloned()
    }

    /// Non-fatal provider-overlay problem, if any.
    pub fn provider_warning(&self) -> Option<String> {
        self.overlay_warning
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Create or replace one provider in the live table and persist the table
    /// as a complete overlay. A persistence failure leaves the runtime table
    /// untouched, so the panel and the next restart cannot disagree silently.
    pub fn upsert_provider(&self, provider: ProviderConfig) -> Result<(), String> {
        let _write = self
            .provider_write
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let name = provider.name.trim().to_string();
        if name.is_empty() {
            return Err("provider name is required".into());
        }
        if !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        {
            return Err("provider name may contain only letters, digits, - _ and .".into());
        }
        let uri: Uri = provider
            .base_url
            .trim()
            .parse()
            .map_err(|e| format!("invalid base_url: {e}"))?;
        match uri.scheme_str() {
            Some("https") => {}
            Some("http") => {
                if provider.uses_gate() {
                    return Err("gate transport requires an https base_url".into());
                }
            }
            _ => return Err("base_url must be http:// or https://".into()),
        }
        let transport = provider.transport.trim().to_ascii_lowercase();
        if !transport.is_empty() && transport != "direct" && transport != "gate" {
            return Err("transport must be direct or gate".into());
        }
        let mut provider = provider;
        provider.name = name;
        provider.transport = if transport.is_empty() {
            "direct".into()
        } else {
            transport
        };
        provider.proxy = provider.proxy.filter(|p| !p.trim().is_empty());
        provider.api_keys.retain(|k| !k.trim().is_empty());
        let mut next = self.providers_snapshot();
        if provider.api_keys.is_empty() {
            // The panel never receives raw secrets, so an edit carries an empty
            // key list. Treat that as "keep the stored keys" instead of
            // silently disabling a working provider; adding keys is explicit.
            if let Some(existing) = next.iter().find(|p| p.name == provider.name) {
                provider.api_keys = existing.api_keys.clone();
            }
        }
        if provider.transport == "gate" && provider.proxy.is_none() {
            // Same rule for the egress proxy: an empty form field keeps the
            // stored proxy, so editing models/base_url cannot silently move a
            // gated provider onto the pool.
            if let Some(existing) = next.iter().find(|p| p.name == provider.name) {
                provider.proxy = existing.proxy.clone();
            }
        }
        if provider.transport == "direct" && provider.proxy.is_some() {
            return Err("proxy is only applied by gate transport".into());
        }
        if let Some(existing) = next.iter().find(|p| p.name == provider.name) {
            // The panel form predates the advanced provider fields; an empty
            // value there means "not edited", not "wipe the imported config".
            if provider.auth_mode.trim().is_empty() {
                provider.auth_mode = existing.auth_mode.clone();
            }
            if provider.headers.is_empty() {
                provider.headers = existing.headers.clone();
            }
            if provider.user_agent.trim().is_empty() {
                provider.user_agent = existing.user_agent.clone();
            }
            if provider.disabled_models.is_empty() {
                provider.disabled_models = existing.disabled_models.clone();
            }
            if provider.model_reasoning.is_empty() {
                provider.model_reasoning = existing.model_reasoning.clone();
            }
        }
        match next.iter_mut().find(|p| p.name == provider.name) {
            Some(slot) => *slot = provider.clone(),
            None => next.push(provider.clone()),
        }
        self.persist_providers(&next)?;
        *self
            .providers
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = next;
        // A changed base URL/host or key set must not reuse the old cache entry.
        self.gate_clients
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&provider.name);
        Ok(())
    }

    /// Remove one provider from the live table and persist the table.
    pub fn delete_provider(&self, name: &str) -> Result<(), String> {
        let _write = self
            .provider_write
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut next = self.providers_snapshot();
        let before = next.len();
        next.retain(|p| p.name != name);
        if next.len() == before {
            return Err(format!("unknown provider {name:?}"));
        }
        self.persist_providers(&next)?;
        *self
            .providers
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = next;
        self.gate_clients
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(name);
        self.runtimes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(name);
        Ok(())
    }

    fn persist_providers(&self, providers: &[ProviderConfig]) -> Result<(), String> {
        let Some(path) = &self.overlay_path else {
            return Ok(());
        };
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("create {}: {e}", parent.display()))?;
        }
        let raw = serde_yaml::to_string(&ProviderOverlay {
            providers: providers.to_vec(),
        })
        .map_err(|e| format!("serialize providers: {e}"))?;
        let tmp = path.with_extension(format!("yaml.tmp.{}", std::process::id()));
        std::fs::write(&tmp, raw).map_err(|e| format!("write {}: {e}", tmp.display()))?;
        match std::fs::rename(&tmp, path) {
            Ok(()) => Ok(()),
            Err(rename_err) => {
                // Windows cannot replace an existing file with rename(). Keep
                // the write durable: replace, then move the temp into place.
                if path.exists() {
                    std::fs::remove_file(path)
                        .map_err(|e| format!("replace {}: {e}", path.display()))?;
                    std::fs::rename(&tmp, path)
                        .map_err(|e| format!("write {}: {e}", path.display()))
                } else {
                    let _ = std::fs::remove_file(&tmp);
                    Err(format!("write {}: {rename_err}", path.display()))
                }
            }
        }
    }

    /// Attach the pool control client used to lease an egress per gate attempt.
    pub fn with_pool(mut self, pool: Arc<PoolClient>) -> Self {
        self.pool = Some(pool);
        self
    }

    /// The pool client, when this process leases lanes.
    pub fn pool(&self) -> Option<&Arc<PoolClient>> {
        self.pool.as_ref()
    }

    /// Inject a gate client (tests use `PlainTcp`; production builds one from
    /// the provider host with the measured hello).
    pub fn with_gate_client(
        mut self,
        provider: impl Into<String>,
        client: Arc<rr_gate::GateClient>,
    ) -> Self {
        self.gate_clients
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(provider.into(), client);
        self
    }

    fn gate_client(&self, provider: &ProviderConfig) -> Result<Arc<rr_gate::GateClient>, String> {
        if let Some(client) = self
            .gate_clients
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&provider.name)
            .cloned()
        {
            return Ok(client);
        }
        let uri: Uri = provider
            .base_url
            .parse()
            .map_err(|e| format!("invalid base_url {}: {e}", provider.base_url))?;
        if uri.scheme_str() != Some("https") {
            return Err(format!(
                "gate transport for provider {} requires an https base_url",
                provider.name
            ));
        }
        let host = uri
            .host()
            .ok_or_else(|| format!("base_url {} has no host", provider.base_url))?
            .to_string();
        let transport = rr_gate::ShapedRustlsTransport::with_cli_shape(host)
            .map_err(|e| format!("gate transport for {}: {e}", provider.name))?;
        let client = Arc::new(rr_gate::GateClient::new(Arc::new(transport)));
        self.gate_clients
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(provider.name.clone(), client.clone());
        Ok(client)
    }

    /// Real per-provider counters from the routing path.
    pub fn provider_snapshots(&self) -> Vec<ProviderSnapshot> {
        let providers = self.providers_snapshot();
        let runtimes = self
            .runtimes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        providers
            .into_iter()
            .map(|p| {
                let runtime = runtimes.get(&p.name);
                let key_stats: HashMap<String, (u64, u64, Option<i64>)> = runtime
                    .map(|r| {
                        r.keys
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .iter()
                            .map(|(id, stats)| {
                                let used = stats.last_used_ms.load(Ordering::Relaxed);
                                (
                                    id.clone(),
                                    (
                                        stats.requests.load(Ordering::Relaxed),
                                        stats.errors.load(Ordering::Relaxed),
                                        (used > 0).then_some(used),
                                    ),
                                )
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                ProviderSnapshot {
                    name: p.name.clone(),
                    base_url: p.base_url.clone(),
                    models: p.models.clone(),
                    requests: runtime
                        .map(|r| r.requests.load(Ordering::Relaxed))
                        .unwrap_or(0),
                    errors: runtime
                        .map(|r| r.errors.load(Ordering::Relaxed))
                        .unwrap_or(0),
                    latency_ms: runtime
                        .map(|r| r.last_latency_ms.load(Ordering::Relaxed))
                        .unwrap_or(0),
                    keys: p
                        .api_keys
                        .iter()
                        .map(|key| {
                            let id = key_id(key);
                            let (requests, errors, last_used_ms) =
                                key_stats.get(&id).copied().unwrap_or((0, 0, None));
                            ProviderKeySnapshot {
                                id,
                                masked: mask_key(key),
                                enabled: true,
                                requests,
                                errors,
                                last_used_ms,
                            }
                        })
                        .collect(),
                }
            })
            .collect()
    }

    fn record_provider(&self, name: &str, ok: bool, elapsed: Duration) {
        let mut runtimes = self
            .runtimes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let runtime = runtimes.entry(name.to_string()).or_default();
        runtime.requests.fetch_add(1, Ordering::Relaxed);
        if !ok {
            runtime.errors.fetch_add(1, Ordering::Relaxed);
        }
        runtime.last_latency_ms.store(
            elapsed.as_millis().min(u128::from(u64::MAX)) as u64,
            Ordering::Relaxed,
        );
    }

    fn record_key_attempt(&self, name: &str, key_id: &str, ok: bool, started_ms: i64) {
        let mut runtimes = self
            .runtimes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let runtime = runtimes.entry(name.to_string()).or_default();
        let mut keys = runtime
            .keys
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let stats = keys.entry(key_id.to_string()).or_default();
        stats.requests.fetch_add(1, Ordering::Relaxed);
        if !ok {
            stats.errors.fetch_add(1, Ordering::Relaxed);
        }
        stats
            .last_used_ms
            .store(started_ms.max(0), Ordering::Relaxed);
    }

    pub fn config(&self) -> &Config {
        &self.cfg
    }

    /// Advertised catalog: the stable `auto` route, then explicit models and
    /// `provider/model` aliases, sorted.
    pub fn models(&self) -> Vec<String> {
        let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
        seen.insert("auto".into());
        let mut out = vec!["auto".to_string()];
        for p in self.providers_snapshot() {
            for m in &p.models {
                if m.is_empty() || m == "*" {
                    continue;
                }
                if seen.insert(m.clone()) {
                    out.push(m.clone());
                }
                let pinned = format!("{}/{}", p.name, m);
                if seen.insert(pinned.clone()) {
                    out.push(pinned);
                }
            }
        }
        out[1..].sort();
        out
    }

    /// Candidate providers for one requested model, with whole-id publishers
    /// first. `upstream_model` is what the provider should see.
    fn resolve(&self, requested: &str) -> Option<(String, Vec<ProviderConfig>)> {
        let mut model = requested.to_string();
        for _ in 0..3 {
            if let Some(rest) = model.strip_prefix("ai-router/") {
                if rest.is_empty() {
                    break;
                }
                model = rest.to_string();
            } else {
                break;
            }
        }
        let providers = self.providers_snapshot();
        // Whole-id precedence: a provider that publishes the composite id
        // keeps it even when the first segment names another provider.
        let whole = providers.iter().any(|p| p.publishes(&model));
        if !whole {
            if let Some((prov, real)) = model.split_once('/') {
                if prov.is_empty() || real.is_empty() {
                    return None;
                }
                let p = providers.iter().find(|p| p.name == prov)?.clone();
                if !p.allows(real) {
                    return None;
                }
                return Some((real.to_string(), vec![p]));
            }
        }
        let mut candidates: Vec<ProviderConfig> =
            providers.into_iter().filter(|p| p.allows(&model)).collect();
        if candidates.is_empty() {
            return None;
        }
        candidates.sort_by_key(|p| !p.publishes(&model));
        Some((model, candidates))
    }

    pub async fn call(
        &self,
        id: &str,
        requested_model: &str,
        body: Bytes,
        stream: bool,
    ) -> Result<UpstreamResponse, GatewayError> {
        let Some((upstream_model, candidates)) = self.resolve(requested_model) else {
            return Err(GatewayError::NoCandidates {
                model: requested_model.to_string(),
            });
        };
        let started = Instant::now();
        let mut attempts = 0u32;
        let mut last_err: Option<GatewayError> = None;

        for provider in candidates {
            let provider_started = Instant::now();
            let mut upstream_body = Bytes::from(set_model(&body, &upstream_model));
            if let Some(effort) = reasoning_effort_for(&provider, requested_model, &upstream_model)
            {
                upstream_body = apply_reasoning_policy(&upstream_body, &effort);
            }
            let max_attempts = if provider.uses_gate() {
                gate_attempts()
            } else if provider.api_keys.is_empty() {
                DEFAULT_ATTEMPTS
            } else {
                (provider.api_keys.len() as u32).clamp(DEFAULT_ATTEMPTS, 8)
            };
            for attempt in 0..max_attempts {
                attempts += 1;
                let key = if provider.api_keys.is_empty() {
                    None
                } else {
                    Some(&provider.api_keys[(attempt as usize) % provider.api_keys.len()])
                };
                let mut key_attempt = key.map(|key| KeyAttempt {
                    router: self,
                    provider: provider.name.clone(),
                    key_id: key_id(key),
                    started_ms: unix_ms(),
                    ok: false,
                });
                let url = endpoint_url(&provider.base_url, "/chat/completions");
                if provider.uses_gate() {
                    let uri: Uri = match url.parse() {
                        Ok(uri) => uri,
                        Err(e) => {
                            last_err = Some(GatewayError::Transport(format!(
                                "invalid upstream url {url}: {e}"
                            )));
                            break;
                        }
                    };
                    let host = match uri.host() {
                        Some(host) => host.to_string(),
                        None => {
                            last_err = Some(GatewayError::Transport(format!(
                                "upstream url {url} has no host"
                            )));
                            break;
                        }
                    };
                    let port = uri.port_u16().unwrap_or(match uri.scheme_str() {
                        Some("http") => 80,
                        _ => 443,
                    });
                    let path = uri
                        .path_and_query()
                        .map(|p| p.as_str())
                        .unwrap_or("/")
                        .to_string();
                    let client = match self.gate_client(&provider) {
                        Ok(client) => client,
                        Err(e) => {
                            last_err = Some(GatewayError::Transport(e));
                            break;
                        }
                    };
                    // Lease one lane per attempt. A pool refusal is an empty
                    // egress verdict, not a model failure.
                    let mut lease: Option<PoolLane> = None;
                    let proxy: Option<String> = if let Some(pool) = &self.pool {
                        match pool.acquire().await {
                            Ok(lane) => {
                                let proxy = lane.proxy_url.clone();
                                lease = Some(lane);
                                Some(proxy)
                            }
                            Err(e) => {
                                last_err = Some(GatewayError::Upstream {
                                    status: 503,
                                    message: format!("no usable egress: pool acquire failed: {e}"),
                                    retry_after: None,
                                    attempts,
                                    retry_ms: started.elapsed().as_millis() as u64,
                                });
                                break;
                            }
                        }
                    } else {
                        provider.proxy.clone()
                    };
                    // The free gate only admits `stream:true`; a non-stream
                    // client is still sent through the SSE path and the
                    // completion is reassembled after the body.
                    let upstream_body = Bytes::from(crate::tools::normalize_gate_output_cap(
                        &upstream_body,
                        32_000,
                    ));
                    let gate_body = canonical_gate_body(&upstream_body, true);
                    let gate_headers =
                        gate_headers(&host, &gate_seed(&proxy, attempt), gate_body.len());
                    let mut record = UpstreamRecord {
                        provider: provider.name.clone(),
                        url: url.clone(),
                        model: upstream_model.clone(),
                        attempt,
                        headers: gate_headers
                            .iter()
                            .map(|h| (h.name.clone(), h.value.clone()))
                            .collect(),
                        body: gate_body.clone(),
                        proxy: proxy.clone(),
                    };
                    redact_upstream(&mut record);
                    self.ledger.upstream(id, record);

                    let shape_ok = rr_gate::gated_shape_complete(&gate_body, true);
                    let request = rr_gate::GateRequest::new(
                        proxy,
                        host,
                        port,
                        "POST",
                        path,
                        gate_headers,
                        gate_body,
                        shape_ok,
                    );
                    match client.execute(request).await {
                        Ok(resp) => {
                            let status = resp.status;
                            let classification = resp.classification.clone();
                            let headers_for_class = resp.headers.clone();
                            let mut response_headers: Vec<(String, String)> = resp
                                .headers
                                .iter()
                                .map(|h| (h.name.clone(), h.value.clone()))
                                .collect();
                            let mut content_type =
                                resp.headers.get("content-type").unwrap_or("").to_string();
                            let retry_after = resp.headers.get("retry-after").map(str::to_string);
                            let mut body = resp.body;
                            if (200..300).contains(&status) {
                                if stream {
                                    let guard = lease.take().map(|lane| {
                                        LeaseGuard::new(
                                            self.pool.clone().expect("lease without pool"),
                                            lane.lease_id,
                                        )
                                    });
                                    let stream = futures_util::stream::unfold(
                                        (body, guard),
                                        |(mut body, guard)| async move {
                                            match body.next_chunk(32 * 1024).await {
                                                Ok(Some(chunk)) => Some((
                                                    Ok::<Bytes, String>(chunk),
                                                    (body, guard),
                                                )),
                                                Ok(None) => None,
                                                Err(e) => Some((Err(e.to_string()), (body, guard))),
                                            }
                                        },
                                    );
                                    if let Some(attempt) = key_attempt.as_mut() {
                                        attempt.success();
                                    }
                                    self.record_provider(
                                        &provider.name,
                                        true,
                                        provider_started.elapsed(),
                                    );
                                    return Ok(UpstreamResponse {
                                        provider: provider.name.clone(),
                                        model: upstream_model.clone(),
                                        status,
                                        headers: response_headers,
                                        content_type,
                                        retry_after,
                                        body: UpstreamBody::Stream(Box::pin(stream)),
                                    });
                                }
                                let mut raw = match body.read_to_end(64 * 1024).await {
                                    Ok(raw) => Bytes::from(raw),
                                    Err(e) => {
                                        if let Some(lane) = lease.take() {
                                            self.release_lane(lane).await;
                                        }
                                        self.record_provider(
                                            &provider.name,
                                            false,
                                            provider_started.elapsed(),
                                        );
                                        return Err(GatewayError::Transport(e.to_string()));
                                    }
                                };
                                if let Some(lane) = lease.take() {
                                    self.release_lane(lane).await;
                                }
                                if provider.uses_gate() && !stream {
                                    // The gate only emits SSE. Reassemble it
                                    // for a non-stream OpenAI client instead of
                                    // handing `text/event-stream` to code that
                                    // asked for one JSON object.
                                    raw = sse_to_completion(&raw, &upstream_model);
                                    content_type = "application/json".to_string();
                                    response_headers.retain(|(name, _)| {
                                        !name.eq_ignore_ascii_case("content-type")
                                    });
                                    response_headers
                                        .push(("content-type".into(), content_type.clone()));
                                }
                                if let Some(attempt) = key_attempt.as_mut() {
                                    attempt.success();
                                }
                                self.record_provider(
                                    &provider.name,
                                    true,
                                    provider_started.elapsed(),
                                );
                                return Ok(UpstreamResponse {
                                    provider: provider.name.clone(),
                                    model: upstream_model.clone(),
                                    status,
                                    headers: response_headers,
                                    content_type,
                                    retry_after,
                                    body: UpstreamBody::Bytes(raw),
                                });
                            }
                            let raw = body
                                .read_to_end(64 * 1024)
                                .await
                                .map(Bytes::from)
                                .unwrap_or_default();
                            let classified = classification.or_else(|| {
                                rr_gate::classify(status, &headers_for_class, &raw, shape_ok)
                            });
                            let session_burn = classified.as_ref().is_some_and(|c| {
                                matches!(
                                    c.kind,
                                    rr_common::GateErrorKind::Session
                                        | rr_common::GateErrorKind::Group
                                )
                            });
                            let message = upstream_message(status, &raw);
                            let terminal_gate =
                                status == 403 && message.to_lowercase().contains("account gate:");
                            last_err = Some(GatewayError::Upstream {
                                status,
                                message,
                                retry_after,
                                attempts,
                                retry_ms: started.elapsed().as_millis() as u64,
                            });
                            if session_burn {
                                if let Some(lane) = lease.take() {
                                    if let Some(pool) = &self.pool {
                                        if let Err(e) = pool.release(&lane.lease_id).await {
                                            tracing::warn!(error = %e, "pool release failed");
                                        }
                                        for e in pool.repair_lane(&lane.id).await {
                                            tracing::warn!(error = %e, "pool repair failed");
                                        }
                                    }
                                }
                                tracing::warn!(
                                    status,
                                    attempt,
                                    "gate session/group refusal: released lane, redrew/rotated, retrying the same body"
                                );
                                if attempt + 1 < max_attempts {
                                    tokio::time::sleep(Duration::from_millis(50)).await;
                                }
                                continue;
                            }
                            if let Some(lane) = lease.take() {
                                self.release_lane(lane).await;
                            }
                            if terminal_gate {
                                self.record_provider(
                                    &provider.name,
                                    false,
                                    provider_started.elapsed(),
                                );
                                return Err(last_err.unwrap());
                            }
                            let retryable = matches!(status, 401 | 408 | 425 | 429 | 500..=599);
                            if !retryable {
                                break;
                            }
                            if attempt + 1 < max_attempts {
                                tokio::time::sleep(Duration::from_millis(
                                    25 * u64::from(attempt + 1),
                                ))
                                .await;
                            }
                        }
                        Err(e) => {
                            if let Some(lane) = lease.take() {
                                self.release_lane(lane).await;
                            }
                            last_err = Some(GatewayError::Transport(e.to_string()));
                            if attempt + 1 < max_attempts {
                                tokio::time::sleep(Duration::from_millis(
                                    25 * u64::from(attempt + 1),
                                ))
                                .await;
                            }
                        }
                    }
                    continue;
                }
                let headers = self.build_headers(&provider, key, stream);
                let mut record = UpstreamRecord {
                    provider: provider.name.clone(),
                    url: url.clone(),
                    model: upstream_model.clone(),
                    attempt,
                    headers: headers
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_string()))
                        .collect(),
                    body: upstream_body.clone(),
                    proxy: provider.proxy.clone(),
                };
                redact_upstream(&mut record);
                self.ledger.upstream(id, record);

                match self
                    .send_with_redirects(&url, &headers, upstream_body.clone())
                    .await
                {
                    Ok(resp) => {
                        let status = resp.status().as_u16();
                        let response_headers = collect_headers(resp.headers());
                        let content_type = resp
                            .headers()
                            .get(CONTENT_TYPE)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let retry_after = resp
                            .headers()
                            .get("retry-after")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        if (200..300).contains(&status) {
                            let body = if stream {
                                let s = resp
                                    .into_body()
                                    .into_data_stream()
                                    .map(|r| r.map_err(|e| e.to_string()));
                                UpstreamBody::Stream(Box::pin(s))
                            } else {
                                match read_full(resp.into_body()).await {
                                    Ok(b) => UpstreamBody::Bytes(b),
                                    Err(e) => {
                                        self.record_provider(
                                            &provider.name,
                                            false,
                                            provider_started.elapsed(),
                                        );
                                        return Err(GatewayError::Transport(e));
                                    }
                                }
                            };
                            if let Some(attempt) = key_attempt.as_mut() {
                                attempt.success();
                            }
                            self.record_provider(&provider.name, true, provider_started.elapsed());
                            return Ok(UpstreamResponse {
                                provider: provider.name.clone(),
                                model: upstream_model.clone(),
                                status,
                                headers: response_headers,
                                content_type,
                                retry_after,
                                body,
                            });
                        }

                        let raw = read_full(resp.into_body()).await.unwrap_or_default();
                        let message = upstream_message(status, &raw);
                        // A terminal account verdict must be surfaced, not
                        // masked by a wildcard provider behind it.
                        let terminal_gate =
                            status == 403 && message.to_lowercase().contains("account gate:");
                        last_err = Some(GatewayError::Upstream {
                            status,
                            message,
                            retry_after,
                            attempts,
                            retry_ms: started.elapsed().as_millis() as u64,
                        });
                        if terminal_gate {
                            self.record_provider(&provider.name, false, provider_started.elapsed());
                            return Err(last_err.unwrap());
                        }
                        let retryable = matches!(status, 401 | 408 | 425 | 429 | 500..=599);
                        if !retryable {
                            break;
                        }
                        if attempt + 1 < max_attempts {
                            // Short paced retry; a day-scale Retry-After is
                            // the client contract's business, not a sleep.
                            tokio::time::sleep(Duration::from_millis(25 * u64::from(attempt + 1)))
                                .await;
                        }
                    }
                    Err(e) => {
                        last_err = Some(GatewayError::Transport(e));
                        if attempt + 1 < max_attempts {
                            tokio::time::sleep(Duration::from_millis(25 * u64::from(attempt + 1)))
                                .await;
                        }
                    }
                }
            }
            self.record_provider(&provider.name, false, provider_started.elapsed());
        }

        Err(match last_err {
            Some(GatewayError::Upstream {
                status,
                message,
                retry_after,
                ..
            }) => GatewayError::Upstream {
                status,
                message,
                retry_after,
                attempts,
                retry_ms: started.elapsed().as_millis() as u64,
            },
            Some(other) => other,
            None => GatewayError::Transport("no upstream candidate attempted".into()),
        })
    }

    async fn release_lane(&self, lane: PoolLane) {
        if let Some(pool) = &self.pool {
            if let Err(e) = pool.release(&lane.lease_id).await {
                tracing::warn!(error = %e, lease = %lane.lease_id, "pool release failed");
            }
        }
    }

    fn build_headers(
        &self,
        provider: &ProviderConfig,
        key: Option<&String>,
        stream: bool,
    ) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        h.insert(
            ACCEPT,
            HeaderValue::from_static(if stream {
                "text/event-stream"
            } else {
                "application/json"
            }),
        );
        match provider.auth_mode.trim().to_ascii_lowercase().as_str() {
            "none" => {}
            "public" => {
                h.insert(AUTHORIZATION, HeaderValue::from_static("Bearer public"));
            }
            "api-key" => {
                if let Some(key) = key {
                    if let Ok(v) = HeaderValue::from_str(key) {
                        h.insert("api-key", v);
                    }
                }
            }
            _ => {
                if let Some(key) = key {
                    if let Ok(v) = HeaderValue::from_str(&format!("Bearer {key}")) {
                        h.insert(AUTHORIZATION, v);
                    }
                }
            }
        }
        if !provider.user_agent.trim().is_empty() {
            if let Ok(v) = HeaderValue::from_str(&provider.user_agent) {
                h.insert(http::header::USER_AGENT, v);
            }
        }
        // Provider-pinned static headers go last, like the Go router: they
        // must not be lost to a default.
        for (k, v) in &provider.headers {
            if let (Ok(name), Ok(value)) = (
                http::header::HeaderName::from_bytes(k.as_bytes()),
                HeaderValue::from_str(v),
            ) {
                h.insert(name, value);
            }
        }
        h
    }

    async fn send_with_redirects(
        &self,
        url: &str,
        headers: &HeaderMap,
        body: Bytes,
    ) -> Result<http::Response<hyper::body::Incoming>, String> {
        let mut current = url.to_string();
        for _ in 0..=MAX_REDIRECTS {
            let req = build_request(&current, headers, body.clone())?;
            let resp = self.client.request(req).await.map_err(|e| e.to_string())?;
            let status = resp.status().as_u16();
            if matches!(status, 301 | 302 | 303 | 307 | 308) {
                if let Some(location) = resp.headers().get(LOCATION) {
                    let loc = location.to_str().map_err(|e| e.to_string())?;
                    current = resolve_location(&current, loc);
                    continue;
                }
            }
            return Ok(resp);
        }
        Err(format!(
            "redirect chain exceeded {MAX_REDIRECTS} hops for {url}"
        ))
    }
}

/// Releases a streaming lease when the response body is finished or dropped.
struct LeaseGuard {
    pool: Arc<PoolClient>,
    lease_id: String,
}

impl LeaseGuard {
    fn new(pool: Arc<PoolClient>, lease_id: String) -> Self {
        Self { pool, lease_id }
    }
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        let pool = self.pool.clone();
        let lease_id = self.lease_id.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                if let Err(e) = pool.release(&lease_id).await {
                    tracing::warn!(error = %e, lease = %lease_id, "stream lease release failed");
                }
            });
        }
    }
}

/// The official CLI's request body carries an `<env>` head and at least two
/// tool entries; the free gate refuses anything else. OMP already sends a
/// full tool list, so its body is preserved; a minimal client (curl, a smoke
/// request) gets the same gate probe tools rather than a 400/429.
fn canonical_gate_body(body: &[u8], stream: bool) -> Bytes {
    let canon_head = rr_gate::canon_env_block_now();
    let shaped = rr_gate::canonicalize_body(body, &canon_head);
    let Ok(serde_json::Value::Object(mut top)) = serde_json::from_slice(&shaped) else {
        return Bytes::from(shaped);
    };
    let tools_ok = top
        .get("tools")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|tools| tools.len() >= 2);
    if !tools_ok {
        top.insert("tools".to_string(), rr_gate::gate_probe_tools());
    }
    if stream {
        top.insert("stream".to_string(), serde_json::Value::Bool(true));
    }
    serde_json::to_vec(&serde_json::Value::Object(top))
        .map(Bytes::from)
        .unwrap_or_else(|_| Bytes::from(shaped))
}

/// Reassemble one gate SSE turn into a non-stream OpenAI completion. Only the
/// fields an OpenAI client needs are synthesized; text, reasoning, tool-call
/// arguments and usage are copied from the wire.
fn sse_to_completion(raw: &[u8], model: &str) -> Bytes {
    let mut content = String::new();
    let mut reasoning = String::new();
    let mut calls: Vec<serde_json::Value> = Vec::new();
    let mut finish_reason = "stop".to_string();
    let mut usage: Option<serde_json::Value> = None;
    let mut id = String::new();
    let mut created = 0u64;
    let mut saw_chunk = false;

    for line in raw.split(|b| *b == b'\n') {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        let Some(data) = line.strip_prefix(b"data:") else {
            continue;
        };
        let data = data.strip_prefix(b" ").unwrap_or(data);
        if data == b"[DONE]" {
            continue;
        }
        let Ok(chunk) = serde_json::from_slice::<serde_json::Value>(data) else {
            continue;
        };
        saw_chunk = true;
        if let Some(value) = chunk.get("id").and_then(serde_json::Value::as_str) {
            if id.is_empty() {
                id = value.to_string();
            }
        }
        if let Some(value) = chunk.get("created").and_then(serde_json::Value::as_u64) {
            if created == 0 {
                created = value;
            }
        }
        if let Some(value) = chunk.get("usage").filter(|value| !value.is_null()) {
            usage = Some(value.clone());
        }
        let Some(choice) = chunk
            .get("choices")
            .and_then(serde_json::Value::as_array)
            .and_then(|choices| choices.first())
        else {
            continue;
        };
        if let Some(reason) = choice
            .get("finish_reason")
            .and_then(serde_json::Value::as_str)
        {
            if !reason.is_empty() {
                finish_reason = reason.to_string();
            }
        }
        let Some(delta) = choice.get("delta") else {
            continue;
        };
        if let Some(text) = delta.get("content").and_then(serde_json::Value::as_str) {
            content.push_str(text);
        }
        if let Some(text) = delta
            .get("reasoning_content")
            .or_else(|| delta.get("reasoning"))
            .and_then(serde_json::Value::as_str)
        {
            reasoning.push_str(text);
        }
        if let Some(tool_calls) = delta
            .get("tool_calls")
            .and_then(serde_json::Value::as_array)
        {
            for tool in tool_calls {
                let index = tool
                    .get("index")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(calls.len() as u64) as usize;
                while calls.len() <= index {
                    calls.push(serde_json::json!({
                        "id": "",
                        "type": "function",
                        "function": {"name": "", "arguments": ""}
                    }));
                }
                let target = &mut calls[index];
                if let Some(value) = tool.get("id").and_then(serde_json::Value::as_str) {
                    target["id"] = serde_json::Value::String(value.to_string());
                }
                if let Some(value) = tool.get("type").and_then(serde_json::Value::as_str) {
                    target["type"] = serde_json::Value::String(value.to_string());
                }
                let Some(function) = tool.get("function") else {
                    continue;
                };
                if let Some(value) = function.get("name").and_then(serde_json::Value::as_str) {
                    let current = target["function"]["name"].as_str().unwrap_or("");
                    target["function"]["name"] =
                        serde_json::Value::String(format!("{current}{value}"));
                }
                if let Some(value) = function
                    .get("arguments")
                    .and_then(serde_json::Value::as_str)
                {
                    let current = target["function"]["arguments"].as_str().unwrap_or("");
                    target["function"]["arguments"] =
                        serde_json::Value::String(format!("{current}{value}"));
                }
            }
        }
    }

    if !saw_chunk {
        return Bytes::from(raw.to_vec());
    }
    let mut message = serde_json::json!({
        "role": "assistant",
        "content": content,
    });
    if !reasoning.is_empty() {
        message["reasoning_content"] = serde_json::Value::String(reasoning);
    }
    if !calls.is_empty() {
        message["tool_calls"] = serde_json::Value::Array(calls);
    }
    let mut body = serde_json::json!({
        "id": if id.is_empty() { format!("chatcmpl-{}", std::process::id()) } else { id },
        "object": "chat.completion",
        "created": if created == 0 { 0 } else { created },
        "model": model,
        "choices": [{
            "index": 0,
            "message": message,
            "finish_reason": finish_reason,
        }],
    });
    if let Some(usage) = usage {
        body["usage"] = usage;
    }
    Bytes::from(serde_json::to_vec(&body).unwrap_or_else(|_| raw.to_vec()))
}

/// The opencode 2.x request head, including the Host, UA, project and both
/// session aliases. A bare Content-Type/Accept head reached Cloudflare as a
/// 400, not even as far as the quota gate.
/// Resolve the operator's reasoning effort for a provider/model pair.
///
/// Mirrors the Go `Router.ProviderEffort` plus `ensureReasoningMax`: a pinned
/// `provider/model` reads that provider's `model_reasoning`; otherwise the
/// upstream id and the bare requested id are tried. When no policy exists,
/// only the known reasoning families get their maximum injected, so arbitrary
/// upstreams never see unknown fields.
fn reasoning_effort_for(
    provider: &ProviderConfig,
    requested_model: &str,
    upstream_model: &str,
) -> Option<String> {
    let mut model = requested_model.trim();
    for _ in 0..3 {
        match model.strip_prefix("ai-router/") {
            Some(rest) if !rest.is_empty() => model = rest,
            _ => break,
        }
    }
    if let Some((prov, real)) = model.split_once('/') {
        if prov == provider.name && !real.is_empty() {
            if let Some(effort) = provider.model_reasoning.get(real) {
                return effective_effort(effort);
            }
        }
        model = real;
    }
    for key in [upstream_model, model] {
        if let Some(effort) = provider.model_reasoning.get(key) {
            return effective_effort(effort);
        }
    }
    let family = format!("{upstream_model} {model}").to_ascii_lowercase();
    if family.contains("muse-spark") || family.contains("mimo") {
        return Some("xhigh".into());
    }
    if family.contains("x-preview") {
        return Some("max".into());
    }
    None
}

fn effective_effort(effort: &str) -> Option<String> {
    let effort = effort.trim();
    if effort.is_empty() || effort.eq_ignore_ascii_case("auto") {
        None
    } else {
        Some(effort.to_string())
    }
}

fn effort_rank(effort: &str) -> u8 {
    match effort.trim().to_ascii_lowercase().as_str() {
        "none" | "off" | "minimal" | "disabled" => 0,
        "low" => 1,
        "medium" | "mid" => 2,
        "high" => 3,
        "xhigh" => 4,
        "max" => 5,
        _ => 0,
    }
}

fn reasoning_effort_string(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Object(map) => map
            .get("effort")
            .or_else(|| map.get("type"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .to_string(),
        _ => String::new(),
    }
}

/// Apply the operator effort as a floor, replacing every control alias with
/// one shape. A client that asked for a deeper level keeps it (Go parity).
fn apply_reasoning_policy(body: &Bytes, effort: &str) -> Bytes {
    let Ok(serde_json::Value::Object(mut map)) = serde_json::from_slice(body) else {
        return body.clone();
    };
    let mut client = String::new();
    for key in [
        "reasoning",
        "reasoning_effort",
        "reasoning_level",
        "thinking",
        "reasoning_config",
        "thinking_level",
    ] {
        if let Some(value) = map.remove(key) {
            if client.is_empty() {
                client = reasoning_effort_string(&value);
            }
        }
    }
    let model = map
        .get("model")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .to_ascii_lowercase();
    let mut sent = effort.trim().to_string();
    if sent.eq_ignore_ascii_case("max") && (model.contains("muse-spark") || model.contains("mimo"))
    {
        sent = "xhigh".into();
    }
    if effort_rank(&client) > effort_rank(&sent) {
        sent = client;
    }
    map.insert(
        "reasoning_effort".into(),
        serde_json::Value::String(sent.clone()),
    );
    map.insert(
        "reasoning".into(),
        serde_json::json!({"effort": sent, "budget_tokens": 32768}),
    );
    serde_json::to_vec(&serde_json::Value::Object(map))
        .map(Bytes::from)
        .unwrap_or_else(|_| body.clone())
}

fn gate_headers(host: &str, seed: &str, body_len: usize) -> rr_net::Headers {
    let unix_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    let session = rr_gate::mint_session(seed, unix_ms);
    let request = rr_gate::mint_cli_id("msg_", seed, unix_ms);
    rr_gate::opencode_cli_headers(
        host,
        rr_gate::OPENCODE_UA_2X,
        Some(&request),
        Some(&session),
        body_len,
    )
}

fn gate_seed(proxy: &Option<String>, attempt: u32) -> String {
    // The request/session pair must be fresh for every attempt: a day-scale
    // refusal is a verdict on the pair, and reusing it would spend the whole
    // retry budget on one burned identity.
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    format!(
        "opencode|{}|{}|{}|{}",
        proxy.as_deref().unwrap_or("direct"),
        attempt,
        seq,
        std::process::id()
    )
}

fn build_request(
    url: &str,
    headers: &HeaderMap,
    body: Bytes,
) -> Result<Request<Full<Bytes>>, String> {
    let uri: Uri = url
        .parse()
        .map_err(|e| format!("invalid upstream url {url}: {e}"))?;
    let mut req = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .body(Full::new(body))
        .map_err(|e| e.to_string())?;
    *req.headers_mut() = headers.clone();
    Ok(req)
}

fn mask_key(key: &str) -> String {
    let chars: Vec<char> = key.chars().collect();
    if chars.len() <= 8 {
        return "••••".into();
    }
    let head: String = chars[..4].iter().collect();
    let tail: String = chars[chars.len() - 4..].iter().collect();
    format!("{head}…{tail}")
}

fn endpoint_url(base: &str, path: &str) -> String {
    format!("{}{}", base.trim_end_matches('/'), path)
}

fn resolve_location(current: &str, location: &str) -> String {
    if location.starts_with("http://") || location.starts_with("https://") {
        return location.to_string();
    }
    let Ok(uri) = current.parse::<Uri>() else {
        return location.to_string();
    };
    let scheme = uri.scheme_str().unwrap_or("http");
    let authority = uri.authority().map(|a| a.as_str()).unwrap_or("");
    if location.starts_with('/') {
        return format!("{scheme}://{authority}{location}");
    }
    let path = uri.path();
    let base_dir = path.rfind('/').map(|i| &path[..=i]).unwrap_or("/");
    format!("{scheme}://{authority}{base_dir}{location}")
}

fn collect_headers(headers: &HeaderMap) -> Vec<(String, String)> {
    headers
        .iter()
        .map(|(k, v)| (k.as_str().to_string(), v.to_str().unwrap_or("").to_string()))
        .collect()
}

async fn read_full(body: hyper::body::Incoming) -> Result<Bytes, String> {
    body.collect()
        .await
        .map(|c| c.to_bytes())
        .map_err(|e| e.to_string())
}

/// Best-effort human message from an upstream error body. OpenAI-shaped
/// errors name themselves; anything else is passed through trimmed.
fn upstream_message(status: u16, raw: &[u8]) -> String {
    if let Ok(v) = serde_json::from_slice::<serde_json::Value>(raw) {
        if let Some(msg) = v
            .get("error")
            .and_then(|e| e.get("message"))
            .and_then(|m| m.as_str())
            .or_else(|| v.get("message").and_then(|m| m.as_str()))
        {
            if !msg.is_empty() {
                return msg.to_string();
            }
        }
    }
    let text = String::from_utf8_lossy(raw);
    let text = text.trim();
    if text.is_empty() {
        format!("upstream returned HTTP {status}")
    } else {
        text.chars().take(4096).collect()
    }
}

/// Usage from a non-stream upstream body, for the ledger's fourth level.
pub fn usage_from_body(body: &[u8]) -> Option<Usage> {
    #[derive(Deserialize)]
    struct Envelope {
        usage: Option<Usage>,
    }
    serde_json::from_slice::<Envelope>(body)
        .ok()
        .and_then(|e| e.usage)
}

/// Attach provider/model information to a JSON object for diagnostics. Used
/// by tests and future admin endpoints; kept here so the routing view and the
/// implementation cannot diverge.
pub fn model_table(cfg: &Config) -> HashMap<String, Vec<String>> {
    let mut out: HashMap<String, Vec<String>> = HashMap::new();
    for p in &cfg.providers {
        for m in &p.models {
            out.entry(m.clone()).or_default().push(p.name.clone());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn router_with(providers: Vec<ProviderConfig>) -> Router {
        Router::new(
            Config {
                providers,
                ..Default::default()
            },
            Arc::new(crate::ledger::NoopLedger),
        )
    }

    fn prov(name: &str, models: &[&str]) -> ProviderConfig {
        ProviderConfig {
            name: name.into(),
            base_url: "http://127.0.0.1:1/v1".into(),
            models: models.iter().map(|s| s.to_string()).collect(),
            api_keys: vec![],
            transport: "direct".into(),
            proxy: None,
            ..ProviderConfig::default()
        }
    }

    #[test]
    fn pin_syntax_selects_provider_and_bare_model() {
        let r = router_with(vec![prov("a", &["m"]), prov("b", &["m"])]);
        let (model, candidates) = r.resolve("b/m").unwrap();
        assert_eq!(model, "m");
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].name, "b");
    }

    #[test]
    fn whole_id_beats_pin_syntax() {
        let r = router_with(vec![
            prov("a", &["openai/gpt-5"]),
            prov("openai", &["gpt-5"]),
        ]);
        let (model, candidates) = r.resolve("openai/gpt-5").unwrap();
        assert_eq!(model, "openai/gpt-5");
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].name, "a");
    }

    #[test]
    fn repeated_ai_router_prefix_is_stripped() {
        let r = router_with(vec![prov("p", &["m"])]);
        assert_eq!(r.resolve("ai-router/ai-router/p/m").unwrap().0, "m");
    }

    #[test]
    fn wildcard_provider_admits_bare_models() {
        let r = router_with(vec![prov("w", &[])]);
        let (model, c) = r.resolve("plain").unwrap();
        assert_eq!(model, "plain");
        assert_eq!(c.len(), 1);
    }

    #[test]
    fn catalog_lists_auto_and_pins() {
        let r = router_with(vec![prov("p", &["m"])]);
        let models = r.models();
        assert_eq!(models[0], "auto");
        assert!(models.contains(&"m".to_string()));
        assert!(models.contains(&"p/m".to_string()));
    }

    #[test]
    fn provider_overlay_add_delete_and_reload() {
        let dir = std::path::PathBuf::from(".run").join(format!(
            "provider-overlay-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = Config {
            data_root: dir.to_string_lossy().into_owned(),
            providers: vec![prov("a", &["m1"])],
            ..Default::default()
        };
        let ledger: Arc<dyn Ledger> = Arc::new(crate::ledger::NoopLedger);
        let router = Router::new(cfg.clone(), ledger.clone());
        assert!(router.models().contains(&"m1".to_string()));
        router
            .upsert_provider(ProviderConfig {
                name: "b".into(),
                base_url: "http://127.0.0.1:19100/v1".into(),
                models: vec!["m2".into()],
                api_keys: vec![],
                transport: "direct".into(),
                proxy: None,
                ..ProviderConfig::default()
            })
            .unwrap();
        let reloaded = Router::new(cfg.clone(), ledger.clone());
        let models = reloaded.models();
        assert!(models.contains(&"m1".to_string()));
        assert!(models.contains(&"b/m2".to_string()));
        reloaded.delete_provider("a").unwrap();
        let after_delete = Router::new(cfg, ledger);
        let models = after_delete.models();
        assert!(!models.contains(&"m1".to_string()));
        assert!(models.contains(&"m2".to_string()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn provider_upsert_rejects_non_https_gate() {
        let r = router_with(vec![prov("a", &["m"])]);
        let err = r
            .upsert_provider(ProviderConfig {
                name: "g".into(),
                base_url: "http://example.test/v1".into(),
                models: vec!["m".into()],
                api_keys: vec![],
                transport: "gate".into(),
                proxy: None,
                ..ProviderConfig::default()
            })
            .unwrap_err();
        assert!(err.contains("https"));
        assert!(r.provider("g").is_none());
    }

    #[test]
    fn provider_edit_without_keys_keeps_the_stored_keys() {
        let dir = std::path::PathBuf::from(".run").join(format!(
            "provider-keep-keys-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut seeded = prov("a", &["m1"]);
        seeded.api_keys = vec!["sk-1".into()];
        let cfg = Config {
            data_root: dir.to_string_lossy().into_owned(),
            providers: vec![seeded],
            ..Default::default()
        };
        let router = Router::new(cfg, Arc::new(crate::ledger::NoopLedger));
        router
            .upsert_provider(ProviderConfig {
                name: "a".into(),
                base_url: "http://127.0.0.1:19200/v1".into(),
                models: vec!["m2".into()],
                api_keys: vec![],
                transport: "direct".into(),
                proxy: None,
                ..ProviderConfig::default()
            })
            .unwrap();
        let after = router.provider("a").expect("provider");
        assert_eq!(after.api_keys, vec!["sk-1".to_string()]);
        assert_eq!(after.base_url, "http://127.0.0.1:19200/v1");
        assert_eq!(after.models, vec!["m2".to_string()]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn gate_edit_without_proxy_keeps_the_stored_proxy() {
        let dir = std::path::PathBuf::from(".run").join(format!(
            "provider-keep-proxy-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut seeded = prov("gate", &["m1"]);
        seeded.transport = "gate".into();
        seeded.base_url = "https://opencode.ai/inference/v1".into();
        seeded.proxy = Some("http://127.0.0.1:1080".into());
        let cfg = Config {
            data_root: dir.to_string_lossy().into_owned(),
            providers: vec![seeded],
            ..Default::default()
        };
        let router = Router::new(cfg, Arc::new(crate::ledger::NoopLedger));
        router
            .upsert_provider(ProviderConfig {
                name: "gate".into(),
                base_url: "https://opencode.ai/inference/v1".into(),
                models: vec!["m2".into()],
                api_keys: vec![],
                transport: "gate".into(),
                proxy: None,
                ..ProviderConfig::default()
            })
            .unwrap();
        let after = router.provider("gate").expect("provider");
        assert_eq!(after.proxy.as_deref(), Some("http://127.0.0.1:1080"));
        assert_eq!(after.models, vec!["m2".to_string()]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn usage_parsed_from_body() {
        let body = br#"{"choices":[],"usage":{"prompt_tokens":4,"completion_tokens":2,"total_tokens":6,"prompt_tokens_details":{"cached_tokens":3}}}"#;
        let u = usage_from_body(body).unwrap();
        assert_eq!(u.total_tokens, 6);
        assert_eq!(u.cache_read, 3);
    }

    #[test]
    fn provider_auth_modes_and_static_headers_match_go() {
        let mut p = prov("a", &["m"]);
        p.auth_mode = "api-key".into();
        p.api_keys = vec!["sk-lane".into()];
        p.user_agent = "lane/1".into();
        p.headers.insert("X-Lane".into(), "deepai".into());
        let r = router_with(vec![p.clone()]);

        let h = r.build_headers(&p, Some(&"sk-lane".to_string()), false);
        assert_eq!(h.get("api-key").unwrap(), "sk-lane");
        assert!(h.get(AUTHORIZATION).is_none());
        assert_eq!(h.get(http::header::USER_AGENT).unwrap(), "lane/1");
        assert_eq!(h.get("X-Lane").unwrap(), "deepai");

        p.auth_mode = "public".into();
        let h = r.build_headers(&p, None, false);
        assert_eq!(h.get(AUTHORIZATION).unwrap(), "Bearer public");

        p.auth_mode = "none".into();
        let h = r.build_headers(&p, Some(&"sk-lane".to_string()), false);
        assert!(h.get(AUTHORIZATION).is_none());
        assert!(h.get("api-key").is_none());
    }

    #[test]
    fn disabled_models_are_never_routed() {
        let mut p = prov("a", &["m"]);
        p.disabled_models = vec!["m".into()];
        let r = router_with(vec![p]);
        assert!(r.resolve("m").is_none());
    }

    #[test]
    fn reasoning_policy_is_a_floor_and_family_max_is_injected() {
        let body = Bytes::from_static(br#"{"model":"m","reasoning_effort":"low"}"#);
        let out = apply_reasoning_policy(&body, "high");
        let value: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(value["reasoning_effort"], "high");
        assert_eq!(value["reasoning"]["effort"], "high");
        assert_eq!(value["reasoning"]["budget_tokens"], 32768);

        let body = Bytes::from_static(br#"{"model":"m","reasoning_effort":"max"}"#);
        let out = apply_reasoning_policy(&body, "high");
        let value: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(value["reasoning_effort"], "max");

        let body = Bytes::from_static(br#"{"model":"muse-spark-1.3"}"#);
        let out = apply_reasoning_policy(&body, "max");
        let value: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(value["reasoning_effort"], "xhigh");

        let mut p = prov("a", &["m"]);
        p.model_reasoning.insert("m".into(), "max".into());
        assert_eq!(reasoning_effort_for(&p, "a/m", "m").as_deref(), Some("max"));
        assert_eq!(
            reasoning_effort_for(&p, "muse-spark-1.3", "muse-spark-1.3").as_deref(),
            Some("xhigh")
        );
    }

    #[test]
    fn sse_reassembly_keeps_text_reasoning_and_split_tool_args() {
        let raw = concat!(
            r#"data: {"id":"c1","created":1,"choices":[{"delta":{"reasoning_content":"why "}}]}"#,
            "\n\n",
            r#"data: {"choices":[{"delta":{"content":"ok"}}]}"#,
            "\n\n",
            r#"data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"ba","arguments":"{\"command\":\""}}]}}]}"#,
            "\n\n",
            r#"data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"sh","arguments":"echo hi\"}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":5,"completion_tokens":2}}"#,
            "\n\n",
            "data: [DONE]\n\n",
        );
        let out = sse_to_completion(raw.as_bytes(), "m");
        let value: serde_json::Value = serde_json::from_slice(&out).unwrap();
        let message = &value["choices"][0]["message"];
        assert_eq!(message["content"], "ok");
        assert_eq!(message["reasoning_content"], "why ");
        assert_eq!(message["tool_calls"][0]["id"], "call_1");
        assert_eq!(message["tool_calls"][0]["function"]["name"], "bash");
        assert_eq!(
            message["tool_calls"][0]["function"]["arguments"],
            r#"{"command":"echo hi"}"#
        );
        assert_eq!(value["choices"][0]["finish_reason"], "tool_calls");
        assert_eq!(value["usage"]["prompt_tokens"], 5);
    }
    #[tokio::test]
    async fn per_key_counters_record_the_key_that_was_used() {
        use std::sync::atomic::AtomicU64;

        let calls = Arc::new(AtomicU64::new(0));
        let seen = calls.clone();
        let app = axum::Router::new().route(
            "/v1/chat/completions",
            axum::routing::post(move || {
                let n = seen.fetch_add(1, Ordering::Relaxed);
                async move {
                    if n == 0 {
                        (
                            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                            "first key fails",
                        )
                    } else {
                        (axum::http::StatusCode::OK, "{}")
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let mut p = prov("a", &["m"]);
        p.base_url = format!("http://{addr}/v1");
        p.api_keys = vec!["sk-first".into(), "sk-second".into()];
        let r = router_with(vec![p]);
        let resp = r
            .call("rid", "m", Bytes::from_static(br#"{"model":"m"}"#), false)
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        server.abort();

        let snap = r.provider_snapshots().into_iter().next().unwrap();
        let first = snap
            .keys
            .iter()
            .find(|k| k.id == key_id("sk-first"))
            .unwrap();
        let second = snap
            .keys
            .iter()
            .find(|k| k.id == key_id("sk-second"))
            .unwrap();
        assert_eq!((first.requests, first.errors), (1, 1));
        assert_eq!((second.requests, second.errors), (1, 0));
        assert!(first.last_used_ms.unwrap() > 0);
        assert!(second.last_used_ms.unwrap() > 0);
    }
}
