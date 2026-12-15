//! ai-router (`arouter`) `config.yaml` schema.
//!
//! Mirrors `D:/src/ai-router/internal/config/config.go`. Field names and
//! defaults are the YAML contract; `#[serde(default)]` on every structure
//! keeps a hand-edited partial file loadable exactly like Go's overlay onto
//! `Default()`.

use std::collections::BTreeMap;
use std::path::Path;

use indexmap::IndexMap;
use serde::{Deserialize, Deserializer, Serialize};

use super::{read_to_string, save_atomic, true_bool, ConfigError};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ArouterConfig {
    pub server: ServerConfig,
    pub admin_token: String,
    pub hub: HubConfig,
    pub providers: IndexMap<String, ProviderConf>,
    /// Declaration order extracted from the YAML mapping (Go keeps it for
    /// provider priority). Never serialized to disk.
    #[serde(skip)]
    pub providers_order: Vec<String>,
    pub keys: Vec<KeyConf>,
    pub resilience: ResilienceConfig,
    pub routing: RoutingConfig,
    pub encryption: EncryptionConfig,
    pub telemetry: TelemetryConfig,
    pub sanitize: SanitizeConfig,
    pub idempotency: IdempotencyConfig,
    pub egress: EgressConfig,
    /// Inherited provider defaults (key swap / error policy).
    pub provider_defaults: ProviderDefaults,
    pub modules: ModulesConfig,
    /// Register this binary in HKCU Run on Windows login.
    pub autostart: bool,
    /// Unknown top-level keys are preserved on round-trip and ignored by
    /// policy, matching `yaml.Unmarshal` into a struct.
    #[serde(flatten)]
    pub extra: BTreeMap<String, serde_yaml::Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
    pub log_level: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".into(),
            port: 9001,
            log_level: "info".into(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct HubConfig {
    pub url: String,
    pub module: String,
    pub token: String,
    pub addr: String,
    #[serde(default = "true_bool")]
    pub register: bool,
}

impl Default for HubConfig {
    fn default() -> Self {
        Self {
            url: "http://127.0.0.1:8700".into(),
            module: "ai-router".into(),
            token: String::new(),
            addr: "127.0.0.1:9002".into(),
            register: true,
        }
    }
}

/// Go writes `null` for an empty map (live config has `model_reasoning: null`);
/// `#[serde(default)]` alone rejects that with "invalid type: unit value".
fn null_map<'de, D>(deserializer: D) -> Result<BTreeMap<String, String>, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Option::<BTreeMap<String, String>>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ProviderConf {
    #[serde(rename = "type")]
    pub provider_type: String,
    pub base_url: String,
    pub api_keys: Vec<String>,
    /// bearer | none | public | api-key
    pub auth_mode: String,
    /// Static upstream headers (e.g. DeepAI Code lane).
    pub headers: BTreeMap<String, String>,
    pub user_agent: String,
    pub responses_api: bool,
    pub responses_models: Vec<String>,
    pub models: Vec<String>,
    pub disabled_models: Vec<String>,
    pub model_map: BTreeMap<String, String>,
    pub hidden_models: Vec<String>,
    /// auto | usd | tokens
    pub quota_mode: String,
    #[serde(rename = "fallbacks")]
    pub fallback: Vec<String>,
    /// Static proxy URL.
    pub egress: String,
    pub transport: TransportConf,
    pub request: RequestConf,
    pub timeout_s: u64,
    /// subscription | api | cheap | free
    pub tier: String,
    pub weight: f64,
    pub cost_per_1m_in: f64,
    pub cost_per_1m_out: f64,
    /// round_robin | random | least_used | best_latency
    pub key_swap: String,
    pub error_policy: BTreeMap<String, String>,
    pub disabled_keys: Vec<String>,
    pub key_proxies: BTreeMap<String, String>,
    pub keys_file: String,
    pub default_key: String,
    #[serde(default, deserialize_with = "null_map")]
    pub model_reasoning: BTreeMap<String, String>,
    pub canary: Option<CanaryConf>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TransportConf {
    /// direct | static_proxy | warp | hub | iprotate | pool
    pub mode: String,
    pub api_url: String,
    pub self_rotating: bool,
    pub cli_upstream: String,
    pub wide_state: String,
    pub wide_traces: String,
    /// "" or "v1" or "v2"
    pub pool_api: String,
    pub proxy_url: String,
    pub token: String,
    pub per_request: bool,
    pub rotate_after: u32,
    pub direct_fallback: bool,
    pub allow_home_ip_direct: bool,
    pub jitter_tail: bool,
    pub max_egress_inflight: u32,
    pub wait_for_lease_s: u32,
    pub fanout: u32,
    pub rounds: u32,
    pub cooldown_s: u32,
    pub storm_collapse: Option<bool>,
    pub resolve_ttl_s: u32,
    pub seed_ips: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RequestConf {
    /// openai-chat
    pub protocol: String,
    /// passthrough
    pub stream: String,
    /// passthrough
    pub tools: String,
    /// passthrough
    pub usage: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CanaryConf {
    pub base_url: String,
    pub api_key: String,
    pub max_requests: i32,
    pub max_failures: i32,
    pub window: i32,
    pub cooldown_s: i32,
    pub timeout_s: i32,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct KeyConf {
    pub name: String,
    pub key: String,
    pub quota_tokens: i64,
    pub quota_reqs: i64,
    pub models: Vec<String>,
    /// Monthly spend cap, USD cents.
    pub budget_usd: i64,
    pub no_log: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ResilienceConfig {
    pub breaker: BreakerConfig,
    pub cooldown: CooldownConfig,
    pub lockout: LockoutConfig,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct BreakerConfig {
    /// -1 disables the breaker (Go sentinel, live config uses it).
    pub max_failures: i32,
    pub recovery_seconds: u32,
    pub half_open_successes: u32,
}

impl Default for BreakerConfig {
    fn default() -> Self {
        Self {
            max_failures: -1,
            recovery_seconds: 30,
            half_open_successes: 2,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct CooldownConfig {
    pub base_seconds: u32,
    pub max_seconds: u32,
    pub factor: f64,
    #[serde(default = "true_bool")]
    pub respect_retry_after: bool,
}

impl Default for CooldownConfig {
    fn default() -> Self {
        Self {
            base_seconds: 60,
            max_seconds: 3600,
            factor: 2.0,
            respect_retry_after: true,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct LockoutConfig {
    pub max_failures: i32,
    pub window_seconds: u32,
    pub lockout_seconds: u32,
}

impl Default for LockoutConfig {
    fn default() -> Self {
        Self {
            max_failures: -1,
            window_seconds: 300,
            lockout_seconds: 900,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct RoutingConfig {
    /// priority | weighted | round-robin | p2c | cost | lkgp
    pub strategy: String,
    pub tiers: Vec<String>,
    pub default_tier: String,
    pub costs: CostsConfig,
}

impl Default for RoutingConfig {
    fn default() -> Self {
        Self {
            strategy: "priority".into(),
            tiers: vec![
                "subscription".into(),
                "api".into(),
                "cheap".into(),
                "free".into(),
            ],
            default_tier: "free".into(),
            costs: CostsConfig::default(),
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CostsConfig {
    pub enabled: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct EncryptionConfig {
    pub key_env: String,
}

impl Default for EncryptionConfig {
    fn default() -> Self {
        Self {
            key_env: "STORAGE_ENCRYPTION_KEY".into(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct TelemetryConfig {
    #[serde(default = "true_bool")]
    pub headers: bool,
    #[serde(default = "true_bool")]
    pub metrics: bool,
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            headers: true,
            metrics: true,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct SanitizeConfig {
    pub strip_headers: Vec<String>,
    #[serde(default = "true_bool")]
    pub errors: bool,
}

impl Default for SanitizeConfig {
    fn default() -> Self {
        Self {
            strip_headers: Vec::new(),
            errors: true,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct IdempotencyConfig {
    pub enabled: bool,
    pub ttl_seconds: u32,
}

impl Default for IdempotencyConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            ttl_seconds: 5,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct EgressConfig {
    pub enabled: bool,
    pub base_url: String,
    pub token: String,
    /// round_robin | best_latency | sticky
    pub strategy: String,
    pub rotation: EgressRotation,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct EgressRotation {
    pub per_request: bool,
    pub rotate_after: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ProviderDefaults {
    pub key_swap: String,
    pub error_policy: BTreeMap<String, String>,
}

impl Default for ProviderDefaults {
    fn default() -> Self {
        let mut error_policy = BTreeMap::new();
        for (k, v) in [
            ("401", "retry_token"),
            ("403", "none"),
            ("408", "retry_proxy"),
            ("429", "retry"),
            ("524", "retry_proxy"),
            ("5xx", "retry"),
            ("timeout", "retry_proxy"),
            ("network", "retry_proxy"),
            ("rate_limit", "retry"),
        ] {
            error_policy.insert(k.to_string(), v.to_string());
        }
        Self {
            key_swap: "round_robin".into(),
            error_policy,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ModulesConfig {
    pub egress: ModuleConf,
    pub warp: ModuleConf,
    pub hub: ModuleConf,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ModuleConf {
    pub bin: String,
    pub args: Vec<String>,
    pub health: String,
    #[serde(default = "true_bool")]
    pub auto: bool,
}

impl Default for ModuleConf {
    fn default() -> Self {
        Self {
            bin: String::new(),
            args: Vec::new(),
            health: String::new(),
            auto: true,
        }
    }
}

impl Default for ArouterConfig {
    fn default() -> Self {
        Self {
            server: ServerConfig::default(),
            admin_token: String::new(),
            hub: HubConfig::default(),
            providers: IndexMap::new(),
            providers_order: Vec::new(),
            keys: Vec::new(),
            resilience: ResilienceConfig::default(),
            routing: RoutingConfig::default(),
            encryption: EncryptionConfig::default(),
            telemetry: TelemetryConfig::default(),
            sanitize: SanitizeConfig::default(),
            idempotency: IdempotencyConfig::default(),
            egress: EgressConfig::default(),
            provider_defaults: ProviderDefaults::default(),
            modules: ModulesConfig::default(),
            autostart: false,
            extra: BTreeMap::new(),
        }
    }
}

impl ArouterConfig {
    /// Read `config.yaml`; a partial file is completed from `Default()`.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let data = read_to_string(path.as_ref())?;
        let mut cfg: Self = serde_yaml::from_str(&data)?;
        cfg.after_load();
        Ok(cfg)
    }

    /// Parse without touching the filesystem.
    pub fn from_yaml(data: &str) -> Result<Self, ConfigError> {
        let mut cfg: Self = serde_yaml::from_str(data)?;
        cfg.after_load();
        Ok(cfg)
    }

    pub fn to_yaml(&self) -> Result<String, ConfigError> {
        Ok(serde_yaml::to_string(self)?)
    }

    pub fn save(&self, path: impl AsRef<Path>) -> Result<(), ConfigError> {
        save_atomic(path.as_ref(), self.to_yaml()?.as_bytes())
    }

    fn after_load(&mut self) {
        self.providers_order = self.providers.keys().cloned().collect();
        self.apply_defaults();
    }

    /// Go `applyDefaults`: fill sentinel zeros that a hand-edited file left.
    /// Explicit false booleans stay false (they are meaningful switches).
    pub fn apply_defaults(&mut self) {
        let d = Self::default();
        if self.server.host.is_empty() {
            self.server.host = d.server.host;
        }
        if self.server.port == 0 {
            self.server.port = d.server.port;
        }
        if self.server.log_level.is_empty() {
            self.server.log_level = d.server.log_level;
        }
        if self.hub.url.is_empty() {
            self.hub.url = d.hub.url;
        }
        if self.hub.module.is_empty() {
            self.hub.module = d.hub.module;
        }
        if self.hub.addr.is_empty() {
            self.hub.addr = d.hub.addr;
        }
        if self.provider_defaults.key_swap.is_empty() {
            self.provider_defaults.key_swap = d.provider_defaults.key_swap;
        }
        if self.provider_defaults.error_policy.is_empty() {
            self.provider_defaults.error_policy = d.provider_defaults.error_policy;
        }
        if self.resilience.breaker.max_failures == 0 {
            self.resilience.breaker.max_failures = d.resilience.breaker.max_failures;
        }
        if self.resilience.breaker.recovery_seconds == 0 {
            self.resilience.breaker.recovery_seconds = d.resilience.breaker.recovery_seconds;
        }
        if self.resilience.breaker.half_open_successes == 0 {
            self.resilience.breaker.half_open_successes = d.resilience.breaker.half_open_successes;
        }
        if self.resilience.cooldown.base_seconds == 0 {
            self.resilience.cooldown.base_seconds = d.resilience.cooldown.base_seconds;
        }
        if self.resilience.cooldown.max_seconds == 0 {
            self.resilience.cooldown.max_seconds = d.resilience.cooldown.max_seconds;
        }
        if self.resilience.cooldown.factor == 0.0 {
            self.resilience.cooldown.factor = d.resilience.cooldown.factor;
        }
        if self.resilience.lockout.max_failures == 0 {
            self.resilience.lockout.max_failures = d.resilience.lockout.max_failures;
        }
        if self.resilience.lockout.window_seconds == 0 {
            self.resilience.lockout.window_seconds = d.resilience.lockout.window_seconds;
        }
        if self.resilience.lockout.lockout_seconds == 0 {
            self.resilience.lockout.lockout_seconds = d.resilience.lockout.lockout_seconds;
        }
        if self.routing.strategy.is_empty() {
            self.routing.strategy = d.routing.strategy;
        }
        if self.routing.tiers.is_empty() {
            self.routing.tiers = d.routing.tiers;
        }
        if self.routing.default_tier.is_empty() {
            self.routing.default_tier = d.routing.default_tier;
        }
        if self.encryption.key_env.is_empty() {
            self.encryption.key_env = d.encryption.key_env;
        }
        if self.idempotency.ttl_seconds == 0 {
            self.idempotency.ttl_seconds = d.idempotency.ttl_seconds;
        }
    }

    /// Secret-free JSON view for the UI API. Removes `admin_token`,
    /// `hub.token`, `egress.token`, provider `api_keys`/`transport.token`,
    /// and virtual-key `key`; blank values in a subsequent save mean
    /// "unchanged" and must be restored from disk by the handler.
    pub fn redacted(&self) -> serde_json::Value {
        let mut v = serde_json::to_value(self).unwrap_or(serde_json::Value::Null);
        let Some(obj) = v.as_object_mut() else {
            return v;
        };
        obj.remove("admin_token");
        if let Some(hub) = obj.get_mut("hub").and_then(|v| v.as_object_mut()) {
            hub.remove("token");
        }
        if let Some(egress) = obj.get_mut("egress").and_then(|v| v.as_object_mut()) {
            egress.remove("token");
        }
        if let Some(providers) = obj.get_mut("providers").and_then(|v| v.as_object_mut()) {
            for p in providers.values_mut().filter_map(|v| v.as_object_mut()) {
                p.remove("api_keys");
                if let Some(tr) = p.get_mut("transport").and_then(|v| v.as_object_mut()) {
                    tr.remove("token");
                }
            }
        }
        if let Some(keys) = obj.get_mut("keys").and_then(|v| v.as_array_mut()) {
            for k in keys.iter_mut().filter_map(|v| v.as_object_mut()) {
                k.remove("key");
            }
        }
        v
    }

    /// Convert a redacted UI JSON value back into a config, treating absent
    /// or blank secrets as "keep the value currently on disk".
    pub fn merge_redacted(&self, value: serde_json::Value) -> Result<Self, ConfigError> {
        let mut next: Self = serde_json::from_value(value)
            .map_err(|e| ConfigError::Invalid(format!("config json: {e}")))?;
        if next.admin_token.is_empty() {
            next.admin_token = self.admin_token.clone();
        }
        if next.hub.token.is_empty() {
            next.hub.token = self.hub.token.clone();
        }
        if next.egress.token.is_empty() {
            next.egress.token = self.egress.token.clone();
        }
        for (name, old) in &self.providers {
            if let Some(p) = next.providers.get_mut(name) {
                if p.api_keys.is_empty() {
                    p.api_keys = old.api_keys.clone();
                }
                if p.transport.token.is_empty() {
                    p.transport.token = old.transport.token.clone();
                }
            }
        }
        for k in &mut next.keys {
            if k.key.is_empty() {
                if let Some(old) = self.keys.iter().find(|old| old.name == k.name) {
                    k.key = old.key.clone();
                }
            }
        }
        next.after_load();
        Ok(next)
    }
}

/// Names of YAML keys the Go schema does not define (including nested ones).
///
/// `serde` ignores unknown fields by default, exactly like Go's yaml.v3, so a
/// typo silently changes behaviour unless it is reported. The templates come
/// from the Rust defaults: every key they contain is known; a mapping absent
/// from the template is either a free-form map (headers, model_map) or an
/// unknown key. `providers` and `keys` are dynamic collections and get their
/// element templates explicitly.
pub fn unknown_key_warnings(path: &Path) -> Vec<String> {
    let Ok(text) = read_to_string(path) else {
        return Vec::new();
    };
    let Ok(value) = serde_yaml::from_str::<serde_yaml::Value>(&text) else {
        return Vec::new();
    };
    let Ok(top) = serde_yaml::to_value(ArouterConfig::default()) else {
        return Vec::new();
    };
    let Ok(mut provider_tpl) = serde_yaml::to_value(ProviderConf::default()) else {
        return Vec::new();
    };
    if let (serde_yaml::Value::Mapping(map), Ok(canary)) = (
        &mut provider_tpl,
        serde_yaml::to_value(CanaryConf::default()),
    ) {
        map.insert(serde_yaml::Value::String("canary".into()), canary);
    }
    let key_tpl = serde_yaml::to_value(KeyConf::default()).unwrap_or(serde_yaml::Value::Null);
    let serde_yaml::Value::Mapping(input) = value else {
        return Vec::new();
    };
    let serde_yaml::Value::Mapping(known) = top else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (key, value) in &input {
        let Some(name) = key.as_str() else { continue };
        match name {
            "providers" => {
                if let serde_yaml::Value::Mapping(providers) = value {
                    for (provider, body) in providers {
                        if let Some(provider) = provider.as_str() {
                            collect_unknown(
                                body,
                                &provider_tpl,
                                &format!("providers.{provider}"),
                                &mut out,
                            );
                        }
                    }
                }
            }
            "keys" => {
                if let serde_yaml::Value::Sequence(keys) = value {
                    for (index, body) in keys.iter().enumerate() {
                        collect_unknown(body, &key_tpl, &format!("keys[{index}]"), &mut out);
                    }
                }
            }
            _ => match known.get(key) {
                Some(template) => collect_unknown(value, template, name, &mut out),
                None => out.push(name.to_string()),
            },
        }
    }
    out
}

fn collect_unknown(
    input: &serde_yaml::Value,
    template: &serde_yaml::Value,
    path: &str,
    out: &mut Vec<String>,
) {
    // Empty mappings are free-form maps (`headers`, `model_map`, `key_proxies`):
    // their keys are data, not schema fields.
    if matches!(template, serde_yaml::Value::Mapping(template) if template.is_empty()) {
        return;
    }
    match (input, template) {
        (serde_yaml::Value::Mapping(input), serde_yaml::Value::Mapping(template)) => {
            for (key, value) in input {
                let Some(name) = key.as_str() else { continue };
                let child = format!("{path}.{name}");
                match template.get(key) {
                    Some(template) => collect_unknown(value, template, &child, out),
                    None => out.push(child),
                }
            }
        }
        (serde_yaml::Value::Sequence(input), serde_yaml::Value::Sequence(template)) => {
            if let Some(template) = template.first() {
                for (index, value) in input.iter().enumerate() {
                    collect_unknown(value, template, &format!("{path}[{index}]"), out);
                }
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod unknown_key_tests {
    use super::*;

    fn warnings_for(yaml: &str) -> Vec<String> {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.yaml");
        std::fs::write(&path, yaml).expect("write config");
        unknown_key_warnings(&path)
    }

    #[test]
    fn names_top_level_and_nested_unknown_keys() {
        let warnings = warnings_for(
            r#"
server: {host: 127.0.0.1, port: 19031}
providers:
  mock:
    type: openai
    base_url: http://127.0.0.1:19100/v1
    models: [mock-model]
    mystery_key: 1
    headers: {X-Foo: bar}
unknown_top: 1
"#,
        );
        assert!(
            warnings.iter().any(|w| w == "unknown_top"),
            "top-level key must be named: {warnings:?}"
        );
        assert!(
            warnings.iter().any(|w| w == "providers.mock.mystery_key"),
            "nested provider key must be named: {warnings:?}"
        );
        assert!(
            !warnings.iter().any(|w| w.contains("headers")),
            "free-form maps must not be reported: {warnings:?}"
        );
        assert!(
            !warnings
                .iter()
                .any(|w| w.contains("base_url") || w.contains("models")),
            "known keys must not be reported: {warnings:?}"
        );
    }

    #[test]
    fn malformed_yaml_yields_no_warning_list() {
        let warnings = warnings_for("server: [\n");
        assert!(warnings.is_empty(), "{warnings:?}");
    }
}
