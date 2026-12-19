//! Import a Go `ai-router` `config.yaml` into the Rust runtime config.
//!
//! The Rust gateway deliberately has a smaller runtime surface than the Go
//! daemon. This converter maps every field the runtime can honour and returns
//! an explicit warning for each mapped-away field instead of silently
//! pretending parity.

use rr_gateway::{Config, PriceConfig, ProviderConfig, VirtualKeyConfig};
use rr_store::config::{unknown_key_warnings, ArouterConfig, ProviderConf};

#[derive(Debug)]
pub struct Converted {
    pub config: Config,
    pub warnings: Vec<String>,
}

/// Load either the native Rust config or a Go `ai-router` YAML.
///
/// Native parsing is tried first. A Go config has `providers` as a mapping
/// (the native shape is a list), so a type mismatch falls back to the Go
/// schema; malformed native configs still surface their own error when the Go
/// schema cannot parse them either.
pub fn load(path: &std::path::Path) -> Result<Converted, String> {
    let unknowns = unknown_key_warnings(path);
    let mut converted = match Config::load(path) {
        Ok(config) => Converted {
            config,
            warnings: Vec::new(),
        },
        Err(native_err) => match ArouterConfig::load(path) {
            Ok(go) => convert(&go),
            Err(go_err) => {
                return Err(format!(
                    "config is neither native Rust nor Go ai-router:\n  native: {native_err}\n  go: {go_err}"
                ))
            }
        },
    };
    converted.warnings.extend(unknowns);
    Ok(converted)
}

fn is_placeholder_pool_token(token: &str) -> bool {
    let lower = token.trim().to_ascii_lowercase();
    lower.is_empty()
        || lower.contains("test-only")
        || lower.contains("placeholder")
        || lower.contains("changeme")
}

pub fn convert(go: &ArouterConfig) -> Converted {
    let mut warnings = Vec::new();
    let listen = format!("{}:{}", go.server.host, go.server.port);
    let mut providers = Vec::new();
    let mut prices = std::collections::HashMap::new();
    let mut pool_url = None;
    let mut pool_token = None;
    let mut pool_api = String::new();

    for (name, p) in &go.providers {
        providers.push(convert_provider(name, p, &mut warnings));
        if is_gate_mode(&p.transport.mode) {
            if pool_url.is_none() && !p.transport.api_url.trim().is_empty() {
                pool_url = Some(p.transport.api_url.clone());
            }
            // First non-empty token used to win, and the `opencode` stub
            // comes before `opencode-temp` in the YAML map, so the
            // placeholder token masked the real one on a direct start.
            // Prefer a real token over a placeholder.
            let token = p.transport.token.trim();
            if !token.is_empty()
                && (pool_token.is_none()
                    || pool_token
                        .as_deref()
                        .map(is_placeholder_pool_token)
                        .unwrap_or(false))
                && !is_placeholder_pool_token(token)
            {
                pool_token = Some(token.to_string());
            }
            if pool_api.is_empty() {
                pool_api = if p.transport.pool_api.trim().eq_ignore_ascii_case("v2") {
                    "v2".into()
                } else {
                    "v1".into()
                };
            }
        }
        if !p.disabled_keys.is_empty() {
            warnings.push(format!(
                "provider {name}: disabled_keys is not applied by the Rust runtime"
            ));
        }
        if p.cost_per_1m_in > 0.0 || p.cost_per_1m_out > 0.0 {
            prices.insert(
                name.clone(),
                PriceConfig {
                    cost_per_1m_in: p.cost_per_1m_in,
                    cost_per_1m_out: p.cost_per_1m_out,
                },
            );
        }
    }

    let virtual_keys = go
        .keys
        .iter()
        .filter(|k| !k.key.trim().is_empty())
        .map(|k| VirtualKeyConfig {
            name: if k.name.trim().is_empty() {
                "key".to_string()
            } else {
                k.name.clone()
            },
            secret: k.key.clone(),
            models: k.models.clone(),
            requests_per_day: (k.quota_reqs > 0).then_some(k.quota_reqs as u64),
            tokens_per_day: (k.quota_tokens > 0).then_some(k.quota_tokens as u64),
            max_concurrency: None,
            budget_cents: k.budget_usd.max(0),
        })
        .collect::<Vec<_>>();
    if !go.egress.base_url.trim().is_empty() || go.egress.enabled {
        warnings.push(
            "egress: global egress manager is not used; set per-provider transport.proxy_url/egress"
                .into(),
        );
    }
    if !go.hub.url.trim().is_empty() && go.hub.register {
        warnings.push("hub: module registration is not implemented".into());
    }

    let config = Config {
        listen: Some(listen),
        admin_token: (!go.admin_token.trim().is_empty()).then(|| go.admin_token.clone()),
        ui_token: None,
        api_keys: Vec::new(),
        virtual_keys,
        control: rr_gateway::ControlConfig {
            idempotency_ttl_seconds: if go.idempotency.enabled {
                go.idempotency.ttl_seconds as u64
            } else {
                0
            },
            ..Default::default()
        },
        providers,
        prices,
        mock: false,
        mock_listen: None,
        ui_listen: None,
        data_root: String::new(),
        ledger: String::new(),
        pool_url,
        pool_token,
        pool_api,
        pool_static: Vec::new(),
        routing: rr_gateway::RoutingConfig {
            strategy: go.routing.strategy.clone(),
            tiers: go.routing.tiers.clone(),
            default_tier: go.routing.default_tier.clone(),
            costs: rr_gateway::CostsConfig {
                enabled: go.routing.costs.enabled,
            },
        },
        telemetry: rr_gateway::TelemetryConfig {
            headers: go.telemetry.headers,
        },
        resilience: rr_gateway::ResilienceConfig {
            breaker: rr_gateway::router::BreakerPolicy {
                max_failures: go.resilience.breaker.max_failures,
                recovery_seconds: u64::from(go.resilience.breaker.recovery_seconds),
                half_open_successes: go.resilience.breaker.half_open_successes,
            },
            lockout: rr_gateway::router::LockoutPolicy {
                max_failures: go.resilience.lockout.max_failures,
                window_seconds: u64::from(go.resilience.lockout.window_seconds),
                lockout_seconds: u64::from(go.resilience.lockout.lockout_seconds),
                probe_interval_seconds: 5,
            },
        },
        ..Default::default()
    };
    Converted { config, warnings }
}

fn convert_provider(name: &str, p: &ProviderConf, warnings: &mut Vec<String>) -> ProviderConfig {
    let gate = is_gate_mode(&p.transport.mode);
    let transport = if gate { "gate" } else { "direct" };
    if !gate && !p.transport.mode.trim().is_empty() && p.transport.mode != "direct" {
        warnings.push(format!(
            "provider {name}: transport.mode={} is not supported; using direct HTTP",
            p.transport.mode
        ));
    }
    let proxy = if !p.egress.trim().is_empty() {
        Some(p.egress.clone())
    } else if !p.transport.proxy_url.trim().is_empty() {
        Some(p.transport.proxy_url.clone())
    } else {
        None
    };
    if gate && proxy.is_some() && !p.transport.api_url.trim().is_empty() {
        warnings.push(format!(
            "provider {name}: both a static proxy and a pool API are configured; the pool lease wins"
        ));
    }
    let mut models: Vec<String> = p
        .models
        .iter()
        .filter(|m| !p.disabled_models.iter().any(|d| d == *m))
        .cloned()
        .collect();
    if models.is_empty() && p.models.is_empty() {
        models.push("*".into());
    }
    let mut keys = decrypt_keys(name, &p.api_keys, warnings);
    // Go `keyfeed.Merge`: the feed's second column binds a key to its own
    // egress by SHA-256 hash, the same identity `key_proxies` uses.
    let mut key_proxies = p.key_proxies.clone();
    match load_keys_file(&p.keys_file) {
        Ok(extra) => {
            for (key, proxy) in extra {
                if let Some(proxy) = proxy {
                    if valid_key_proxy(&proxy) {
                        key_proxies
                            .insert(rr_control::hash_secret(&key).as_str().to_string(), proxy);
                    } else {
                        warnings.push(format!(
                            "provider {name}: keys_file proxy {proxy:?} is not an http(s)/socks5 URL; the key still loads without it"
                        ));
                    }
                }
                if !keys.contains(&key) {
                    keys.push(key);
                }
            }
        }
        Err(e) => warnings.push(format!(
            "provider {name}: keys_file {} not loaded: {e}",
            p.keys_file
        )),
    }
    ProviderConfig {
        name: name.to_string(),
        base_url: p.base_url.clone(),
        models,
        api_keys: keys,
        model_map: p.model_map.clone(),
        fallbacks: p.fallback.clone(),
        key_proxies,
        transport: transport.to_string(),
        proxy,
        auth_mode: p.auth_mode.clone(),
        headers: p.headers.clone(),
        user_agent: p.user_agent.clone(),
        disabled_models: p.disabled_models.clone(),
        model_reasoning: p.model_reasoning.clone(),
        responses_api: p.responses_api,
        responses_models: p.responses_models.clone(),
        timeout_s: p.timeout_s,
        tier: p.tier.clone(),
        weight: p.weight,
        cost_per_1m_in: p.cost_per_1m_in,
        cost_per_1m_out: p.cost_per_1m_out,
    }
}

/// Decrypt `enc:v1` values with the same scrypt/AES-GCM format as the Go
/// daemon. Plaintext passes through; a key that cannot be decrypted is
/// dropped with a warning rather than sent upstream as ciphertext.
fn decrypt_keys(name: &str, keys: &[String], warnings: &mut Vec<String>) -> Vec<String> {
    let mut out = Vec::new();
    for key in keys {
        match rr_store::decrypt_secret(key) {
            Ok(plain) => {
                if !plain.trim().is_empty() {
                    out.push(plain);
                }
            }
            Err(e) => warnings.push(format!("provider {name}: api key dropped: {e}")),
        }
    }
    out
}

/// Read the Go append-only key feed: one `key` or `key<TAB>proxy` per line.
fn load_keys_file(path: &str) -> Result<Vec<(String, Option<String>)>, String> {
    let path = path.trim();
    if path.is_empty() {
        return Ok(Vec::new());
    }
    let text = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (key, proxy) = match line.split_once('\t') {
            Some((key, proxy)) => {
                let proxy = proxy.trim();
                (key.trim(), (!proxy.is_empty()).then(|| proxy.to_string()))
            }
            None => (line, None),
        };
        if !key.is_empty() {
            out.push((key.to_string(), proxy));
        }
    }
    Ok(out)
}

/// Go `keyfeed.validProxy`: the feed only carries proxy URLs, never a bare
/// host, so a malformed second column cannot silently become a CONNECT target.
fn valid_key_proxy(proxy: &str) -> bool {
    ["http://", "https://", "socks5://", "socks5h://"]
        .iter()
        .any(|scheme| proxy.starts_with(scheme))
}

fn is_gate_mode(mode: &str) -> bool {
    matches!(
        mode.trim().to_ascii_lowercase().as_str(),
        "gate" | "pool" | "warp" | "iprotate" | "cli" | "self_rotating"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const GO_YAML: &str = r#"
server:
  host: 127.0.0.1
  port: 9001
admin_token: admin-secret
idempotency:
  enabled: true
  ttl_seconds: 30
provider_defaults:
  key_swap: round_robin
providers:
  opencode:
    type: openai-compatible
    base_url: https://opencode.ai/inference/v1
    api_keys: [public]
    models: [deepseek-v4.1-flash-free]
    disabled_models: [old-model]
    transport:
      mode: pool
      api_url: http://127.0.0.1:18787
      token: pool-token
      pool_api: v1
  plain:
    type: openai-compatible
    base_url: https://api.example/v1
    api_keys: [sk-test]
    models: [m1, m2]
    disabled_models: [m2]
    auth_mode: api-key
    user_agent: lane/1
    headers:
      X-Lane: deepai
    model_reasoning:
      m1: max
    cost_per_1m_in: 1.5
    cost_per_1m_out: 2.5
keys:
  - name: client-a
    key: sk-client-a
    quota_tokens: 1000
    quota_reqs: 10
    models: [m1]
    no_log: true
"#;

    #[test]
    fn keys_file_appends_plaintext_keys() {
        let dir = tempfile::tempdir().unwrap();
        let feed = dir.path().join("keys.txt");
        std::fs::write(&feed, "sk-one\nsk-two\thttp://127.0.0.1:1080\n# comment\n").unwrap();
        let yaml = format!(
            r#"
providers:
  lane:
    type: openai-compatible
    base_url: https://api.example/v1
    api_keys: [sk-base]
    models: [m1]
    keys_file: {}
"#,
            feed.display()
        );
        let go = ArouterConfig::from_yaml(&yaml).unwrap();
        let out = convert(&go);
        let lane = &out.config.providers[0];
        assert_eq!(lane.api_keys, vec!["sk-base", "sk-one", "sk-two"]);
        assert_eq!(
            lane.key_proxies
                .get(rr_control::hash_secret("sk-two").as_str())
                .map(String::as_str),
            Some("http://127.0.0.1:1080"),
            "the feed's proxy column binds the key by hash"
        );
    }

    #[test]
    fn placeholder_pool_token_does_not_mask_the_real_one() {
        let yaml = r#"
providers:
  opencode:
    type: openai-compatible
    base_url: https://opencode.ai
    api_keys: [public]
    models: [deepseek-v4.1-flash-free]
    transport:
      mode: gate
      api_url: http://127.0.0.1:18787
      token: test-only-warp-token
  opencode-temp:
    type: openai-compatible
    base_url: https://opencode.ai
    api_keys: [public]
    models: [deepseek-v4.1-flash-free]
    transport:
      mode: gate
      api_url: http://127.0.0.1:18787
      token: real-pool-token-0123456789
"#;
        let go = ArouterConfig::from_yaml(yaml).unwrap();
        let out = convert(&go);
        assert_eq!(
            out.config.pool_token.as_deref(),
            Some("real-pool-token-0123456789")
        );
    }

    #[test]
    fn converts_go_schema_to_runtime_fields() {
        let go = ArouterConfig::from_yaml(GO_YAML).unwrap();
        let out = convert(&go);
        assert_eq!(out.config.listen.as_deref(), Some("127.0.0.1:9001"));
        assert_eq!(out.config.admin_token.as_deref(), Some("admin-secret"));
        assert_eq!(
            out.config.pool_url.as_deref(),
            Some("http://127.0.0.1:18787")
        );
        assert_eq!(out.config.pool_token.as_deref(), Some("pool-token"));
        assert_eq!(out.config.control.idempotency_ttl_seconds, 30);
        assert_eq!(out.config.providers.len(), 2);
        let opencode = &out.config.providers[0];
        assert_eq!(opencode.transport, "gate");
        assert_eq!(
            opencode.models,
            vec!["deepseek-v4.1-flash-free".to_string()]
        );
        let plain = &out.config.providers[1];
        assert_eq!(plain.transport, "direct");
        assert_eq!(plain.models, vec!["m1".to_string()]);
        assert_eq!(plain.auth_mode, "api-key");
        assert_eq!(plain.user_agent, "lane/1");
        assert_eq!(
            plain.headers.get("X-Lane").map(String::as_str),
            Some("deepai")
        );
        assert_eq!(plain.disabled_models, vec!["m2".to_string()]);
        assert_eq!(
            plain.model_reasoning.get("m1").map(String::as_str),
            Some("max")
        );
        assert_eq!(out.config.virtual_keys.len(), 1);
        let key = &out.config.virtual_keys[0];
        assert_eq!(key.secret, "sk-client-a");
        assert_eq!(key.tokens_per_day, Some(1000));
        assert_eq!(key.requests_per_day, Some(10));
        let price = out.config.prices.get("plain").expect("price row");
        assert_eq!(price.cost_per_1m_in, 1.5);
        assert_eq!(price.cost_per_1m_out, 2.5);
        assert!(!out.warnings.iter().any(|w| w.contains("cost accounting")));
    }

    #[test]
    fn carries_model_map_provider_fallbacks_and_v2_pool() {
        let yaml = r#"
providers:
  opencode:
    type: openai-compatible
    base_url: https://opencode.ai/inference/v1
    api_keys: [public]
    models: [m]
    model_map:
      m: mb
    fallbacks: [backup]
    key_proxies:
      public: http://127.0.0.1:1
    transport:
      mode: pool
      api_url: http://127.0.0.1:18787
      pool_api: v2
  backup:
    type: openai-compatible
    base_url: https://api.example/v1
    api_keys: [sk-test]
    models: [mb]
"#;
        let go = ArouterConfig::from_yaml(yaml).unwrap();
        let out = convert(&go);
        assert_eq!(out.config.pool_api, "v2");
        let opencode = &out.config.providers[0];
        assert_eq!(opencode.model_map.get("m").map(String::as_str), Some("mb"));
        assert_eq!(opencode.fallbacks, vec!["backup".to_string()]);
        assert_eq!(
            opencode.key_proxies.get("public").map(String::as_str),
            Some("http://127.0.0.1:1")
        );
        assert!(!out.warnings.iter().any(|w| w.contains("model_map")));
        assert!(!out.warnings.iter().any(|w| w.contains("fallbacks")));
        assert!(!out.warnings.iter().any(|w| w.contains("v2 leases")));
    }

    #[test]
    fn maps_routing_responses_timeout_and_keeps_source_untouched() {
        let yaml = r#"
routing:
  strategy: weighted
  tiers: [subscription, api, cheap, free]
  default_tier: api
  costs:
    enabled: true
telemetry:
  headers: false
providers:
  native:
    type: openai-compatible
    base_url: https://api.example/v1
    api_keys: [sk-test]
    models: [resp-only]
    responses_api: true
    responses_models: [resp-only, other]
    timeout_s: 42
    tier: cheap
    weight: 3.5
    cost_per_1m_in: 0.25
    cost_per_1m_out: 1.25
"#;
        let go = ArouterConfig::from_yaml(yaml).unwrap();
        let out = convert(&go);
        assert_eq!(out.config.routing.strategy, "weighted");
        assert_eq!(out.config.routing.default_tier, "api");
        assert!(out.config.routing.costs.enabled);
        assert!(!out.config.telemetry.headers);
        let provider = &out.config.providers[0];
        assert!(provider.responses_api);
        assert_eq!(provider.responses_models, vec!["resp-only", "other"]);
        assert_eq!(provider.timeout_s, 42);
        assert_eq!(provider.tier, "cheap");
        assert_eq!(provider.weight, 3.5);
        assert_eq!(provider.cost_per_1m_in, 0.25);
        assert_eq!(provider.cost_per_1m_out, 1.25);
        assert!(!out
            .warnings
            .iter()
            .any(|w| w.contains("responses_api") || w.contains("routing.strategy")));
    }
}
