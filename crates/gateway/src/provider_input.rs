//! Partial provider edits from the panel.
//!
//! The form is additive: a missing or empty optional field means "keep the
//! current value", except the fields where an explicit empty list has a
//! meaning (`models: []` = wildcard, `disabled_models: []` = clear). API keys
//! are write-only: the panel never sees them, so an empty list keeps the
//! stored keys exactly like the Go GUI.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::config_edit::ProviderYamlUpdate;
use crate::router::ProviderConfig;

/// One provider edit as sent by the panel. Every field except the name and
/// (for a new provider) `base_url` may be omitted.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ProviderInput {
    pub name: String,
    pub base_url: Option<String>,
    /// Go `type` (persisted only; the Rust runtime is OpenAI-compatible).
    pub provider_type: Option<String>,
    /// `Some([])` is an explicit wildcard; `None` keeps the current list.
    pub models: Option<Vec<String>>,
    /// `Some([])` keeps the stored secrets (write-only field).
    pub api_keys: Option<Vec<String>>,
    /// `direct` or a Go gate mode (`pool|cli|ss|socks5|...`).
    pub transport: Option<String>,
    /// Gate proxy / pool lane HTTP front. Empty string clears it.
    pub proxy: Option<String>,
    /// Static egress proxy (Go `egress`); aliases `proxy` when the latter is
    /// absent and implies gate transport.
    pub egress: Option<String>,
    pub auth_mode: Option<String>,
    pub user_agent: Option<String>,
    pub headers: Option<BTreeMap<String, String>>,
    pub timeout_s: Option<u64>,
    pub responses_api: Option<bool>,
    pub responses_models: Option<Vec<String>>,
    pub disabled_models: Option<Vec<String>>,
    pub model_reasoning: Option<BTreeMap<String, String>>,
    pub key_swap: Option<String>,
    /// Go `error_policy` map. The panel sends one policy name as a string;
    /// `{"*": name}` keeps it addressable without inventing status classes.
    #[serde(default, deserialize_with = "deserialize_error_policy")]
    pub error_policy: Option<BTreeMap<String, String>>,
}

fn deserialize_error_policy<'de, D>(
    deserializer: D,
) -> Result<Option<BTreeMap<String, String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw = serde_json::Value::deserialize(deserializer)?;
    match raw {
        serde_json::Value::Null => Ok(None),
        serde_json::Value::Object(map) => Ok(Some(
            map.into_iter()
                .filter_map(|(key, value)| value.as_str().map(|value| (key, value.to_string())))
                .collect(),
        )),
        serde_json::Value::String(value) => Ok(Some(parse_error_policy(&value))),
        other => Err(serde::de::Error::custom(format!(
            "error_policy must be a string or a map, got {other}"
        ))),
    }
}

fn parse_error_policy(raw: &str) -> BTreeMap<String, String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return BTreeMap::new();
    }
    if raw.starts_with('{') {
        if let Ok(serde_json::Value::Object(map)) = serde_json::from_str::<serde_json::Value>(raw) {
            return map
                .into_iter()
                .filter_map(|(key, value)| value.as_str().map(|value| (key, value.to_string())))
                .collect();
        }
    }
    let mut out = BTreeMap::new();
    for part in raw.split([',', ';', '\n']) {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        if let Some((key, value)) = part.split_once('=').or_else(|| part.split_once(':')) {
            let key = key.trim();
            let value = value.trim();
            if !key.is_empty() && !value.is_empty() {
                out.insert(key.to_string(), value.to_string());
            }
        } else if out.is_empty() {
            out.insert("*".into(), part.to_string());
        }
    }
    out
}

impl ProviderInput {
    /// Provider names accepted by the live router. Kept here so the panel gets
    /// the error before the overlay writer is touched.
    pub fn validate_name(name: &str) -> Result<&str, String> {
        let name = name.trim();
        if name.is_empty() {
            return Err("provider name is required".into());
        }
        if !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        {
            return Err("provider name may contain only letters, digits, - _ and .".into());
        }
        Ok(name)
    }

    /// Map the panel/Go transport spelling onto the two Rust transports.
    /// Empty input returns `None` so the caller can keep the current value.
    pub fn normalize_transport(raw: &str) -> Result<Option<&'static str>, String> {
        let mode = raw.trim().to_ascii_lowercase();
        match mode.as_str() {
            "" => Ok(None),
            "direct" => Ok(Some("direct")),
            // Go gate-backed modes. `gate` is the Rust/overlay spelling;
            // pool/cli/ss/socks5 keep their Go meaning of "through a gate".
            "gate" | "pool" | "cli" | "ss" | "socks5" | "static_proxy" | "warp" | "iprotate"
            | "self_rotating" => Ok(Some("gate")),
            other => Err(format!(
                "transport {other:?} is not supported; want direct|gate|pool|cli|ss|socks5"
            )),
        }
    }

    fn non_empty(value: &Option<String>) -> Option<&str> {
        value
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
    }

    /// Merge this edit over the current provider (`None` for a new one).
    pub fn merge(&self, existing: Option<&ProviderConfig>) -> Result<ProviderConfig, String> {
        let name = Self::validate_name(&self.name)?;
        let base_url = Self::non_empty(&self.base_url)
            .map(|url| url.trim_end_matches('/').to_string())
            .or_else(|| existing.map(|p| p.base_url.clone()))
            .ok_or_else(|| "base_url is required for a new provider".to_string())?;
        if !(base_url.starts_with("http://") || base_url.starts_with("https://")) {
            return Err("base_url must be http:// or https://".into());
        }

        let egress = Self::non_empty(&self.egress);
        let explicit_proxy = match self.proxy.as_deref() {
            Some(raw) if raw.trim().is_empty() => Some(None),
            Some(raw) => Some(Some(raw.trim().to_string())),
            None => None,
        };
        let transport = match Self::normalize_transport(self.transport.as_deref().unwrap_or(""))? {
            Some(mode)
                if mode == "direct"
                    && (egress.is_some()
                        || explicit_proxy.as_ref().is_some_and(|v| v.is_some())) =>
            {
                "gate".to_string()
            }
            Some(mode) => mode.to_string(),
            None => {
                let implied_gate =
                    egress.is_some() || explicit_proxy.as_ref().is_some_and(|v| v.is_some());
                if implied_gate {
                    "gate".into()
                } else {
                    existing
                        .map(|p| p.transport.clone())
                        .filter(|mode| !mode.trim().is_empty())
                        .unwrap_or_else(|| "direct".into())
                }
            }
        };
        let proxy = if transport == "gate" {
            match explicit_proxy {
                Some(value) => value,
                None => egress
                    .map(str::to_string)
                    .or_else(|| existing.and_then(|p| p.proxy.clone())),
            }
        } else {
            if explicit_proxy.flatten().is_some() {
                return Err("proxy is only applied by gate transport".into());
            }
            None
        };

        let models = self
            .models
            .as_ref()
            .map(|models| dedup(models))
            .or_else(|| existing.map(|p| p.models.clone()))
            .unwrap_or_default();
        let api_keys = match self.api_keys.as_ref() {
            Some(keys) if !keys.is_empty() => dedup(keys),
            _ => existing.map(|p| p.api_keys.clone()).unwrap_or_default(),
        };

        let mut provider = ProviderConfig {
            name: name.to_string(),
            base_url,
            models,
            api_keys,
            transport,
            proxy,
            auth_mode: existing.map(|p| p.auth_mode.clone()).unwrap_or_default(),
            headers: existing.map(|p| p.headers.clone()).unwrap_or_default(),
            user_agent: existing.map(|p| p.user_agent.clone()).unwrap_or_default(),
            disabled_models: existing
                .map(|p| p.disabled_models.clone())
                .unwrap_or_default(),
            model_map: existing.map(|p| p.model_map.clone()).unwrap_or_default(),
            fallbacks: existing.map(|p| p.fallbacks.clone()).unwrap_or_default(),
            key_proxies: existing.map(|p| p.key_proxies.clone()).unwrap_or_default(),
            model_reasoning: existing
                .map(|p| p.model_reasoning.clone())
                .unwrap_or_default(),
            responses_api: existing.map(|p| p.responses_api).unwrap_or(false),
            responses_models: existing
                .map(|p| p.responses_models.clone())
                .unwrap_or_default(),
            timeout_s: existing.map(|p| p.timeout_s).unwrap_or(0),
            tier: existing.map(|p| p.tier.clone()).unwrap_or_default(),
            weight: existing.map(|p| p.weight).unwrap_or(0.0),
            cost_per_1m_in: existing.map(|p| p.cost_per_1m_in).unwrap_or(0.0),
            cost_per_1m_out: existing.map(|p| p.cost_per_1m_out).unwrap_or(0.0),
        };

        if let Some(value) = Self::non_empty(&self.auth_mode) {
            provider.auth_mode = value.to_string();
        }
        if let Some(value) = Self::non_empty(&self.user_agent) {
            provider.user_agent = value.to_string();
        }
        if let Some(headers) = &self.headers {
            provider.headers = headers
                .iter()
                .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
                .filter(|(k, _)| !k.is_empty())
                .collect();
        }
        if let Some(timeout) = self.timeout_s.filter(|value| *value > 0) {
            provider.timeout_s = timeout;
        }
        if let Some(value) = self.responses_api {
            provider.responses_api = value;
        }
        if let Some(models) = &self.responses_models {
            provider.responses_models = dedup(models);
        }
        if let Some(models) = &self.disabled_models {
            provider.disabled_models = dedup(models);
        }
        if let Some(reasoning) = &self.model_reasoning {
            provider.model_reasoning = reasoning
                .iter()
                .map(|(model, effort)| (model.trim().to_string(), effort.trim().to_string()))
                .filter(|(model, _)| !model.is_empty())
                .collect();
        }
        Ok(provider)
    }

    /// YAML delta for the config file. Only fields this edit actually carried
    /// are written, so a partial live update never rewrites unrelated YAML.
    pub fn yaml_update(&self, merged: &ProviderConfig, is_new: bool) -> ProviderYamlUpdate {
        let mut update = ProviderYamlUpdate {
            name: merged.name.clone(),
            base_url: Some(merged.base_url.clone()),
            ..ProviderYamlUpdate::default()
        };
        if let Some(kind) = Self::non_empty(&self.provider_type) {
            update.provider_type = Some(kind.to_string());
        } else if is_new {
            update.provider_type = Some("openai-compatible".into());
        }
        if self.models.is_some() || is_new {
            update.models = Some(merged.models.clone());
        }
        if self.api_keys.as_ref().is_some_and(|keys| !keys.is_empty()) || is_new {
            update.api_keys = Some(merged.api_keys.clone());
        }
        if is_new || self.transport.is_some() {
            let mode = Self::non_empty(&self.transport)
                .map(|mode| mode.to_ascii_lowercase())
                .unwrap_or_else(|| provider_transport_for_yaml(merged));
            update.transport_mode = Some(mode);
        }
        if let Some(proxy) = self.proxy.as_deref() {
            update.proxy_url = Some(proxy.trim().to_string());
        }
        if let Some(egress) = Self::non_empty(&self.egress) {
            update.egress = Some(egress.to_string());
        }
        if let Some(value) = Self::non_empty(&self.auth_mode) {
            update.auth_mode = Some(value.to_string());
        }
        if let Some(value) = Self::non_empty(&self.user_agent) {
            update.user_agent = Some(value.to_string());
        }
        if let Some(headers) = &self.headers {
            update.headers = Some(headers.clone());
        }
        if let Some(timeout) = self.timeout_s.filter(|value| *value > 0) {
            update.timeout_s = Some(timeout);
        }
        if let Some(value) = self.responses_api {
            update.responses_api = Some(value);
        }
        if let Some(models) = &self.responses_models {
            update.responses_models = Some(dedup(models));
        }
        if let Some(models) = &self.disabled_models {
            update.disabled_models = Some(dedup(models));
        }
        if let Some(reasoning) = &self.model_reasoning {
            update.model_reasoning = Some(reasoning.clone());
        }
        if let Some(value) = Self::non_empty(&self.key_swap) {
            update.key_swap = Some(value.to_string());
        }
        if let Some(policy) = &self.error_policy {
            update.error_policy = Some(policy.clone());
        }
        update
    }
}

/// The YAML stays Go-shaped where it matters: a gate provider is written as
/// `gate`, which the Rust importer recognizes as a gate mode and the Go
/// gateway treats as its default transport.
pub(crate) fn provider_transport_for_yaml(provider: &ProviderConfig) -> String {
    if provider.uses_gate() {
        "gate".into()
    } else {
        "direct".into()
    }
}

fn dedup(values: &[String]) -> Vec<String> {
    let mut out = Vec::with_capacity(values.len());
    for value in values {
        let value = value.trim();
        if value.is_empty() || out.iter().any(|seen: &String| seen == value) {
            continue;
        }
        out.push(value.to_string());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn existing() -> ProviderConfig {
        ProviderConfig {
            name: "p".into(),
            base_url: "https://old/v1".into(),
            models: vec!["m1".into()],
            api_keys: vec!["sk-a".into(), "sk-b".into()],
            transport: "gate".into(),
            proxy: Some("http://lane:8118".into()),
            auth_mode: "public".into(),
            user_agent: "agent/1".into(),
            headers: [("x-api-key".to_string(), "v".to_string())]
                .into_iter()
                .collect(),
            timeout_s: 120,
            responses_api: true,
            responses_models: vec!["m2".into()],
            disabled_models: vec!["off".into()],
            model_reasoning: [("m1".to_string(), "max".to_string())]
                .into_iter()
                .collect(),
            ..ProviderConfig::default()
        }
    }

    #[test]
    fn partial_update_keeps_unmentioned_fields_and_keys() {
        let input = ProviderInput {
            name: "p".into(),
            models: Some(vec!["m3".into(), "m3".into()]),
            ..ProviderInput::default()
        };
        let merged = input.merge(Some(&existing())).unwrap();
        assert_eq!(merged.models, vec!["m3".to_string()]);
        assert_eq!(merged.base_url, "https://old/v1");
        assert_eq!(merged.transport, "gate");
        assert_eq!(merged.proxy.as_deref(), Some("http://lane:8118"));
        assert_eq!(merged.auth_mode, "public");
        assert_eq!(merged.user_agent, "agent/1");
        assert_eq!(merged.timeout_s, 120);
        assert!(merged.responses_api);
        assert_eq!(merged.responses_models, vec!["m2".to_string()]);
        assert_eq!(merged.disabled_models, vec!["off".to_string()]);
        assert_eq!(merged.model_reasoning["m1"], "max");
        assert_eq!(
            merged.api_keys,
            vec!["sk-a".to_string(), "sk-b".to_string()]
        );
    }

    #[test]
    fn empty_api_keys_keep_existing_and_explicit_empty_lists_clear() {
        let input = ProviderInput {
            name: "p".into(),
            api_keys: Some(Vec::new()),
            disabled_models: Some(Vec::new()),
            model_reasoning: Some(BTreeMap::new()),
            ..ProviderInput::default()
        };
        let merged = input.merge(Some(&existing())).unwrap();
        assert_eq!(merged.api_keys.len(), 2);
        assert!(merged.disabled_models.is_empty());
        assert!(merged.model_reasoning.is_empty());
    }

    #[test]
    fn gate_modes_map_to_gate_and_invalid_modes_are_rejected() {
        for mode in ["pool", "cli", "ss", "socks5", "static_proxy", "warp"] {
            assert_eq!(
                ProviderInput::normalize_transport(mode).unwrap(),
                Some("gate"),
                "{mode}"
            );
        }
        assert_eq!(
            ProviderInput::normalize_transport("direct").unwrap(),
            Some("direct")
        );
        assert!(ProviderInput::normalize_transport("carrier-pigeon").is_err());
        let input = ProviderInput {
            name: "p".into(),
            transport: Some("carrier-pigeon".into()),
            ..ProviderInput::default()
        };
        assert!(input.merge(Some(&existing())).is_err());
    }

    #[test]
    fn egress_implies_gate_and_fills_proxy() {
        let input = ProviderInput {
            name: "p".into(),
            base_url: Some("https://x/v1".into()),
            egress: Some("http://egress:3128".into()),
            transport: Some("direct".into()),
            ..ProviderInput::default()
        };
        let merged = input.merge(None).unwrap();
        assert_eq!(merged.transport, "gate");
        assert_eq!(merged.proxy.as_deref(), Some("http://egress:3128"));
    }

    #[test]
    fn invalid_provider_names_are_rejected() {
        let input = ProviderInput {
            name: "bad name!".into(),
            base_url: Some("https://x/v1".into()),
            ..ProviderInput::default()
        };
        assert!(input.merge(None).is_err());
    }

    #[test]
    fn error_policy_accepts_panel_string_or_map() {
        let input: ProviderInput = serde_json::from_value(serde_json::json!({
            "name": "p",
            "base_url": "https://x/v1",
            "error_policy": "classify_retry"
        }))
        .unwrap();
        assert_eq!(
            input
                .error_policy
                .as_ref()
                .unwrap()
                .get("*")
                .map(String::as_str),
            Some("classify_retry")
        );

        let mapped: ProviderInput = serde_json::from_value(serde_json::json!({
            "name": "p",
            "base_url": "https://x/v1",
            "error_policy": {"429": "retry", "5xx": "fail_fast"}
        }))
        .unwrap();
        let policy = mapped.error_policy.unwrap();
        assert_eq!(policy["429"], "retry");
        assert_eq!(policy["5xx"], "fail_fast");
    }

    #[test]
    fn yaml_transport_keeps_the_raw_go_mode() {
        let input = ProviderInput {
            name: "p".into(),
            transport: Some("cli".into()),
            ..ProviderInput::default()
        };
        let merged = input.merge(Some(&existing())).unwrap();
        let update = input.yaml_update(&merged, false);
        assert_eq!(update.transport_mode.as_deref(), Some("cli"));
    }

    #[test]
    fn yaml_delta_only_carries_edited_fields() {
        let input = ProviderInput {
            name: "p".into(),
            models: Some(vec!["m9".into()]),
            ..ProviderInput::default()
        };
        let merged = input.merge(Some(&existing())).unwrap();
        let update = input.yaml_update(&merged, false);
        assert_eq!(update.models, Some(vec!["m9".to_string()]));
        assert!(update.auth_mode.is_none());
        assert!(update.api_keys.is_none());
        assert!(update.transport_mode.is_none());
        assert!(update.headers.is_none());
    }
}
