//! Config-file editing for the panel.
//!
//! The daemon's live provider table is persisted separately as an overlay;
//! this module edits the original `ai-router` YAML without dropping fields the
//! Rust schema does not model. It follows the Go GUI contract: reads return a
//! redacted document, writes treat blank/missing secrets as "keep the value on
//! disk", and a save reports that a restart applies global settings.

use std::collections::BTreeMap;
use std::path::Path;

use rr_store::ArouterConfig;
use serde_yaml::{Mapping, Value};

/// Read `config.yaml` as redacted YAML (admin/hub/egress/provider/virtual-key
/// secrets removed). The result can be edited and passed to
/// [`save_redacted_yaml`].
pub fn redacted_yaml(path: impl AsRef<Path>) -> Result<String, String> {
    let path = path.as_ref();
    let mut value = read_yaml(path)?;
    redact(&mut value);
    // Validate against whichever schema the file uses, then serialize the RAW
    // tree so provider keys the typed schema does not model survive the
    // editor round-trip. Native configs list providers; Go configs map them.
    validate_config(&value)?;
    serde_yaml::to_string(&value).map_err(|e| format!("serialize config: {e}"))
}

/// Validate and persist a redacted GUI document. Values the GUI could not see
/// are restored from disk. Returns the Go-compatible notice.
///
/// The merge is done on the raw YAML tree, not through `ArouterConfig`:
/// providers carry fields the Rust schema ignores, and re-serializing the
/// typed config would silently delete them from the operator's file.
pub fn save_redacted_yaml(path: impl AsRef<Path>, text: &str) -> Result<String, String> {
    let path = path.as_ref();
    let mut original = read_yaml(path)?;
    let mut incoming: Value =
        serde_yaml::from_str(text).map_err(|e| format!("invalid yaml: {e}"))?;
    // A comment-only or null document parses to Null; merging it replaces the
    // whole config with null and corrupts the live file. The config root is
    // always a mapping, so refuse anything else before touching disk.
    if !incoming.is_mapping() {
        return Err("config root must be a mapping".into());
    }
    keep_blank_secrets(&mut incoming);
    // A list-shaped table is replaced wholesale by the merge. Copy secrets
    // the redacted document could not carry back before the replacement.
    restore_list_secrets(&original, &mut incoming);
    merge_yaml(&mut original, incoming);
    validate_config(&original)?;
    save_yaml_atomic(path, &text_from_value(&original)?)?;
    Ok("config saved. Restart arouter to apply global settings.".into())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ConfigShape {
    Go,
    Native,
}

fn config_shape(value: &Value) -> ConfigShape {
    match value
        .as_mapping()
        .and_then(|root| root.get(Value::String("providers".into())))
    {
        Some(Value::Sequence(_)) => ConfigShape::Native,
        _ => ConfigShape::Go,
    }
}

fn validate_config(value: &Value) -> Result<(), String> {
    match config_shape(value) {
        ConfigShape::Native => {
            let _: crate::Config = serde_yaml::from_value(value.clone())
                .map_err(|e| format!("invalid config: {e}"))?;
        }
        ConfigShape::Go => {
            let _: ArouterConfig = serde_yaml::from_value(value.clone())
                .map_err(|e| format!("invalid config: {e}"))?;
        }
    }
    Ok(())
}

fn read_yaml(path: &Path) -> Result<Value, String> {
    match std::fs::read_to_string(path) {
        Ok(text) if !text.trim().is_empty() => {
            serde_yaml::from_str(&text).map_err(|e| format!("invalid yaml: {e}"))
        }
        Ok(_) => Ok(Value::Mapping(Mapping::new())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Value::Mapping(Mapping::new())),
        Err(e) => Err(format!("read config: {e}")),
    }
}

fn redact(value: &mut Value) {
    let Some(root) = value.as_mapping_mut() else {
        return;
    };
    root.remove("admin_token");
    for section in ["hub", "egress"] {
        if let Some(map) = root
            .get_mut(Value::String(section.into()))
            .and_then(Value::as_mapping_mut)
        {
            map.remove(Value::String("token".into()));
        }
    }
    if let Some(providers) = root
        .get_mut(Value::String("providers".into()))
        .and_then(Value::as_mapping_mut)
    {
        for provider in providers.values_mut().filter_map(Value::as_mapping_mut) {
            provider.remove(Value::String("api_keys".into()));
            if let Some(transport) = provider
                .get_mut(Value::String("transport".into()))
                .and_then(Value::as_mapping_mut)
            {
                transport.remove(Value::String("token".into()));
            }
        }
    }
    if let Some(providers) = root
        .get_mut(Value::String("providers".into()))
        .and_then(Value::as_sequence_mut)
    {
        for provider in providers.iter_mut().filter_map(Value::as_mapping_mut) {
            provider.remove(Value::String("api_keys".into()));
        }
    }
    if let Some(keys) = root
        .get_mut(Value::String("keys".into()))
        .and_then(Value::as_sequence_mut)
    {
        for key in keys.iter_mut().filter_map(Value::as_mapping_mut) {
            key.remove(Value::String("key".into()));
        }
    }
}

/// Drop secret fields that are blank in the submitted document so the deep
/// merge keeps the on-disk value. Empty `api_keys` means "unchanged" exactly
/// like the Go GUI.
fn keep_blank_secrets(value: &mut Value) {
    let Some(root) = value.as_mapping_mut() else {
        return;
    };
    let field = "admin_token";
    if root
        .get(Value::String(field.into()))
        .and_then(Value::as_str)
        .is_some_and(|text| text.trim().is_empty())
    {
        root.remove(Value::String(field.into()));
    }
    for section in ["hub", "egress"] {
        if let Some(map) = root
            .get_mut(Value::String(section.into()))
            .and_then(Value::as_mapping_mut)
        {
            if map
                .get(Value::String("token".into()))
                .and_then(Value::as_str)
                .is_some_and(|text| text.trim().is_empty())
            {
                map.remove(Value::String("token".into()));
            }
        }
    }
    if let Some(providers) = root
        .get_mut(Value::String("providers".into()))
        .and_then(Value::as_mapping_mut)
    {
        for provider in providers.values_mut().filter_map(Value::as_mapping_mut) {
            if provider
                .get(Value::String("api_keys".into()))
                .and_then(Value::as_sequence)
                .is_some_and(Vec::is_empty)
            {
                provider.remove(Value::String("api_keys".into()));
            }
            if let Some(transport) = provider
                .get_mut(Value::String("transport".into()))
                .and_then(Value::as_mapping_mut)
            {
                if transport
                    .get(Value::String("token".into()))
                    .and_then(Value::as_str)
                    .is_some_and(|text| text.trim().is_empty())
                {
                    transport.remove(Value::String("token".into()));
                }
            }
        }
    }
    if let Some(providers) = root
        .get_mut(Value::String("providers".into()))
        .and_then(Value::as_sequence_mut)
    {
        for provider in providers.iter_mut().filter_map(Value::as_mapping_mut) {
            if provider
                .get(Value::String("api_keys".into()))
                .and_then(Value::as_sequence)
                .is_some_and(Vec::is_empty)
            {
                provider.remove(Value::String("api_keys".into()));
            }
        }
    }
    if let Some(keys) = root
        .get_mut(Value::String("keys".into()))
        .and_then(Value::as_sequence_mut)
    {
        for key in keys.iter_mut().filter_map(Value::as_mapping_mut) {
            if key
                .get(Value::String("key".into()))
                .and_then(Value::as_str)
                .is_some_and(|text| text.trim().is_empty())
            {
                key.remove(Value::String("key".into()));
            }
        }
    }
}

fn restore_list_secrets(original: &Value, incoming: &mut Value) {
    let Some(incoming_root) = incoming.as_mapping_mut() else {
        return;
    };
    let Some(original_root) = original.as_mapping() else {
        return;
    };
    for (section, secret) in [("providers", "api_keys"), ("keys", "key")] {
        let (Some(original_list), Some(incoming_list)) = (
            original_root
                .get(Value::String(section.into()))
                .and_then(Value::as_sequence),
            incoming_root
                .get_mut(Value::String(section.into()))
                .and_then(Value::as_sequence_mut),
        ) else {
            continue;
        };
        for entry in incoming_list.iter_mut().filter_map(Value::as_mapping_mut) {
            let Some(name) = entry.get("name").and_then(Value::as_str) else {
                continue;
            };
            let missing = match secret {
                "api_keys" => entry
                    .get(Value::String(secret.into()))
                    .and_then(Value::as_sequence)
                    .is_none_or(Vec::is_empty),
                _ => entry
                    .get(Value::String(secret.into()))
                    .and_then(Value::as_str)
                    .is_none_or(|v| v.trim().is_empty()),
            };
            if !missing {
                continue;
            }
            let Some(previous) = original_list.iter().find(|candidate| {
                candidate
                    .get("name")
                    .and_then(Value::as_str)
                    .is_some_and(|n| n == name)
            }) else {
                continue;
            };
            if let Some(value) = previous.get(secret) {
                entry.insert(Value::String(secret.into()), value.clone());
            }
        }
    }
}

fn merge_yaml(dst: &mut Value, src: Value) {
    match (dst, src) {
        (Value::Mapping(dst), Value::Mapping(src)) => {
            for (key, value) in src {
                match dst.get_mut(&key) {
                    Some(existing) => merge_yaml(existing, value),
                    None => {
                        dst.insert(key, value);
                    }
                }
            }
        }
        (dst, src) => *dst = src,
    }
}

/// One provider edit as sent by the panel. `None` preserves the current value;
/// `Some(vec![])` clears a list (except API keys, where an empty list keeps the
/// stored secrets exactly like the Go GUI).
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct ProviderYamlUpdate {
    pub name: String,
    pub base_url: Option<String>,
    pub provider_type: Option<String>,
    pub models: Option<Vec<String>>,
    pub api_keys: Option<Vec<String>>,
    pub transport_mode: Option<String>,
    pub egress: Option<String>,
    /// Static upstream headers (modeled map; empty clears).
    pub headers: Option<BTreeMap<String, String>>,
    /// `transport.proxy_url` for gate transports (empty clears).
    pub proxy_url: Option<String>,
    pub auth_mode: Option<String>,
    pub user_agent: Option<String>,
    pub responses_api: Option<bool>,
    pub responses_models: Option<Vec<String>>,
    pub disabled_models: Option<Vec<String>>,
    pub timeout_s: Option<u64>,
    pub key_swap: Option<String>,
    pub error_policy: Option<BTreeMap<String, String>>,
    pub model_reasoning: Option<BTreeMap<String, String>>,
}

/// Upsert one provider in the YAML file, preserving unknown provider keys and
/// untouched fields. An existing provider is updated; a missing one is added.
pub fn upsert_provider_yaml(
    path: impl AsRef<Path>,
    update: &ProviderYamlUpdate,
) -> Result<(), String> {
    let path = path.as_ref();
    let name = update.name.trim();
    if name.is_empty() {
        return Err("provider name is required".into());
    }
    let text = match std::fs::read_to_string(path) {
        Ok(text) if !text.trim().is_empty() => text,
        Ok(_) => String::new(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => return Err(format!("read config: {e}")),
    };
    let mut root: Value = if text.trim().is_empty() {
        Value::Mapping(Mapping::new())
    } else {
        serde_yaml::from_str(&text).map_err(|e| format!("invalid yaml: {e}"))?
    };
    let root_map = root
        .as_mapping_mut()
        .ok_or_else(|| "config root is not a mapping".to_string())?;
    let providers = root_map
        .entry(Value::String("providers".into()))
        .or_insert_with(|| Value::Mapping(Mapping::new()));
    if providers.is_sequence() {
        upsert_native_provider(providers, update)?;
        validate_config(&root)?;
        return save_yaml_atomic(path, &text_from_value(&root)?);
    }
    let providers_map = providers
        .as_mapping_mut()
        .ok_or_else(|| "providers is not a mapping".to_string())?;
    let key = Value::String(name.to_string());
    let is_new = !providers_map.contains_key(&key);
    let provider = providers_map
        .entry(key)
        .or_insert_with(|| Value::Mapping(Mapping::new()));
    let provider_map = provider
        .as_mapping_mut()
        .ok_or_else(|| "provider entry is not a mapping".to_string())?;

    if is_new && update.base_url.is_none() {
        return Err("base_url is required for a new provider".into());
    }
    if let Some(v) = update.base_url.as_deref() {
        provider_map.insert(
            Value::String("base_url".into()),
            Value::String(v.trim_end_matches('/').to_string()),
        );
    }
    if let Some(v) = update.provider_type.as_deref() {
        provider_map.insert(Value::String("type".into()), Value::String(v.to_string()));
    }
    if is_new && update.models.is_none() {
        provider_map.insert("models".into(), Value::Sequence(Vec::new()));
    }
    if let Some(v) = &update.models {
        provider_map.insert(
            Value::String("models".into()),
            Value::Sequence(v.iter().cloned().map(Value::String).collect()),
        );
    }
    if let Some(v) = &update.api_keys {
        // The GUI sees no secrets; an empty field means "unchanged".
        if !v.is_empty() || is_new {
            provider_map.insert(
                Value::String("api_keys".into()),
                Value::Sequence(v.iter().cloned().map(Value::String).collect()),
            );
        }
    }
    if let Some(v) = update.transport_mode.as_deref() {
        let transport = provider_map
            .entry(Value::String("transport".into()))
            .or_insert_with(|| Value::Mapping(Mapping::new()));
        let tm = transport
            .as_mapping_mut()
            .ok_or_else(|| "provider transport is not a mapping".to_string())?;
        tm.insert(Value::String("mode".into()), Value::String(v.to_string()));
    }
    if let Some(v) = update.egress.as_deref() {
        provider_map.insert(Value::String("egress".into()), Value::String(v.to_string()));
    }
    if let Some(headers) = &update.headers {
        let mut map = Mapping::new();
        for (k, val) in headers {
            map.insert(Value::String(k.clone()), Value::String(val.clone()));
        }
        provider_map.insert("headers".into(), Value::Mapping(map));
    }
    if let Some(v) = update.proxy_url.as_deref() {
        let transport = provider_map
            .entry(Value::String("transport".into()))
            .or_insert_with(|| Value::Mapping(Mapping::new()));
        let tm = transport
            .as_mapping_mut()
            .ok_or_else(|| "provider transport is not a mapping".to_string())?;
        tm.insert(
            Value::String("proxy_url".into()),
            Value::String(v.to_string()),
        );
    }
    if let Some(v) = update.auth_mode.as_deref() {
        provider_map.insert(
            Value::String("auth_mode".into()),
            Value::String(v.to_string()),
        );
    }
    if let Some(v) = update.user_agent.as_deref() {
        provider_map.insert(
            Value::String("user_agent".into()),
            Value::String(v.to_string()),
        );
    }
    if let Some(v) = update.responses_api {
        provider_map.insert("responses_api".into(), Value::Bool(v));
    }
    if let Some(v) = &update.responses_models {
        provider_map.insert(
            Value::String("responses_models".into()),
            Value::Sequence(v.iter().cloned().map(Value::String).collect()),
        );
    }
    if let Some(v) = &update.disabled_models {
        provider_map.insert(
            Value::String("disabled_models".into()),
            Value::Sequence(v.iter().cloned().map(Value::String).collect()),
        );
    }
    if let Some(v) = update.timeout_s {
        provider_map.insert("timeout_s".into(), Value::Number(v.into()));
    }
    if let Some(v) = update.key_swap.as_deref() {
        provider_map.insert(
            Value::String("key_swap".into()),
            Value::String(v.to_string()),
        );
    }
    if let Some(v) = &update.error_policy {
        let mut map = Mapping::new();
        for (k, val) in v {
            map.insert(Value::String(k.clone()), Value::String(val.clone()));
        }
        provider_map.insert("error_policy".into(), Value::Mapping(map));
    }
    if let Some(v) = &update.model_reasoning {
        let mut map = Mapping::new();
        for (k, val) in v {
            map.insert(Value::String(k.clone()), Value::String(val.clone()));
        }
        provider_map.insert("model_reasoning".into(), Value::Mapping(map));
    }

    // Validate the complete document through the same schema the daemon uses.
    let _: ArouterConfig =
        serde_yaml::from_value(root.clone()).map_err(|e| format!("invalid config: {e}"))?;
    save_yaml_atomic(path, &text_from_value(&root)?)
}

/// Upsert into a native (list-shaped) provider table. Native runtime fields
/// only: Go-only knobs (`key_swap`, `error_policy`, `egress`, `type`) have no
/// reader here and are not written into a file the daemon will reload.
fn upsert_native_provider(
    providers: &mut Value,
    update: &ProviderYamlUpdate,
) -> Result<(), String> {
    let name = update.name.trim();
    if name.is_empty() {
        return Err("provider name is required".into());
    }
    let entries = providers
        .as_sequence_mut()
        .ok_or_else(|| "providers is not a list".to_string())?;
    let existing = entries.iter().position(|entry| {
        entry
            .get("name")
            .and_then(Value::as_str)
            .is_some_and(|n| n == name)
    });
    let is_new = existing.is_none();
    if is_new {
        if update.base_url.is_none() {
            return Err("base_url is required for a new provider".into());
        }
        entries.push(Value::Mapping(Mapping::new()));
    }
    let index = existing.unwrap_or(entries.len() - 1);
    let map = entries[index]
        .as_mapping_mut()
        .ok_or_else(|| "provider entry is not a mapping".to_string())?;
    map.insert("name".into(), Value::String(name.to_string()));
    if let Some(v) = update.base_url.as_deref() {
        map.insert(
            Value::String("base_url".into()),
            Value::String(v.trim_end_matches('/').to_string()),
        );
    }
    if is_new && update.models.is_none() {
        map.insert("models".into(), Value::Sequence(Vec::new()));
    }
    if let Some(v) = &update.models {
        map.insert(
            "models".into(),
            Value::Sequence(v.iter().cloned().map(Value::String).collect()),
        );
    }
    if let Some(v) = &update.api_keys {
        if !v.is_empty() || is_new {
            map.insert(
                "api_keys".into(),
                Value::Sequence(v.iter().cloned().map(Value::String).collect()),
            );
        }
    }
    if let Some(v) = update.transport_mode.as_deref() {
        map.insert("transport".into(), Value::String(v.to_string()));
    }
    if let Some(v) = update.proxy_url.as_deref() {
        if v.trim().is_empty() {
            map.remove("proxy");
        } else {
            map.insert("proxy".into(), Value::String(v.to_string()));
        }
    }
    if let Some(v) = update.auth_mode.as_deref() {
        map.insert("auth_mode".into(), Value::String(v.to_string()));
    }
    if let Some(v) = update.user_agent.as_deref() {
        map.insert("user_agent".into(), Value::String(v.to_string()));
    }
    if let Some(headers) = &update.headers {
        let mut out = Mapping::new();
        for (key, value) in headers {
            out.insert(Value::String(key.clone()), Value::String(value.clone()));
        }
        map.insert("headers".into(), Value::Mapping(out));
    }
    if let Some(v) = update.responses_api {
        map.insert("responses_api".into(), Value::Bool(v));
    }
    if let Some(v) = &update.responses_models {
        map.insert(
            "responses_models".into(),
            Value::Sequence(v.iter().cloned().map(Value::String).collect()),
        );
    }
    if let Some(v) = &update.disabled_models {
        map.insert(
            "disabled_models".into(),
            Value::Sequence(v.iter().cloned().map(Value::String).collect()),
        );
    }
    if let Some(v) = update.timeout_s {
        map.insert("timeout_s".into(), Value::Number(v.into()));
    }
    if let Some(v) = &update.model_reasoning {
        let mut out = Mapping::new();
        for (key, value) in v {
            out.insert(Value::String(key.clone()), Value::String(value.clone()));
        }
        map.insert("model_reasoning".into(), Value::Mapping(out));
    }
    Ok(())
}

/// Whether the YAML already has an entry for `name`. Used by partial model
/// edits so a live-only provider is first written in full (including keys and
/// transport) instead of being created as a bare model list.
pub fn provider_exists(path: impl AsRef<Path>, name: &str) -> Result<bool, String> {
    let path = path.as_ref();
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(format!("read config: {e}")),
    };
    if text.trim().is_empty() {
        return Ok(false);
    }
    let root: Value = serde_yaml::from_str(&text).map_err(|e| format!("invalid yaml: {e}"))?;
    let Some(providers) = root.get("providers") else {
        return Ok(false);
    };
    if let Some(map) = providers.as_mapping() {
        return Ok(map.contains_key(Value::String(name.to_string())));
    }
    Ok(providers.as_sequence().is_some_and(|entries| {
        entries.iter().any(|entry| {
            entry
                .get("name")
                .and_then(Value::as_str)
                .is_some_and(|n| n == name)
        })
    }))
}

/// Replace only the disabled-model list of one provider.
pub fn set_disabled_models(
    path: impl AsRef<Path>,
    provider: &str,
    models: &[String],
) -> Result<(), String> {
    upsert_provider_yaml(
        path,
        &ProviderYamlUpdate {
            name: provider.to_string(),
            disabled_models: Some(models.to_vec()),
            ..ProviderYamlUpdate::default()
        },
    )
}

/// Replace only the reasoning map of one provider (`model -> effort`).
pub fn set_model_reasoning(
    path: impl AsRef<Path>,
    provider: &str,
    map: &BTreeMap<String, String>,
) -> Result<(), String> {
    upsert_provider_yaml(
        path,
        &ProviderYamlUpdate {
            name: provider.to_string(),
            model_reasoning: Some(map.clone()),
            ..ProviderYamlUpdate::default()
        },
    )
}

fn text_from_value(value: &Value) -> Result<String, String> {
    serde_yaml::to_string(value).map_err(|e| format!("serialize config: {e}"))
}

fn save_yaml_atomic(path: &Path, text: &str) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|e| format!("create config dir: {e}"))?;
        }
    }
    let tmp = path.with_extension(match path.extension().and_then(|s| s.to_str()) {
        Some(ext) => format!("{ext}.tmp"),
        None => "tmp".to_string(),
    });
    std::fs::write(&tmp, text).map_err(|e| format!("write config temp: {e}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
    }
    std::fs::rename(&tmp, path).map_err(|e| format!("replace config: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn temp_path(name: &str) -> std::path::PathBuf {
        let dir =
            std::env::temp_dir().join(format!("rr-config-edit-{}-{}", std::process::id(), name));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir.join("config.yaml")
    }

    #[test]
    fn upsert_preserves_unknown_provider_fields_and_secrets() {
        let path = temp_path("upsert");
        fs::write(
            &path,
            r#"
admin_token: admin-secret
providers:
  p:
    type: openai-compatible
    base_url: http://old/v1
    api_keys: [sk-old]
    models: [old]
    model_reasoning:
      old: cap
    custom_field: keep-me
"#,
        )
        .unwrap();
        let update = ProviderYamlUpdate {
            name: "p".into(),
            base_url: Some("http://new/v1".into()),
            models: Some(vec!["new".into()]),
            key_swap: Some("round_robin".into()),
            ..ProviderYamlUpdate::default()
        };
        upsert_provider_yaml(&path, &update).unwrap();
        let text = fs::read_to_string(&path).unwrap();
        assert!(text.contains("custom_field: keep-me"));
        assert!(text.contains("admin_token: admin-secret"));
        assert!(text.contains("sk-old"));
        assert!(text.contains("http://new/v1"));
        assert!(text.contains("model_reasoning:\n      old: cap"));
        assert!(text.contains("key_swap: round_robin"));
        let cfg = ArouterConfig::load(&path).unwrap();
        assert_eq!(cfg.providers["p"].base_url, "http://new/v1");
        assert_eq!(cfg.providers["p"].api_keys, vec!["sk-old"]);
    }

    #[test]
    fn redacted_roundtrip_keeps_secrets() {
        let path = temp_path("redacted");
        fs::write(
            &path,
            r#"
admin_token: admin-secret
providers:
  p:
    base_url: http://x/v1
    api_keys: [sk-live]
    custom_field: keep-me-too
"#,
        )
        .unwrap();
        let redacted = redacted_yaml(&path).unwrap();
        assert!(!redacted.contains("sk-live"));
        assert!(!redacted.contains("admin-secret"));
        assert!(redacted.contains("keep-me-too"));
        save_redacted_yaml(&path, &redacted).unwrap();
        let cfg = ArouterConfig::load(&path).unwrap();
        assert_eq!(cfg.admin_token, "admin-secret");
        assert_eq!(cfg.providers["p"].api_keys, vec!["sk-live"]);
        let raw = fs::read_to_string(&path).unwrap();
        assert!(raw.contains("custom_field: keep-me-too"));
    }

    #[test]
    fn comment_only_save_is_refused_and_keeps_the_file() {
        let path = temp_path("null-root");
        let original = "admin_token: keep\nproviders: {}\n";
        fs::write(&path, original).unwrap();
        let err = save_redacted_yaml(&path, "# panel acceptance edit\n")
            .expect_err("a comment-only document must not replace the config root");
        assert!(err.contains("mapping"), "unexpected error: {err}");
        assert_eq!(fs::read_to_string(&path).unwrap(), original);
    }

    #[test]
    fn provider_exists_and_headers_are_written() {
        let path = temp_path("headers");
        fs::write(&path, "providers: {}\n").unwrap();
        assert!(!provider_exists(&path, "p").unwrap());
        let update = ProviderYamlUpdate {
            name: "p".into(),
            base_url: Some("http://x/v1".into()),
            models: Some(vec!["m".into()]),
            headers: Some(
                [("x-api-key".to_string(), "secret".to_string())]
                    .into_iter()
                    .collect(),
            ),
            ..ProviderYamlUpdate::default()
        };
        upsert_provider_yaml(&path, &update).unwrap();
        assert!(provider_exists(&path, "p").unwrap());
        let cfg = ArouterConfig::load(&path).unwrap();
        assert_eq!(cfg.providers["p"].headers["x-api-key"], "secret");
    }

    #[test]
    fn native_list_config_upserts_and_redacts() {
        let path = temp_path("native");
        fs::write(
            &path,
            r#"
listen: 127.0.0.1:19001
providers:
  - name: mock
    base_url: http://127.0.0.1:19100/v1
    api_keys: [sk-native]
    models: [mock-text]
"#,
        )
        .unwrap();
        let redacted = redacted_yaml(&path).unwrap();
        assert!(!redacted.contains("sk-native"), "{redacted}");
        let update = ProviderYamlUpdate {
            name: "mock".into(),
            models: Some(vec!["mock-text".into(), "mock-new".into()]),
            transport_mode: Some("direct".into()),
            ..ProviderYamlUpdate::default()
        };
        upsert_provider_yaml(&path, &update).unwrap();
        let cfg = crate::Config::load(&path).unwrap();
        assert_eq!(cfg.providers.len(), 1);
        assert_eq!(cfg.providers[0].models, vec!["mock-text", "mock-new"]);
        assert_eq!(cfg.providers[0].api_keys, vec!["sk-native"]);
        let added = ProviderYamlUpdate {
            name: "added".into(),
            base_url: Some("http://127.0.0.1:19101/v1".into()),
            models: Some(vec!["added-model".into()]),
            ..ProviderYamlUpdate::default()
        };
        upsert_provider_yaml(&path, &added).unwrap();
        assert!(provider_exists(&path, "added").unwrap());
        let cfg = crate::Config::load(&path).unwrap();
        assert_eq!(cfg.providers.len(), 2);
        save_redacted_yaml(&path, &redacted_yaml(&path).unwrap()).unwrap();
        let cfg = crate::Config::load(&path).unwrap();
        assert_eq!(cfg.providers[0].api_keys, vec!["sk-native"]);
    }

    #[test]
    fn new_provider_requires_base_url() {
        let path = temp_path("new");
        let update = ProviderYamlUpdate {
            name: "p".into(),
            ..ProviderYamlUpdate::default()
        };
        assert!(upsert_provider_yaml(&path, &update).is_err());
    }

    #[test]
    fn clearing_models_is_explicit() {
        let path = temp_path("clear");
        fs::write(
            &path,
            "providers:\n  p:\n    base_url: http://x/v1\n    models: [a]\n",
        )
        .unwrap();
        let update = ProviderYamlUpdate {
            name: "p".into(),
            models: Some(vec![]),
            ..ProviderYamlUpdate::default()
        };
        upsert_provider_yaml(&path, &update).unwrap();
        let cfg = ArouterConfig::load(&path).unwrap();
        assert!(cfg.providers["p"].models.is_empty());
    }
}
