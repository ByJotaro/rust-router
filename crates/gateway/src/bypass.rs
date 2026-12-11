//! Emergency bypass catalog and dry-run validation.
//!
//! Ported from the Go panel: identity variants are a single axis (User-Agent
//! version or tool-schema parameter naming) probed on fresh egresses with an
//! ABA recipe `base -> variant -> base`. Execution needs the router to force a
//! provider and an egress lane; this build does not expose that hook, so
//! `bypass_run` returns an explicit unsupported result after validating the
//! request instead of pretending a sweep happened.

use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::server::Gateway;

pub const DEFAULT_BYPASS_MODEL: &str = "deepseek-v4.1-flash-free";
const UA_SUFFIX: &str = "ai-sdk/provider-utils/4.0.23 runtime/bun/1.4.4";
const UA_VERSIONS: [&str; 4] = ["1.19.4", "1.19.5", "1.19.7", "1.20.0"];

/// One single-axis probe. `schema` maps client property names to wire names;
/// `reverse` maps them back for the argument rewriter.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BypassVariant {
    pub id: String,
    pub axis: String,
    pub value: String,
    pub label: String,
    pub schema: BTreeMap<String, String>,
    pub reverse: BTreeMap<String, String>,
}

/// Latest captured request shape (tool schemas only; messages are replaced).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BypassTemplate {
    pub source: String,
    pub model: String,
    pub tools: usize,
    pub props: Vec<String>,
    pub bytes: usize,
}

impl BypassTemplate {
    /// Parse the JSON body of a captured `.req` (headers, if present, are
    /// skipped at the first blank line). Returns `None` when no tool
    /// properties exist.
    pub fn from_captured(source: impl Into<String>, raw: &[u8]) -> Option<Self> {
        let body = split_http_body(raw);
        let doc: Value = serde_json::from_slice(body).ok()?;
        let tools = doc.get("tools").and_then(Value::as_array);
        let mut props = Vec::new();
        let mut seen = std::collections::HashSet::new();
        if let Some(tools) = tools {
            for tool in tools {
                let Some(properties) = tool
                    .get("function")
                    .and_then(|function| function.get("parameters"))
                    .and_then(|parameters| parameters.get("properties"))
                    .and_then(Value::as_object)
                else {
                    continue;
                };
                for property in properties.keys() {
                    if seen.insert(property.clone()) {
                        props.push(property.clone());
                    }
                }
            }
        }
        props.sort();
        if props.is_empty() {
            return None;
        }
        Some(Self {
            source: source.into(),
            model: doc
                .get("model")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            tools: tools.map_or(0, Vec::len),
            props,
            bytes: body.len(),
        })
    }
}

fn split_http_body(raw: &[u8]) -> &[u8] {
    if let Some(index) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
        &raw[index + 4..]
    } else if let Some(index) = raw.windows(2).position(|window| window == b"\n\n") {
        &raw[index + 2..]
    } else {
        raw
    }
}

fn kit(id: &str, label: &str, schema: &[(&str, &str)]) -> BypassVariant {
    let schema: BTreeMap<String, String> = schema
        .iter()
        .map(|(from, to)| (from.to_string(), to.to_string()))
        .collect();
    let reverse = schema
        .iter()
        .map(|(from, to)| (to.clone(), from.clone()))
        .collect();
    BypassVariant {
        id: format!("kit:{id}"),
        axis: "kit".into(),
        value: id.into(),
        label: format!("params: {label}"),
        schema,
        reverse,
    }
}

/// Static catalog. `template` adds the capture-derived `all-*` and per-property
/// variants exactly like the Go sweep.
pub fn catalog(template: Option<&BypassTemplate>) -> Vec<BypassVariant> {
    let mut out = vec![BypassVariant {
        id: "current".into(),
        axis: "base".into(),
        value: String::new(),
        label: "current identity".into(),
        ..BypassVariant::default()
    }];
    for version in UA_VERSIONS {
        out.push(BypassVariant {
            id: format!("ua:{version}"),
            axis: "ua".into(),
            value: format!("opencode/{version} {UA_SUFFIX}"),
            label: format!("UA opencode/{version}"),
            ..BypassVariant::default()
        });
    }
    out.push(kit(
        "text",
        "oldText/newText",
        &[("old_string", "oldText"), ("new_string", "newText")],
    ));
    out.push(kit(
        "str",
        "old_str/new_str",
        &[("old_string", "old_str"), ("new_string", "new_str")],
    ));
    // Negative control: the gate refused snake names in the measured matrix.
    out.push(kit("snake", "old_string/new_string (control)", &[]));
    if let Some(template) = template {
        let mut camel = BTreeMap::new();
        for prop in &template.props {
            if let Some(renamed) = camel_prop_name(prop) {
                camel.insert(prop.clone(), renamed);
            }
        }
        if !camel.is_empty() {
            out.push(kit_from_map("all-camel", "all snake->camel", camel));
        }
        let mut prefix = BTreeMap::new();
        for prop in &template.props {
            prefix.insert(prop.clone(), alt_prop_name(prop));
        }
        out.push(kit_from_map("all-prefix", "all params -> p_*", prefix));
    }
    out
}

fn kit_from_map(id: &str, label: &str, schema: BTreeMap<String, String>) -> BypassVariant {
    let reverse = schema
        .iter()
        .map(|(from, to)| (to.clone(), from.clone()))
        .collect();
    BypassVariant {
        id: format!("kit:{id}"),
        axis: "kit".into(),
        value: id.into(),
        label: format!("params: {label}"),
        schema,
        reverse,
    }
}

/// Extra per-property variants for `all_params: true` sweeps.
pub fn all_params_variants(template: Option<&BypassTemplate>) -> Vec<BypassVariant> {
    let Some(template) = template else {
        return Vec::new();
    };
    template
        .props
        .iter()
        .filter(|prop| !matches!(prop.as_str(), "old_string" | "new_string"))
        .map(|prop| {
            let schema: BTreeMap<String, String> =
                [(prop.clone(), alt_prop_name(prop))].into_iter().collect();
            BypassVariant {
                id: format!("prop:{prop}"),
                axis: "kit".into(),
                value: format!("prop:{prop}"),
                label: format!("param {prop}"),
                reverse: schema
                    .iter()
                    .map(|(from, to)| (to.clone(), from.clone()))
                    .collect(),
                schema,
            }
        })
        .collect()
}

fn split_identifier(prop: &str) -> Vec<&str> {
    prop.split('_').filter(|part| !part.is_empty()).collect()
}

pub fn camel_prop_name(prop: &str) -> Option<String> {
    if !prop.contains('_') {
        return None;
    }
    let parts = split_identifier(prop);
    let (first, rest) = parts.split_first()?;
    let mut out = (*first).to_string();
    for part in rest {
        let mut chars = part.chars();
        if let Some(head) = chars.next() {
            out.push(head.to_ascii_uppercase());
            out.push_str(chars.as_str());
        }
    }
    (out != prop).then_some(out)
}

pub fn alt_prop_name(prop: &str) -> String {
    camel_prop_name(prop).unwrap_or_else(|| format!("p_{prop}"))
}

/// Request validated before the unsupported execution answer.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BypassRunPlan {
    pub fresh: u32,
    pub model: String,
    pub all_params: bool,
    pub variants: usize,
    pub recipe: String,
    pub feature_enabled: bool,
}

/// Clamp the run form exactly like the Go transport (1..=5 fresh lanes,
/// default 3, default model).
pub fn plan_run(
    fresh: u32,
    model: &str,
    all_params: bool,
    template: Option<&BypassTemplate>,
) -> BypassRunPlan {
    let fresh = if fresh == 0 { 3 } else { fresh.min(5) };
    let model = if model.trim().is_empty() {
        DEFAULT_BYPASS_MODEL.to_string()
    } else {
        model.trim().to_string()
    };
    let variants = catalog(template).len()
        + if all_params {
            all_params_variants(template).len()
        } else {
            0
        };
    BypassRunPlan {
        fresh,
        model,
        all_params,
        variants,
        recipe: "base -> variant -> base".into(),
        feature_enabled: feature_enabled(),
    }
}

pub fn feature_enabled() -> bool {
    matches!(
        std::env::var("RR_BYPASS_RUN")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "1" | "true" | "yes" | "on"
    )
}

/// ABA verdict from the three probe statuses. A pass is only `unlocked` when
/// the baseline failed on both sides; lane recovery is `drift`, not a win.
pub fn classify_aba(
    is_base: bool,
    base_before: u16,
    variant: u16,
    base_after: u16,
) -> &'static str {
    if is_base {
        return "base";
    }
    if variant != 200 {
        return "blocked";
    }
    if base_before == 200 || base_after == 200 {
        return "drift";
    }
    if base_before == 429 && base_after == 429 {
        return "unlocked";
    }
    "uncertain"
}

impl Gateway {
    fn bypass_template(&self) -> Option<BypassTemplate> {
        if let Ok(path) = std::env::var("RR_BYPASS_TEMPLATE") {
            let path = Path::new(path.trim());
            if let Ok(raw) = std::fs::read(path) {
                return BypassTemplate::from_captured(path.to_string_lossy(), &raw);
            }
        }
        // Fall back to the newest capture in `<data_root>/mitm`, mirroring the
        // Go lookup without reading %TEMP% or a user profile.
        let dir = Path::new(&self.data_root).join("mitm");
        let mut best: Option<(std::time::SystemTime, std::path::PathBuf)> = None;
        for entry in std::fs::read_dir(dir).ok()?.flatten() {
            let path = entry.path();
            if path
                .extension()
                .and_then(|ext| ext.to_str())
                .is_none_or(|ext| !ext.eq_ignore_ascii_case("req"))
            {
                continue;
            }
            let Ok(modified) = entry.metadata().and_then(|meta| meta.modified()) else {
                continue;
            };
            if best.as_ref().is_none_or(|(at, _)| modified > *at) {
                best = Some((modified, path));
            }
        }
        let (_, path) = best?;
        let raw = std::fs::read(&path).ok()?;
        BypassTemplate::from_captured(path.to_string_lossy(), &raw)
    }

    pub fn bypass_catalog_action(&self) -> crate::ui_api::ActionResult {
        let template = self.bypass_template();
        let catalog = catalog(template.as_ref());
        let active = json!({
            "tool_kit": std::env::var("RR_BYPASS_KIT").unwrap_or_else(|_| "camel".into()),
            "ua": std::env::var("RR_BYPASS_UA").unwrap_or_default(),
            "session": "",
            "model": DEFAULT_BYPASS_MODEL,
        });
        let data = json!({
            "catalog": catalog,
            "active": active,
            "template": template,
            "default_model": DEFAULT_BYPASS_MODEL,
            "feature_enabled": feature_enabled(),
            "recipe": "base -> variant -> base",
        });
        crate::ui_api::ActionResult::ok(format!(
            "{} bypass variants",
            data["catalog"].as_array().map_or(0, Vec::len)
        ))
        .with_data(data)
    }

    /// Validate one manual sweep. Execution is explicitly unsupported until
    /// the router exposes a provider/egress-forcing call; the returned error
    /// names the missing hook instead of faking a sweep.
    pub fn bypass_run_action(
        &self,
        fresh: u32,
        model: &str,
        all_params: bool,
    ) -> crate::ui_api::ActionResult {
        let template = self.bypass_template();
        let plan = plan_run(fresh, model, all_params, template.as_ref());
        if !plan.feature_enabled {
            return crate::ui_api::ActionResult::err(
                "bypass run is disabled: set RR_BYPASS_RUN=1 to enable the manual sweep",
            )
            .with_data(json!({ "plan": plan, "enabled": false }));
        }
        let data: Value = json!({
            "plan": plan,
            "recipe": "base -> variant -> base",
            "missing_hook": "Router::call_on(provider, lane, model, body): the router exposes no provider/egress forcing, so no lane can be drawn or probed",
        });
        crate::ui_api::ActionResult::err(
            "bypass run is unsupported: the router exposes no provider/egress forcing hook",
        )
        .with_data(data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_has_base_ua_and_kit_variants_with_reverse_maps() {
        let catalog = catalog(None);
        assert_eq!(catalog[0].id, "current");
        assert_eq!(catalog[0].axis, "base");
        for version in UA_VERSIONS {
            let variant = catalog
                .iter()
                .find(|variant| variant.id == format!("ua:{version}"))
                .expect("UA variant");
            assert!(variant.value.starts_with("opencode/"));
            assert!(variant.value.contains("runtime/bun"));
        }
        let text = catalog
            .iter()
            .find(|variant| variant.id == "kit:text")
            .expect("text kit");
        assert_eq!(text.schema["old_string"], "oldText");
        assert_eq!(text.reverse["oldText"], "old_string");
        assert_eq!(text.schema.len(), text.reverse.len());
        assert!(catalog.iter().any(|variant| variant.id == "kit:snake"));
    }

    #[test]
    fn template_adds_graph_variants_and_per_property_sweeps() {
        let template = BypassTemplate {
            source: "x.req".into(),
            model: "m".into(),
            tools: 2,
            props: vec![
                "old_string".into(),
                "new_string".into(),
                "content".into(),
                "file_path".into(),
            ],
            bytes: 10,
        };
        let catalog = catalog(Some(&template));
        let camel = catalog
            .iter()
            .find(|variant| variant.id == "kit:all-camel")
            .unwrap();
        assert_eq!(camel.schema["file_path"], "filePath");
        assert_eq!(camel.schema.get("content"), None);
        let all = all_params_variants(Some(&template));
        assert_eq!(all.len(), 2, "base edit properties are skipped");
        assert!(all.iter().any(|variant| variant.id == "prop:file_path"));
    }

    #[test]
    fn aba_verdict_matches_the_go_recipe() {
        assert_eq!(classify_aba(true, 429, 0, 0), "base");
        assert_eq!(classify_aba(false, 429, 500, 0), "blocked");
        assert_eq!(classify_aba(false, 200, 200, 0), "drift");
        assert_eq!(classify_aba(false, 429, 200, 200), "drift");
        assert_eq!(classify_aba(false, 429, 200, 429), "unlocked");
        assert_eq!(classify_aba(false, 403, 200, 429), "uncertain");
    }

    #[test]
    fn plan_clamps_the_run_form() {
        let plan = plan_run(0, "", true, None);
        assert_eq!(plan.fresh, 3);
        assert_eq!(plan.model, DEFAULT_BYPASS_MODEL);
        assert!(plan.all_params);
        assert_eq!(plan.fresh, 3);
        assert_eq!(plan_run(9, " m ", false, None).fresh, 5);
        assert_eq!(plan_run(2, " m ", false, None).model, "m");
    }

    #[test]
    fn captured_body_parses_tool_property_names() {
        let raw = br#"POST /v1/chat/completions HTTP/1.1
Content-Type: application/json

{"model":"m","tools":[{"function":{"parameters":{"properties":{"file_path":{},"content":{}}}}}]}"#;
        let template = BypassTemplate::from_captured("x.req", raw).expect("template");
        assert_eq!(template.model, "m");
        assert_eq!(template.tools, 1);
        assert_eq!(template.props, vec!["content", "file_path"]);
    }
}
