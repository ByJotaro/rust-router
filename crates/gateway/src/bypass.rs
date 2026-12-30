//! Emergency bypass: identity catalog, live override state and wire rewriters.
//!
//! Ported from the Go panel. The free gate keys on the request's identity
//! tuple (User-Agent and tool-schema parameter names). The operator can adopt
//! one variant from the panel (`apply`) or reset to the built-in identity;
//! the active tuple is persisted in `<data_root>/bypass_override.json` and is
//! read by the live `transport: gate` path, not only by probes.
//!
//! The sweep itself lives in [`crate::bypass_sweep`]; this module owns the
//! pieces both the live path and the sweep share: the catalog, the captured
//! request template, the outbound schema rename and the reverse rename for
//! tool-call arguments.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Mutex;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::Stream;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::server::Gateway;

pub const DEFAULT_BYPASS_MODEL: &str = "deepseek-v4.1-flash-free";
/// UA variants the bypass panel may apply and the loader accepts. The router
/// rotates through `OPENCODE_UA_CANDIDATES` on a day-scale 429; every entry
/// is an official released 2.x identity.
const UA_VARIANTS: [(&str, &str); 3] = [
    ("2.6.6", "opencode/latest/2.6.6/cli"),
    ("2.4.3", "opencode/latest/2.4.3/cli"),
    ("2.5.1", "opencode/latest/2.5.1/cli"),
];
const TEMPLATE_CACHE: Duration = Duration::from_secs(120);

// ---------------------------------------------------------------- tool kits --

/// One schema-parameter naming scheme. `schema` maps the names the client
/// sends (the ones the gate refuses) to the names put on the wire; `reverse`
/// maps them back inside tool-call arguments.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct BypassKit {
    pub id: String,
    pub label: String,
    pub schema: BTreeMap<String, String>,
    pub reverse: BTreeMap<String, String>,
}

impl BypassKit {
    fn from_map(id: &str, label: &str, schema: BTreeMap<String, String>) -> Self {
        let reverse = schema
            .iter()
            .map(|(from, to)| (to.clone(), from.clone()))
            .collect();
        Self {
            id: id.to_string(),
            label: label.to_string(),
            schema,
            reverse,
        }
    }
}

fn map_of(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(from, to)| (from.to_string(), to.to_string()))
        .collect()
}

/// The fixed kits, including `camel` (the built-in default).
pub fn fixed_kits() -> Vec<BypassKit> {
    vec![
        BypassKit::from_map(
            "camel",
            "oldString/newString",
            map_of(&[("old_string", "oldString"), ("new_string", "newString")]),
        ),
        BypassKit::from_map(
            "text",
            "oldText/newText",
            map_of(&[("old_string", "oldText"), ("new_string", "newText")]),
        ),
        BypassKit::from_map(
            "str",
            "old_str/new_str",
            map_of(&[("old_string", "old_str"), ("new_string", "new_str")]),
        ),
        // Negative control: the gate refused snake names in the measured
        // matrix. Kept so a sweep can show the identity stays blocked.
        BypassKit::from_map("snake", "old_string/new_string (control)", BTreeMap::new()),
    ]
}

pub fn kit_by_id(id: &str) -> BypassKit {
    fixed_kits()
        .into_iter()
        .find(|kit| kit.id == id)
        .unwrap_or_else(|| fixed_kits().remove(0))
}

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

impl BypassVariant {
    fn from_kit(kit: BypassKit) -> Self {
        Self {
            id: format!("kit:{}", kit.id),
            axis: "kit".into(),
            value: kit.id.clone(),
            label: format!("params: {}", kit.label),
            schema: kit.schema,
            reverse: kit.reverse,
        }
    }
}

/// Static catalog. `template` adds the capture-derived `all-*` variants
/// exactly like the Go sweep; `prop:<name>` variants are produced by
/// [`all_params_variants`] for `all_params` runs and by [`BypassStore::apply`].
pub fn catalog(template: Option<&BypassTemplate>) -> Vec<BypassVariant> {
    let mut out = vec![BypassVariant {
        id: "current".into(),
        axis: "base".into(),
        value: String::new(),
        label: "current identity".into(),
        ..BypassVariant::default()
    }];
    for (version, ua) in UA_VARIANTS {
        out.push(BypassVariant {
            id: format!("ua:{version}"),
            axis: "ua".into(),
            value: ua.to_string(),
            label: format!("UA {ua}"),
            ..BypassVariant::default()
        });
    }
    // `camel` is the built-in default, so `current` already covers it. The
    // kit stays resolvable by id for an explicit apply.
    for kit in fixed_kits().into_iter().filter(|kit| kit.id != "camel") {
        out.push(BypassVariant::from_kit(kit));
    }
    if let Some(template) = template {
        let mut camel = BTreeMap::new();
        for prop in &template.props {
            if let Some(renamed) = camel_prop_name(prop) {
                camel.insert(prop.clone(), renamed);
            }
        }
        if !camel.is_empty() {
            out.push(BypassVariant::from_kit(BypassKit::from_map(
                "all-camel",
                "all snake->camel",
                camel,
            )));
        }
        let mut prefix = BTreeMap::new();
        for prop in &template.props {
            prefix.insert(prop.clone(), alt_prop_name(prop));
        }
        if !prefix.is_empty() {
            out.push(BypassVariant::from_kit(BypassKit::from_map(
                "all-prefix",
                "all params -> p_*",
                prefix,
            )));
        }
    }
    out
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

fn kit_for_variant(
    variant: &BypassVariant,
    template: Option<&ProbeTemplate>,
) -> Result<BypassKit, String> {
    match variant.value.as_str() {
        "camel" => return Ok(kit_by_id("camel")),
        "text" => return Ok(kit_by_id("text")),
        "str" => return Ok(kit_by_id("str")),
        "snake" => return Ok(kit_by_id("snake")),
        _ => {}
    }
    if let Some(prop) = variant.value.strip_prefix("prop:") {
        if prop.is_empty() {
            return Err("empty parameter name".into());
        }
        let schema: BTreeMap<String, String> = [(prop.to_string(), alt_prop_name(prop))]
            .into_iter()
            .collect();
        return Ok(BypassKit::from_map(
            &format!("prop:{prop}"),
            &format!("parameter {prop}"),
            schema,
        ));
    }
    let template = template
        .ok_or_else(|| "no captured request template: all-params sweep unavailable".to_string())?;
    if template.props.is_empty() {
        return Err("no captured request template: all-params sweep unavailable".into());
    }
    match variant.value.as_str() {
        "all-camel" => {
            let mut schema = BTreeMap::new();
            for prop in &template.props {
                if let Some(camel) = camel_prop_name(prop) {
                    schema.insert(prop.clone(), camel);
                }
            }
            if schema.is_empty() {
                return Err("the template has no snake_case parameters".into());
            }
            Ok(BypassKit::from_map("all-camel", "all snake->camel", schema))
        }
        "all-prefix" => {
            let schema = template
                .props
                .iter()
                .map(|prop| (prop.clone(), alt_prop_name(prop)))
                .collect();
            Ok(BypassKit::from_map(
                "all-prefix",
                "all params -> p_*",
                schema,
            ))
        }
        other => Err(format!("unknown kit: {other}")),
    }
}

// -------------------------------------------------------------- overrides --

/// The identity tuple the live lane currently uses. Empty UA or kit means the
/// built-in default. `kit_map` is the concrete rename map of the applied kit:
/// template-derived kits cannot be reconstructed after a restart without it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BypassActive {
    pub ua: String,
    pub kit: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub kit_map: BTreeMap<String, String>,
}

impl BypassActive {
    /// The UA the gate lane must send: the override when set, else the fixed
    /// built-in identity the transport always used.
    pub fn ua_or_default(&self) -> &str {
        if self.ua.is_empty() {
            rr_gate::OPENCODE_UA_2X
        } else {
            &self.ua
        }
    }
}

pub fn valid_kit_map(map: &BTreeMap<String, String>) -> bool {
    map.iter()
        .all(|(from, to)| !from.trim().is_empty() && !to.trim().is_empty() && from != to)
}

fn resolve_kit(active: &BypassActive) -> BypassKit {
    if active.kit_map.is_empty() {
        if active.kit.is_empty() {
            kit_by_id("camel")
        } else {
            kit_by_id(&active.kit)
        }
    } else {
        let id = if active.kit.is_empty() {
            "custom"
        } else {
            &active.kit
        };
        BypassKit::from_map(id, id, active.kit_map.clone())
    }
}

/// Bare 2.x strings were accepted by older builds; migrate them to the
/// canonical `opencode/latest/<version>/cli` identity on load instead of
/// silently dropping a persisted operator override.
fn migrate_legacy_ua(ua: &str) -> Option<&'static str> {
    match ua {
        "opencode/2.4.3/cli" => Some("opencode/latest/2.4.3/cli"),
        "opencode/2.5.1/cli" => Some("opencode/latest/2.5.1/cli"),
        _ => None,
    }
}

fn validate_active(active: &BypassActive) -> Result<(), String> {
    if !active.ua.is_empty() && !rr_gate::OPENCODE_UA_CANDIDATES.contains(&active.ua.as_str()) {
        return Err(format!(
            "UA must be a known OpenCode identity {:?}: {:?}",
            rr_gate::OPENCODE_UA_CANDIDATES,
            active.ua
        ));
    }
    if !active.kit_map.is_empty() && !valid_kit_map(&active.kit_map) {
        return Err("invalid rename map: entries must be non-empty and key != value".into());
    }
    Ok(())
}

fn file_path(dir: &Path) -> PathBuf {
    dir.join("bypass_override.json")
}

#[derive(Default)]
struct BypassInner {
    loaded: bool,
    active: BypassActive,
    kit: BypassKit,
}

impl BypassInner {
    fn refresh(&mut self, active: BypassActive) {
        self.kit = resolve_kit(&active);
        self.active = active;
    }
}

#[derive(Default)]
struct TemplateCache {
    at: Option<Instant>,
    template: Option<std::sync::Arc<ProbeTemplate>>,
}

/// Lazy, persisted identity override for one data root.
pub struct BypassStore {
    dir: PathBuf,
    inner: Mutex<BypassInner>,
    template: Mutex<TemplateCache>,
}

impl Default for BypassStore {
    fn default() -> Self {
        Self::new("")
    }
}

impl BypassStore {
    pub fn new(data_root: impl AsRef<str>) -> Self {
        let dir = PathBuf::from(data_root.as_ref().trim());
        let mut inner = BypassInner::default();
        inner.refresh(BypassActive::default());
        Self {
            dir,
            inner: Mutex::new(inner),
            template: Mutex::new(TemplateCache::default()),
        }
    }

    fn ensure_loaded(&self) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if inner.loaded {
            return;
        }
        inner.loaded = true;
        if self.dir.as_os_str().is_empty() {
            return;
        }
        let Ok(raw) = std::fs::read(file_path(&self.dir)) else {
            return;
        };
        let Ok(mut active) = serde_json::from_slice::<BypassActive>(&raw) else {
            return;
        };
        // Corrupt values are dropped the way the Go loader drops them: a bad
        // UA falls back to the default identity, a bad map to no kit. Known
        // 2.x generations (including persisted 2.4.3/2.5.1 overrides) stay
        // valid for the day-scale rotation.
        if let Some(canonical) = migrate_legacy_ua(&active.ua) {
            active.ua = canonical.to_string();
        }
        if !active.ua.is_empty() && !rr_gate::OPENCODE_UA_CANDIDATES.contains(&active.ua.as_str()) {
            active.ua.clear();
        }
        if !active.kit_map.is_empty() && !valid_kit_map(&active.kit_map) {
            active.kit.clear();
            active.kit_map.clear();
        }
        inner.refresh(active);
    }

    /// Current identity tuple (lazy load on first read).
    pub fn active(&self) -> BypassActive {
        self.ensure_loaded();
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .active
            .clone()
    }

    /// Current concrete rename kit (resolved from `kit_map` / `kit`).
    pub fn kit(&self) -> BypassKit {
        self.ensure_loaded();
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .kit
            .clone()
    }

    /// The UA a gate request must send right now.
    pub fn active_ua(&self) -> String {
        self.active().ua_or_default().to_string()
    }

    fn set_active(&self, active: BypassActive) -> Result<BypassActive, String> {
        validate_active(&active)?;
        self.ensure_loaded();
        {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            inner.refresh(active.clone());
        }
        if self.dir.as_os_str().is_empty() {
            return Ok(active);
        }
        std::fs::create_dir_all(&self.dir)
            .map_err(|e| format!("create data root {}: {e}", self.dir.display()))?;
        let raw = serde_json::to_vec_pretty(&active)
            .map_err(|e| format!("serialize bypass override: {e}"))?;
        std::fs::write(file_path(&self.dir), raw)
            .map_err(|e| format!("write {}: {e}", file_path(&self.dir).display()))?;
        Ok(active)
    }

    /// Adopt one sweep variant by id. `current` resets; a UA keeps the kit,
    /// a kit keeps the UA, exactly like the Go button.
    pub fn apply(&self, id: &str) -> Result<BypassActive, String> {
        let template = self.template();
        let info = template.as_ref().map(|t| t.info(&self.kit()));
        let variants = catalog(info.as_ref());
        let mut variant = variants.into_iter().find(|variant| variant.id == id);
        if variant.is_none() {
            if let Some(prop) = id.strip_prefix("prop:") {
                if !prop.is_empty()
                    && template
                        .as_ref()
                        .is_some_and(|t| t.has_client_prop(prop, &self.kit()))
                {
                    let schema: BTreeMap<String, String> =
                        [(prop.to_string(), alt_prop_name(prop))]
                            .into_iter()
                            .collect();
                    variant = Some(BypassVariant {
                        id: id.to_string(),
                        axis: "kit".into(),
                        value: id.to_string(),
                        label: format!("param {prop}"),
                        reverse: schema
                            .iter()
                            .map(|(from, to)| (to.clone(), from.clone()))
                            .collect(),
                        schema,
                    });
                }
            }
        }
        let variant = variant.ok_or_else(|| format!("unknown variant: {id:?}"))?;
        let mut active = self.active();
        match variant.axis.as_str() {
            "ua" => active.ua = variant.value,
            "kit" => {
                let kit = kit_for_variant(&variant, template.as_deref())?;
                active.kit = kit.id;
                active.kit_map = kit.schema;
            }
            _ => active = BypassActive::default(),
        }
        self.set_active(active)
    }

    /// Return the lane to the built-in identity. Reset is the inverse of
    /// apply: it clears the override in memory AND removes the file. Calling
    /// set_active here would immediately rewrite the default back to disk and
    /// leave a file that looks like an active override.
    pub fn reset(&self) -> Result<BypassActive, String> {
        let active = BypassActive::default();
        self.ensure_loaded();
        {
            let mut inner = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            inner.refresh(active.clone());
        }
        if !self.dir.as_os_str().is_empty() {
            let _ = std::fs::remove_file(file_path(&self.dir));
        }
        Ok(active)
    }

    /// Latest captured `.req` template, cached for two minutes.
    pub fn template(&self) -> Option<std::sync::Arc<ProbeTemplate>> {
        let mut cache = self
            .template
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if cache.at.is_some_and(|at| at.elapsed() < TEMPLATE_CACHE) {
            return cache.template.clone();
        }
        let template = load_probe_template(&self.dir).map(std::sync::Arc::new);
        *cache = TemplateCache {
            at: Some(Instant::now()),
            template: template.clone(),
        };
        template
    }

    /// Template metadata in client space (wire names translated back through
    /// the active kit), which is what the catalog and the panel display.
    pub fn template_info(&self) -> Option<BypassTemplate> {
        let template = self.template()?;
        Some(template.info(&self.kit()))
    }

    pub fn catalog(&self) -> Vec<BypassVariant> {
        catalog(self.template_info().as_ref())
    }

    /// Catalog for one run: `all` adds one variant per real tool property.
    pub fn sweep_variants(&self, all: bool) -> Vec<BypassVariant> {
        let info = self.template_info();
        let mut out = catalog(info.as_ref());
        if all {
            out.extend(all_params_variants(info.as_ref()));
        }
        out
    }

    /// Template-derived kits need the captured schemas; resolve one variant.
    pub fn kit_for(&self, variant: &BypassVariant) -> Result<BypassKit, String> {
        kit_for_variant(variant, self.template().as_deref())
    }
}

// --------------------------------------------------------------- template --

/// Internal captured-request shape. Full tool schemas are kept because a
/// sweep reuses them; messages are always replaced.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ProbeTemplate {
    pub source: String,
    pub model: String,
    pub tools: Vec<Value>,
    /// Captured wire property names (sorted, deduplicated). The sweep
    /// translates them back to client space through the active kit.
    pub props: Vec<String>,
    pub bytes: usize,
}

impl ProbeTemplate {
    /// Parse the JSON body of a captured `.req` (headers are skipped at the
    /// first blank line).
    pub fn from_captured(source: impl Into<String>, raw: &[u8]) -> Option<Self> {
        let body = split_http_body(raw);
        let doc: Value = serde_json::from_slice(body).ok()?;
        let tools: Vec<Value> = doc
            .get("tools")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut props = Vec::new();
        let mut seen = HashSet::new();
        for tool in &tools {
            let Some(properties) = tool_properties(tool) else {
                continue;
            };
            for property in properties {
                if seen.insert(property.clone()) {
                    props.push(property.clone());
                }
            }
        }
        props.sort();
        if tools.is_empty() && props.is_empty() {
            return None;
        }
        Some(Self {
            source: source.into(),
            model: doc
                .get("model")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            tools,
            props,
            bytes: body.len(),
        })
    }

    /// Captured wire property names translated back to client-space names.
    pub fn client_props(&self, active: &BypassKit) -> Vec<String> {
        let mut seen = HashSet::new();
        let mut out = Vec::with_capacity(self.props.len());
        for prop in &self.props {
            let client = active.reverse.get(prop).unwrap_or(prop);
            if seen.insert(client.clone()) {
                out.push(client.clone());
            }
        }
        out.sort();
        out
    }

    pub fn has_client_prop(&self, prop: &str, active: &BypassKit) -> bool {
        self.client_props(active).iter().any(|p| p == prop)
    }

    pub fn info(&self, active: &BypassKit) -> BypassTemplate {
        BypassTemplate {
            source: self.source.clone(),
            model: self.model.clone(),
            tools: self.tools.len(),
            props: self.client_props(active),
            bytes: self.bytes,
        }
    }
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
    /// Backwards-compatible helper: parse a capture into its metadata only.
    pub fn from_captured(source: impl Into<String>, raw: &[u8]) -> Option<Self> {
        ProbeTemplate::from_captured(source, raw).map(|tpl| tpl.info(&kit_by_id("camel")))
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

fn tool_properties(tool: &Value) -> Option<Vec<String>> {
    let params = tool
        .get("function")
        .and_then(|function| function.get("parameters"))
        .or_else(|| tool.get("parameters"))?;
    let props = params.get("properties")?.as_object()?;
    Some(props.keys().cloned().collect())
}

fn load_probe_template(dir: &Path) -> Option<ProbeTemplate> {
    if let Ok(path) = std::env::var("RR_BYPASS_TEMPLATE") {
        let path = Path::new(path.trim());
        if let Ok(raw) = std::fs::read(path) {
            return ProbeTemplate::from_captured(path.to_string_lossy(), &raw);
        }
    }
    let mut dirs: Vec<PathBuf> = Vec::new();
    if let Ok(dir) = std::env::var("AI_ROUTER_MITM_DIR") {
        if !dir.trim().is_empty() {
            dirs.push(PathBuf::from(dir.trim()));
        }
    }
    if !dir.as_os_str().is_empty() {
        dirs.push(dir.join("mitm"));
    }
    dirs.push(std::env::temp_dir().join("mitm"));
    let mut best: Option<(std::time::SystemTime, PathBuf)> = None;
    for dir in dirs {
        let Ok(entries) = std::fs::read_dir(dir) else {
            continue;
        };
        for entry in entries.flatten() {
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
    }
    let (_, path) = best?;
    let raw = std::fs::read(&path).ok()?;
    ProbeTemplate::from_captured(path.to_string_lossy(), &raw)
}

/// Clamp the run form the way the Go transport does (1..=5 fresh lanes,
/// default 3, default model).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BypassRunPlan {
    pub fresh: u32,
    pub model: String,
    pub all_params: bool,
    pub base_only: bool,
    pub current_only: bool,
    pub variants: usize,
    pub recipe: String,
    pub feature_enabled: bool,
}

pub fn plan_run(
    fresh: u32,
    model: &str,
    all_params: bool,
    template: Option<&BypassTemplate>,
) -> BypassRunPlan {
    plan_run_with(fresh, model, all_params, false, false, template)
}

pub fn plan_run_with(
    fresh: u32,
    model: &str,
    all_params: bool,
    base_only: bool,
    current_only: bool,
    template: Option<&BypassTemplate>,
) -> BypassRunPlan {
    let fresh = if fresh == 0 { 3 } else { fresh.min(5) };
    let model = if model.trim().is_empty() {
        DEFAULT_BYPASS_MODEL.to_string()
    } else {
        model.trim().to_string()
    };
    let variants = if base_only {
        1
    } else {
        catalog(template).len()
            + if all_params {
                all_params_variants(template).len()
            } else {
                0
            }
    };
    BypassRunPlan {
        fresh,
        model,
        all_params,
        base_only,
        current_only,
        variants,
        recipe: "base -> variant -> base".into(),
        feature_enabled: feature_enabled(),
    }
}

/// The manual button works by default. An explicit kill switch
/// (`RR_BYPASS_DISABLE=1`, or legacy `RR_BYPASS_RUN=0/false/no/off`) disables
/// the sweep without a rebuild.
pub fn feature_enabled() -> bool {
    if let Ok(value) = std::env::var("RR_BYPASS_DISABLE") {
        if matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        ) {
            return false;
        }
    }
    if let Ok(value) = std::env::var("RR_BYPASS_RUN") {
        if matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "0" | "false" | "no" | "off"
        ) {
            return false;
        }
    }
    true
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

// -------------------------------------------------------- wire renaming ----

fn tool_parameters_mut(tool: &mut Value) -> Option<&mut Value> {
    let map = tool.as_object_mut()?;
    let via_function = map
        .get("function")
        .and_then(|function| function.get("parameters"))
        .is_some();
    if via_function {
        return map
            .get_mut("function")
            .and_then(|function| function.get_mut("parameters"));
    }
    map.get_mut("parameters")
}

fn rename_params_props(
    params: &mut Value,
    from: &BTreeMap<String, String>,
    to: &BTreeMap<String, String>,
) -> bool {
    let Some(map) = params.as_object_mut() else {
        return false;
    };
    let mut changed = false;
    if let Some(properties) = map.get_mut("properties").and_then(Value::as_object_mut) {
        let mut renamed = Map::new();
        for (key, value) in std::mem::take(properties) {
            let client = from.get(&key).cloned().unwrap_or(key);
            let wire = to.get(&client).cloned().unwrap_or(client);
            renamed.insert(wire, value);
            changed = true;
        }
        map.insert("properties".into(), Value::Object(renamed));
    }
    if let Some(required) = map.get_mut("required").and_then(Value::as_array_mut) {
        for entry in required.iter_mut() {
            if let Some(name) = entry.as_str() {
                let client = from.get(name).cloned().unwrap_or_else(|| name.to_string());
                let wire = to.get(&client).cloned().unwrap_or_else(|| client.clone());
                if wire != name {
                    *entry = Value::String(wire);
                    changed = true;
                }
            }
        }
    }
    changed
}

/// Rename tool-schema property names (and their `required` entries) from
/// client names to the active kit's wire names. Returns the original bytes
/// untouched when nothing changed.
pub fn rename_schema_props<'a>(body: &'a [u8], kit: &BypassKit) -> Cow<'a, [u8]> {
    if kit.schema.is_empty() || body.is_empty() {
        return Cow::Borrowed(body);
    }
    let Ok(mut doc) = serde_json::from_slice::<Value>(body) else {
        return Cow::Borrowed(body);
    };
    let Some(tools) = doc.get_mut("tools").and_then(Value::as_array_mut) else {
        return Cow::Borrowed(body);
    };
    let mut changed = false;
    for tool in tools {
        if let Some(params) = tool_parameters_mut(tool) {
            if rename_params_props(params, &BTreeMap::new(), &kit.schema) {
                changed = true;
            }
        }
    }
    if !changed {
        return Cow::Borrowed(body);
    }
    serde_json::to_vec(&doc).map_or(Cow::Borrowed(body), Cow::Owned)
}

fn rename_args_object(args: &mut Value, reverse: &BTreeMap<String, String>) -> bool {
    let Some(map) = args.as_object_mut() else {
        return false;
    };
    let mut changed = false;
    for (wire, client) in reverse {
        if let Some(value) = map.remove(wire) {
            map.insert(client.clone(), value);
            changed = true;
        }
    }
    changed
}

fn rename_args_string(raw: &str, reverse: &BTreeMap<String, String>) -> Option<String> {
    let mut args: Value = serde_json::from_str(raw).ok()?;
    if !rename_args_object(&mut args, reverse) {
        return None;
    }
    serde_json::to_string(&args).ok()
}

/// Reverse-rename wire argument keys back to client names inside a completed
/// (non-stream) completion body. Supports chat `tool_calls` and Responses
/// `output[]` function calls; everything else is byte-identical.
pub fn rename_tool_call_args<'a>(
    body: &'a [u8],
    reverse: &BTreeMap<String, String>,
) -> Cow<'a, [u8]> {
    if reverse.is_empty() || body.is_empty() {
        return Cow::Borrowed(body);
    }
    let Ok(mut doc) = serde_json::from_slice::<Value>(body) else {
        return Cow::Borrowed(body);
    };
    let mut changed = false;
    if let Some(choices) = doc.get_mut("choices").and_then(Value::as_array_mut) {
        for choice in choices {
            let Some(message) = choice.get_mut("message") else {
                continue;
            };
            changed |= rename_message_calls(message, reverse);
        }
    }
    if let Some(output) = doc.get_mut("output").and_then(Value::as_array_mut) {
        for item in output {
            if let Some(arguments) = item.get("arguments").and_then(Value::as_str) {
                if let Some(new) = rename_args_string(arguments, reverse) {
                    item["arguments"] = Value::String(new);
                    changed = true;
                }
            }
        }
    }
    if !changed {
        return Cow::Borrowed(body);
    }
    serde_json::to_vec(&doc).map_or(Cow::Borrowed(body), Cow::Owned)
}

fn rename_message_calls(message: &mut Value, reverse: &BTreeMap<String, String>) -> bool {
    let Some(calls) = message.get_mut("tool_calls").and_then(Value::as_array_mut) else {
        return false;
    };
    let mut changed = false;
    for call in calls {
        let Some(function) = call.get_mut("function").and_then(Value::as_object_mut) else {
            continue;
        };
        let Some(arguments) = function.get("arguments").and_then(Value::as_str) else {
            continue;
        };
        if let Some(new) = rename_args_string(arguments, reverse) {
            function.insert("arguments".into(), Value::String(new));
            changed = true;
        }
    }
    changed
}

fn quoted_patterns(reverse: &BTreeMap<String, String>) -> Vec<(Vec<u8>, Vec<u8>)> {
    reverse
        .iter()
        .map(|(wire, client)| {
            (
                format!("\"{wire}\"").into_bytes(),
                format!("\"{client}\"").into_bytes(),
            )
        })
        .collect()
}

fn replace_all(haystack: &mut Vec<u8>, needle: &[u8], replacement: &[u8]) {
    if needle.is_empty() || haystack.len() < needle.len() {
        return;
    }
    let mut out = Vec::with_capacity(haystack.len());
    let mut start = 0;
    while let Some(pos) = haystack[start..]
        .windows(needle.len())
        .position(|window| window == needle)
    {
        let at = start + pos;
        out.extend_from_slice(&haystack[start..at]);
        out.extend_from_slice(replacement);
        start = at + needle.len();
    }
    out.extend_from_slice(&haystack[start..]);
    *haystack = out;
}

/// Rewrite complete quoted key occurrences and keep a tail that may be the
/// beginning of a pattern, so keys split across SSE fragments still rename.
fn rename_args_fragment(buffer: &[u8], patterns: &[(Vec<u8>, Vec<u8>)]) -> (Vec<u8>, Vec<u8>) {
    let mut out = buffer.to_vec();
    for (wire, client) in patterns {
        replace_all(&mut out, wire, client);
    }
    let mut keep = 0;
    for (pattern, _) in patterns {
        let limit = pattern.len().saturating_sub(1).min(out.len());
        for size in (1..=limit).rev() {
            if out.ends_with(&pattern[..size]) {
                keep = keep.max(size);
                break;
            }
        }
    }
    if keep == 0 {
        (out, Vec::new())
    } else {
        let split = out.len() - keep;
        let tail = out.split_off(split);
        (out, tail)
    }
}

struct SseRenameState {
    patterns: Vec<(Vec<u8>, Vec<u8>)>,
    carry: Vec<u8>,
    tails: BTreeMap<i64, Vec<u8>>,
    order: Vec<i64>,
    out: VecDeque<Result<Bytes, String>>,
}

impl SseRenameState {
    fn new(reverse: &BTreeMap<String, String>) -> Self {
        Self {
            patterns: quoted_patterns(reverse),
            carry: Vec::new(),
            tails: BTreeMap::new(),
            order: Vec::new(),
            out: VecDeque::new(),
        }
    }

    fn feed(&mut self, chunk: &[u8]) {
        self.carry.extend_from_slice(chunk);
        while let Some(pos) = self.carry.iter().position(|byte| *byte == b'\n') {
            let line: Vec<u8> = self.carry.drain(..=pos).collect();
            self.feed_line(&line);
        }
    }

    fn feed_line(&mut self, line: &[u8]) {
        let trimmed = line
            .strip_suffix(b"\n")
            .unwrap_or(line)
            .strip_suffix(b"\r")
            .unwrap_or_else(|| line.strip_suffix(b"\n").unwrap_or(line));
        let Some(data) = trimmed.strip_prefix(b"data:") else {
            self.out.push_back(Ok(Bytes::copy_from_slice(line)));
            return;
        };
        let payload = data
            .iter()
            .copied()
            .skip_while(|byte| *byte == b' ' || *byte == b'\t')
            .collect::<Vec<u8>>();
        let Ok(mut chunk) = serde_json::from_slice::<Value>(&payload) else {
            self.out.push_back(Ok(Bytes::copy_from_slice(line)));
            return;
        };
        let mut touched = false;
        let mut finish_reason: Option<Value> = None;
        if let Some(choices) = chunk.get_mut("choices").and_then(Value::as_array_mut) {
            for choice in choices.iter_mut() {
                let Some(choice_map) = choice.as_object_mut() else {
                    continue;
                };
                if let Some(reason) = choice_map.get("finish_reason") {
                    if !reason.is_null() && reason.as_str() != Some("") {
                        finish_reason = Some(reason.clone());
                        choice_map.remove("finish_reason");
                    }
                }
                let Some(delta) = choice_map.get_mut("delta").and_then(Value::as_object_mut) else {
                    continue;
                };
                let Some(calls) = delta.get_mut("tool_calls").and_then(Value::as_array_mut) else {
                    continue;
                };
                for call in calls.iter_mut() {
                    let index = call.get("index").and_then(Value::as_i64).unwrap_or(0);
                    let Some(function) = call.get_mut("function").and_then(Value::as_object_mut)
                    else {
                        continue;
                    };
                    let Some(fragment) = function
                        .get("arguments")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                    else {
                        continue;
                    };
                    let mut buffer = self.tails.remove(&index).unwrap_or_default();
                    buffer.extend_from_slice(fragment.as_bytes());
                    let (out, rest) = rename_args_fragment(&buffer, &self.patterns);
                    if !rest.is_empty() {
                        if !self.order.contains(&index) {
                            self.order.push(index);
                        }
                        self.tails.insert(index, rest);
                    }
                    if out.is_empty() {
                        function.remove("arguments");
                    } else {
                        function.insert(
                            "arguments".into(),
                            Value::String(String::from_utf8_lossy(&out).into_owned()),
                        );
                    }
                    touched = true;
                }
            }
        }
        if touched || finish_reason.is_some() {
            if let Ok(bytes) = serde_json::to_vec(&chunk) {
                let mut out = Vec::with_capacity(bytes.len() + 7);
                out.extend_from_slice(b"data: ");
                out.extend_from_slice(&bytes);
                out.push(b'\n');
                self.out.push_back(Ok(Bytes::from(out)));
            }
        } else {
            self.out.push_back(Ok(Bytes::copy_from_slice(line)));
        }
        if let Some(reason) = finish_reason {
            self.flush_tails();
            let final_chunk = json!({
                "choices": [{"index": 0, "delta": {}, "finish_reason": reason}]
            });
            if let Ok(bytes) = serde_json::to_vec(&final_chunk) {
                let mut out = Vec::with_capacity(bytes.len() + 7);
                out.extend_from_slice(b"data: ");
                out.extend_from_slice(&bytes);
                out.push(b'\n');
                self.out.push_back(Ok(Bytes::from(out)));
            }
        }
    }

    fn flush_tails(&mut self) {
        let order = std::mem::take(&mut self.order);
        for index in order {
            let Some(tail) = self.tails.remove(&index) else {
                continue;
            };
            if tail.is_empty() {
                continue;
            }
            let chunk = json!({
                "choices": [{
                    "index": 0,
                    "delta": {"tool_calls": [{
                        "index": index,
                        "function": {"arguments": String::from_utf8_lossy(&tail)}
                    }]}
                }]
            });
            if let Ok(bytes) = serde_json::to_vec(&chunk) {
                let mut out = Vec::with_capacity(bytes.len() + 7);
                out.extend_from_slice(b"data: ");
                out.extend_from_slice(&bytes);
                out.push(b'\n');
                self.out.push_back(Ok(Bytes::from(out)));
            }
        }
    }

    fn finish(&mut self) {
        if !self.carry.is_empty() {
            let line = std::mem::take(&mut self.carry);
            self.feed_line(&line);
        }
        self.flush_tails();
    }
}

/// Stream transformer that reverse-renames split tool-call argument keys.
pub struct SseArgRenameStream {
    inner: Pin<Box<dyn Stream<Item = Result<Bytes, String>> + Send>>,
    state: SseRenameState,
    finished: bool,
}

impl SseArgRenameStream {
    pub fn new(
        inner: Pin<Box<dyn Stream<Item = Result<Bytes, String>> + Send>>,
        reverse: &BTreeMap<String, String>,
    ) -> Self {
        Self {
            inner,
            state: SseRenameState::new(reverse),
            finished: false,
        }
    }
}

impl Stream for SseArgRenameStream {
    type Item = Result<Bytes, String>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        loop {
            if let Some(item) = this.state.out.pop_front() {
                return Poll::Ready(Some(item));
            }
            if this.finished {
                return Poll::Ready(None);
            }
            match this.inner.as_mut().poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    this.state.finish();
                    this.finished = true;
                }
                Poll::Ready(Some(Ok(chunk))) => this.state.feed(&chunk),
                Poll::Ready(Some(Err(error))) => {
                    this.state.finish();
                    this.state.out.push_back(Err(error));
                    this.finished = true;
                }
            }
        }
    }
}

/// Wrap a gate SSE stream with the argument reverse renamer. A no-op when the
/// kit has no renames.
pub fn rewrap_sse_tool_args(
    stream: Pin<Box<dyn Stream<Item = Result<Bytes, String>> + Send>>,
    reverse: &BTreeMap<String, String>,
) -> Pin<Box<dyn Stream<Item = Result<Bytes, String>> + Send>> {
    if reverse.is_empty() {
        return stream;
    }
    Box::pin(SseArgRenameStream::new(stream, reverse))
}

// ------------------------------------------------------------- probe body --

fn compact_schema(params: &mut Value) {
    let Some(map) = params.as_object_mut() else {
        return;
    };
    let Some(properties) = map.get_mut("properties").and_then(Value::as_object_mut) else {
        return;
    };
    for value in properties.values_mut() {
        let declared = value
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("string")
            .to_string();
        *value = json!({ "type": declared });
    }
}

fn edit_probe_tool() -> Value {
    json!({
        "type": "function",
        "function": {
            "name": "edit",
            "description": "Edit a file",
            "parameters": {
                "type": "object",
                "properties": {
                    "filePath": {"type": "string"},
                    "old_string": {"type": "string"},
                    "new_string": {"type": "string"}
                },
                "required": ["filePath", "old_string", "new_string"]
            }
        }
    })
}

fn template_tools(template: &ProbeTemplate, active: &BypassKit, variant: &BypassKit) -> Vec<Value> {
    let mut out = Vec::with_capacity(template.tools.len());
    for tool in template.tools.iter().take(60) {
        let mut tool = tool.clone();
        if let Some(function) = tool.get_mut("function").and_then(Value::as_object_mut) {
            if let Some(description) = function.get("description").and_then(Value::as_str) {
                if description.chars().count() > 40 {
                    let shortened: String = description.chars().take(40).collect();
                    function.insert("description".into(), Value::String(shortened));
                }
            }
        }
        if let Some(params) = tool_parameters_mut(&mut tool) {
            compact_schema(params);
            rename_params_props(params, &active.reverse, &variant.schema);
        }
        out.push(tool);
    }
    out
}

/// Build one probe body: canonical system head, one-token user message, the
/// captured tool schemas (compacted) renamed into the variant's wire names,
/// and `stream: true`. Messages and session ids are always replaced.
pub fn probe_model_body(
    model: &str,
    kit: &BypassKit,
    template: Option<&ProbeTemplate>,
    active: &BypassKit,
) -> Bytes {
    let mut doc = Map::new();
    doc.insert("model".into(), Value::String(model.to_string()));
    doc.insert(
        "messages".into(),
        json!([
            {"role": "system", "content": rr_gate::canon_env_block_now()},
            {"role": "user", "content": "hi"}
        ]),
    );
    doc.insert("max_tokens".into(), json!(1));
    doc.insert("stream".into(), Value::Bool(true));
    if let Some(template) = template.filter(|template| !template.tools.is_empty()) {
        let client_props = template.client_props(active);
        let mut tools = template_tools(template, active, kit);
        if !client_props.iter().any(|prop| prop == "old_string")
            && !client_props.iter().any(|prop| prop == "new_string")
        {
            tools.push(edit_probe_tool());
        }
        doc.insert("tools".into(), Value::Array(tools));
    } else {
        if let Ok(Value::Object(mut base)) =
            serde_json::from_slice::<Value>(&rr_gate::gate_probe_body(model))
        {
            if let Some(tools) = base.get_mut("tools").and_then(Value::as_array_mut) {
                tools.push(edit_probe_tool());
            }
            doc = base;
        }
    }
    let encoded = serde_json::to_vec(&Value::Object(doc)).unwrap_or_default();
    match rename_schema_props(&encoded, kit) {
        Cow::Owned(bytes) => Bytes::from(bytes),
        Cow::Borrowed(_) => Bytes::from(encoded),
    }
}

impl Gateway {
    fn bypass_default_model(&self) -> String {
        DEFAULT_BYPASS_MODEL.to_string()
    }

    fn bypass_data(&self) -> Value {
        let store = self.router.bypass_store();
        json!({
            "active": store.active(),
            "template": store.template_info(),
            "default_model": self.bypass_default_model(),
            "feature_enabled": feature_enabled(),
            "recipe": "base -> variant -> base",
        })
    }

    /// Panel wire shape (`rr_ui::model::BypassState`). The sweep core uses
    /// its own richer rows; the panel selects a row by `variant` and needs
    /// flat status/ip/latency fields, so the translation lives here instead
    /// of leaking the internal shape into the GUI contract.
    pub(crate) fn bypass_ui_state(&self) -> Value {
        let store = self.router.bypass_store();
        let state = self.router.bypass_state();
        let catalog = store.catalog();
        let model = if state.model.is_empty() {
            self.bypass_default_model()
        } else {
            state.model.clone()
        };
        let rows: Vec<Value> = state
            .rows
            .iter()
            .map(|row| {
                let best = row
                    .results
                    .iter()
                    .find(|result| (200..300).contains(&result.status))
                    .or_else(|| row.results.first());
                let err = best
                    .map(|result| {
                        if result.err.is_empty() {
                            result.body.clone()
                        } else {
                            result.err.clone()
                        }
                    })
                    .unwrap_or_default();
                json!({
                    "id": row.variant,
                    "kit": row.label,
                    "status": best.map(|result| result.status).unwrap_or(0),
                    "public_ip": best.map(|result| result.ip.clone()).unwrap_or_default(),
                    "latency_ms": best.map(|result| result.ms).unwrap_or(0),
                    "err": err,
                })
            })
            .collect();
        let lanes: Vec<Value> = state
            .lanes
            .iter()
            .enumerate()
            .map(|(index, lane)| {
                let result = state
                    .rows
                    .iter()
                    .flat_map(|row| row.results.iter())
                    .find(|result| result.proxy == lane.proxy);
                json!({
                    "id": format!("lane-{}", index + 1),
                    "proxy": lane.proxy,
                    "status": result.map(|result| result.status).unwrap_or(0),
                    "model": model,
                    "err": result.map(|result| result.err.clone()).unwrap_or_default(),
                })
            })
            .collect();
        // The sweep snapshot freezes the identity it started with. Apply and
        // reset change the live store while that snapshot stays in place, so
        // the panel must read the store here or it shows a stale identity
        // right after the operator adopts a variant.
        let active = store.active();
        let active_kit = if active.kit.is_empty() {
            "camel".to_string()
        } else {
            active.kit.clone()
        };
        json!({
            "running": state.running,
            "phase": state.phase.clone(),
            "started_at": state.started_at.clone(),
            "finished_at": state.finished_at.clone().unwrap_or_default(),
            "fresh": state.fresh,
            "all_params": state.all_params,
            "catalog": catalog,
            "active": {
                "tool_kit": active_kit,
                "ua": active.ua_or_default(),
                "session": "",
                "model": model.clone(),
            },
            "lanes": lanes,
            "rows": rows,
            "error": state.error.clone().unwrap_or_default(),
            // Panel form metadata (ignored by the typed state parser).
            "template": store.template_info(),
            "default_model": self.bypass_default_model(),
            "feature_enabled": feature_enabled(),
            "recipe": "base -> variant -> base",
        })
    }

    /// Catalog plus the active identity, template metadata and kill-switch
    /// state. This is the read side of the panel's bypass tab.
    pub fn bypass_catalog_action(&self) -> crate::ui_api::ActionResult {
        let store = self.router.bypass_store();
        let catalog = store.catalog();
        let mut data = self.bypass_data();
        if let Value::Object(map) = &mut data {
            map.insert("catalog".into(), json!(catalog));
        }
        crate::ui_api::ActionResult::ok(format!("{} bypass variants", catalog.len()))
            .with_data(data)
    }

    /// Current sweep state (idle state when no run has started yet) plus the
    /// active identity and the catalog.
    pub fn bypass_state_action(&self) -> crate::ui_api::ActionResult {
        crate::ui_api::ActionResult::ok("bypass state").with_data(self.bypass_ui_state())
    }

    /// Validate one manual sweep and start it in the background. Returns the
    /// initial state (running=true); poll [`Self::bypass_state_action`] for
    /// rows. Only one sweep runs at a time.
    pub fn bypass_run_action(
        &self,
        fresh: u32,
        model: &str,
        all_params: bool,
    ) -> crate::ui_api::ActionResult {
        self.bypass_run_options_action(crate::bypass_sweep::BypassOptions {
            fresh,
            model: model.to_string(),
            all_params,
            base_only: false,
            current_only: false,
        })
    }

    /// Full-option form used by a UI that exposes `base_only` / `current_only`.
    pub fn bypass_run_options_action(
        &self,
        options: crate::bypass_sweep::BypassOptions,
    ) -> crate::ui_api::ActionResult {
        let store = self.router.bypass_store();
        let template = store.template_info();
        let plan = plan_run_with(
            options.fresh,
            &options.model,
            options.all_params,
            options.base_only,
            options.current_only,
            template.as_ref(),
        );
        if !plan.feature_enabled {
            return crate::ui_api::ActionResult::err(
                "bypass run is disabled by RR_BYPASS_DISABLE (or legacy RR_BYPASS_RUN=0)",
            )
            .with_data(json!({ "plan": plan, "enabled": false }));
        }
        let plan_value = json!(plan);
        match self.router.bypass_start(options) {
            Ok(_) => {
                let mut data = self.bypass_ui_state();
                if let Value::Object(map) = &mut data {
                    map.insert("plan".into(), plan_value);
                }
                crate::ui_api::ActionResult::ok("bypass sweep started").with_data(data)
            }
            Err(error) => crate::ui_api::ActionResult::err(error.clone()).with_data(json!({
                "plan": plan_value,
                "error": error,
            })),
        }
    }

    /// Adopt one sweep variant's identity for the live gate lane.
    pub fn bypass_apply_action(&self, id: &str) -> crate::ui_api::ActionResult {
        match self.router.bypass_apply(id) {
            Ok(_) => {
                let mut data = self.bypass_ui_state();
                if let Value::Object(map) = &mut data {
                    map.insert("applied_id".into(), Value::String(id.to_string()));
                }
                crate::ui_api::ActionResult::ok(format!("adopted bypass variant {id}"))
                    .with_data(data)
            }
            Err(error) => crate::ui_api::ActionResult::err(error).with_data(json!({ "id": id })),
        }
    }

    /// Return the live gate lane to the built-in identity.
    pub fn bypass_reset_action(&self) -> crate::ui_api::ActionResult {
        match self.router.bypass_reset() {
            Ok(_) => crate::ui_api::ActionResult::ok("bypass overrides reset")
                .with_data(self.bypass_ui_state()),
            Err(error) => crate::ui_api::ActionResult::err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch_dir(label: &str) -> std::path::PathBuf {
        std::env::temp_dir().join("rr-bypass").join(format!(
            "rr-bypass-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|duration| duration.as_nanos())
                .unwrap_or(0)
        ))
    }

    #[test]
    fn catalog_has_base_ua_and_kit_variants_with_reverse_maps() {
        let catalog = catalog(None);
        assert_eq!(catalog[0].id, "current");
        assert_eq!(catalog[0].axis, "base");
        for (version, ua) in UA_VARIANTS {
            let variant = catalog
                .iter()
                .find(|variant| variant.id == format!("ua:{version}"))
                .expect("UA variant");
            assert_eq!(variant.value, ua);
        }
        let text = catalog
            .iter()
            .find(|variant| variant.id == "kit:text")
            .expect("text kit");
        assert_eq!(text.schema["old_string"], "oldText");
        assert_eq!(text.reverse["oldText"], "old_string");
        assert_eq!(text.schema.len(), text.reverse.len());
        assert!(catalog.iter().any(|variant| variant.id == "kit:snake"));
        // The default kit is resolvable even though `current` covers it.
        assert_eq!(kit_by_id("camel").schema["old_string"], "oldString");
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
        let file_path = all
            .iter()
            .find(|variant| variant.id == "prop:file_path")
            .unwrap();
        assert_eq!(file_path.schema["file_path"], "filePath");
        assert_eq!(file_path.reverse["filePath"], "file_path");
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
        assert_eq!(plan_run(9, " m ", false, None).fresh, 5);
        assert_eq!(plan_run(2, " m ", false, None).model, "m");
        assert_eq!(plan_run(1, "m", false, None).fresh, 1);
    }

    #[test]
    fn captured_body_parses_tool_property_names() {
        let raw = br#"POST /v1/chat/completions HTTP/1.1
Content-Type: application/json

{"model":"m","tools":[{"function":{"parameters":{"properties":{"file_path":{},"content":{}}}}}]}"#;
        let template = ProbeTemplate::from_captured("x.req", raw).expect("template");
        assert_eq!(template.model, "m");
        assert_eq!(template.tools.len(), 1);
        assert_eq!(template.props, vec!["content", "file_path"]);
        let info = template.info(&kit_by_id("camel"));
        assert_eq!(info.props, vec!["content", "file_path"]);
    }

    #[test]
    fn schema_rename_touches_properties_and_required_only() {
        let body = br#"{"tools":[{"type":"function","function":{"name":"edit","parameters":{"type":"object","properties":{"old_string":{"type":"string"},"filePath":{"type":"string"}},"required":["old_string","filePath"]}}},{"type":"function","function":{"name":"read","parameters":{"type":"object","properties":{"path":{"type":"string"}}}}}]}"#;
        let kit = kit_by_id("text");
        let out = rename_schema_props(body, &kit);
        let doc: Value = serde_json::from_slice(&out).unwrap();
        let props = &doc["tools"][0]["function"]["parameters"]["properties"];
        assert!(props.get("oldText").is_some());
        assert!(props.get("old_string").is_none());
        assert!(props.get("filePath").is_some());
        assert_eq!(
            doc["tools"][0]["function"]["parameters"]["required"][0],
            "oldText"
        );
        let snake = kit_by_id("snake");
        assert!(matches!(
            rename_schema_props(body, &snake),
            Cow::Borrowed(_)
        ));
    }

    #[test]
    fn nonstream_args_reverse_rename() {
        let body = br#"{"choices":[{"message":{"role":"assistant","tool_calls":[{"id":"1","type":"function","function":{"name":"edit","arguments":"{\"oldText\":\"a\",\"newText\":\"b\"}"}}]}}]}"#;
        let kit = kit_by_id("text");
        let out = rename_tool_call_args(body, &kit.reverse);
        let doc: Value = serde_json::from_slice(&out).unwrap();
        let arguments = doc["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"]
            .as_str()
            .unwrap();
        let args: Value = serde_json::from_str(arguments).unwrap();
        assert_eq!(args["old_string"], "a");
        assert_eq!(args["new_string"], "b");
        assert!(args.get("oldText").is_none());
    }

    #[test]
    fn split_sse_fragments_reverse_rename_and_flush() {
        let kit = kit_by_id("text");
        let mut state = SseRenameState::new(&kit.reverse);
        state.feed(b"data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"edit\",\"arguments\":\"{\\\"old\"}}]}}]}\n");
        state.feed(b"data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"Text\\\":\\\"a\\\"}\"}}]}}]}\n");
        state.feed(
            b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n",
        );
        state.finish();
        let mut joined = Vec::new();
        while let Some(item) = state.out.pop_front() {
            joined.extend_from_slice(&item.unwrap());
        }
        let text = String::from_utf8(joined).unwrap();
        assert!(text.contains("old_string"), "{text}");
        assert!(!text.contains("oldText"), "{text}");
        assert!(text.contains("tool_calls"), "{text}");
    }

    #[test]
    fn persisted_override_loads_and_resets() {
        let dir = scratch_dir("store");
        let store = BypassStore::new(dir.to_string_lossy());
        let active = store.apply("kit:text").unwrap();
        assert_eq!(active.kit, "text");
        assert!(!active.kit_map.is_empty());
        let reloaded = BypassStore::new(dir.to_string_lossy());
        assert_eq!(reloaded.active().kit, "text");
        assert_eq!(reloaded.kit().schema["old_string"], "oldText");
        let reset = reloaded.reset().unwrap();
        assert!(reset.ua.is_empty());
        assert!(reset.kit.is_empty());
        assert_eq!(reloaded.kit().id, "camel");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_bare_ua_override_migrates_to_canonical() {
        let dir = scratch_dir("legacy-ua");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("bypass_override.json"),
            br#"{"ua":"opencode/2.4.3/cli","kit":"camel"}"#,
        )
        .unwrap();
        let store = BypassStore::new(dir.to_string_lossy());
        assert_eq!(store.active().ua, "opencode/latest/2.4.3/cli");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn corrupt_override_is_sanitized_on_load() {
        let dir = scratch_dir("corrupt");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("bypass_override.json"),
            br#"{"ua":"Mozilla/5.0","kit":"text","kit_map":{"same":"same"}}"#,
        )
        .unwrap();
        let store = BypassStore::new(dir.to_string_lossy());
        let active = store.active();
        assert!(active.ua.is_empty(), "{active:?}");
        assert!(active.kit.is_empty(), "{active:?}");
        assert!(active.kit_map.is_empty(), "{active:?}");
        assert_eq!(store.kit().id, "camel");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
