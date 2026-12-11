//! Combo presets: validation, persistence over the shared SQLite journal and
//! the bounded dry-run executor.
//!
//! The Go editor stores a graph (`start|step|condition|finish`, `on`, `to`,
//! `stop`, `quota_only`). Presets are validated strictly on save; the dry run
//! walks executable nodes in order and never bypasses router quotas because it
//! calls the same [`crate::router::Router::call`] entry the data plane uses.

use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::router::UpstreamBody;
use crate::server::Gateway;

pub const MAX_COMBO_STEPS: usize = 64;
const COMBO_TEST_TIMEOUT: Duration = Duration::from_secs(90);
const COMBO_BODY_LIMIT: usize = 1 << 20;

/// One preset as the panel sees it. `id` is a string because the editor sends
/// the row id back verbatim.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ComboView {
    pub id: String,
    pub name: String,
    pub model: String,
    pub created_at: String,
    pub updated_at: String,
    pub steps: Vec<rr_store::ComboStep>,
}

impl From<rr_store::ComboPreset> for ComboView {
    fn from(row: rr_store::ComboPreset) -> Self {
        let steps = row.steps().unwrap_or_default();
        Self {
            id: row.id.to_string(),
            name: row.name,
            model: row.model,
            created_at: row.created_at,
            updated_at: row.updated_at,
            steps,
        }
    }
}

/// Normalize implicit ids (`n1`, `n2`, ...) exactly like the Go validator so
/// an explicit id colliding with a later implicit one is caught.
pub fn normalized_ids(steps: &[rr_store::ComboStep]) -> Vec<String> {
    steps
        .iter()
        .enumerate()
        .map(|(index, step)| {
            let id = step.id.trim();
            if id.is_empty() {
                format!("n{}", index + 1)
            } else {
                id.to_string()
            }
        })
        .collect()
}

/// Validate graph invariants: bounded size, unique ids, known kinds, a
/// non-empty predicate on condition nodes, and forward-only targets (a back
/// edge would be a cycle).
pub fn validate_steps(steps: &[rr_store::ComboStep]) -> Result<(), String> {
    if steps.is_empty() {
        return Err("combo has no steps".into());
    }
    if steps.len() > MAX_COMBO_STEPS {
        return Err(format!(
            "combo has {} steps; the maximum is {MAX_COMBO_STEPS}",
            steps.len()
        ));
    }
    let ids = normalized_ids(steps);
    let mut seen = std::collections::HashSet::new();
    for (index, id) in ids.iter().enumerate() {
        if !seen.insert(id.clone()) {
            return Err(format!("step {}: duplicate id {id:?}", index + 1));
        }
    }
    let mut executes = 0;
    for (index, step) in steps.iter().enumerate() {
        match step.kind.trim() {
            "" | "start" | "step" | "condition" | "finish" => {}
            other => {
                return Err(format!(
                    "step {}: unknown kind {other:?} (want start|step|condition|finish)",
                    index + 1
                ));
            }
        }
        if step.is_condition() && step.on.iter().all(|class| class.trim().is_empty()) {
            return Err(format!(
                "condition {:?}: on is empty — there is nothing to route on",
                ids[index]
            ));
        }
        if step.executes() {
            executes += 1;
        }
    }
    if executes == 0 {
        return Err("combo has no executable step".into());
    }
    for (index, step) in steps.iter().enumerate() {
        let target = step.to.trim();
        if target.is_empty() {
            continue;
        }
        let Some(target_index) = ids.iter().position(|id| id == target) else {
            return Err(format!(
                "step {}: to references unknown id {target:?}",
                index + 1
            ));
        };
        if target_index <= index {
            return Err(format!(
                "step {}: to {target:?} is not a forward jump (cycle)",
                index + 1
            ));
        }
    }
    Ok(())
}

/// Validate a save request against the live router. Providers may be missing
/// (the preset can be prepared before the provider exists), but a provider
/// that does exist must admit the step's model.
pub fn validate_combo(
    name: &str,
    model: &str,
    steps: &[rr_store::ComboStep],
    router: &crate::router::Router,
) -> Result<(), String> {
    if name.trim().is_empty() {
        return Err("combo name cannot be empty".into());
    }
    validate_steps(steps)?;
    for (index, step) in steps.iter().enumerate() {
        if !step.executes() {
            continue;
        }
        if step.provider.trim().is_empty() {
            return Err(format!("step {}: provider is required", index + 1));
        }
        let step_model = if step.model.trim().is_empty() {
            model.trim()
        } else {
            step.model.trim()
        };
        if step_model.is_empty() {
            return Err(format!("step {}: model is required", index + 1));
        }
        if let Some(provider) = router.provider(step.provider.trim()) {
            if !provider.allows(step_model) {
                return Err(format!(
                    "step {}: model {step_model:?} is not served by provider {:?}",
                    index + 1,
                    provider.name
                ));
            }
        }
    }
    Ok(())
}

/// Whether one node runs, given the previous executed step's outcome.
/// `on` classes: `always`/`*`, `success`, `error`, or an upstream error class
/// (`quota`, `auth`, `network`, `gate_terminal`, `pool_exhausted`).
pub fn step_should_run(
    step: &rr_store::ComboStep,
    last_ok: Option<bool>,
    last_error: &str,
) -> bool {
    if !step.executes() {
        return false;
    }
    if step.quota_only_effective() {
        // The legacy gate: try this step only after the previous attempt ran
        // out of quota. The first step has no predecessor and always runs.
        return match last_ok {
            None | Some(true) => last_ok.is_none(),
            Some(false) => error_mentions_quota(last_error),
        };
    }
    let classes: Vec<String> = step
        .on
        .iter()
        .map(|class| class.trim().to_ascii_lowercase())
        .filter(|class| !class.is_empty())
        .collect();
    if classes.is_empty() {
        return true;
    }
    if classes
        .iter()
        .any(|class| class == "always" || class == "*")
    {
        return true;
    }
    match last_ok {
        None => true,
        Some(true) => classes.iter().any(|class| class == "success"),
        Some(false) => classes.iter().any(|class| {
            if class == "error" {
                return true;
            }
            class_matches_error(class, last_error)
        }),
    }
}

fn error_mentions_quota(error: &str) -> bool {
    let error = error.to_ascii_lowercase();
    error.contains("quota") || error.contains("429") || error.contains("rate limit")
}

fn class_matches_error(class: &str, error: &str) -> bool {
    let error = error.to_ascii_lowercase();
    match class {
        "quota" => error_mentions_quota(&error),
        "auth" => error.contains("401") || error.contains("403") || error.contains("unauthorized"),
        "network" => {
            error.contains("connect")
                || error.contains("timeout")
                || error.contains("transport")
                || error.contains("dns")
        }
        "gate_terminal" => error.contains("gate") || error.contains("terminal"),
        "pool_exhausted" => error.contains("pool") || error.contains("saturated"),
        _ => false,
    }
}

impl Gateway {
    fn combo_store(&self) -> Result<rr_store::Store, String> {
        let Some(ledger) = &self.store else {
            return Err("store unavailable: SQLite ledger is not configured".into());
        };
        let path = ledger.path();
        if path.as_os_str().is_empty() {
            return Err("store unavailable: the ledger has no file path".into());
        }
        rr_store::Store::open(path).map_err(|e| format!("store: {e}"))
    }

    pub fn combo_list_action(&self) -> crate::ui_api::ActionResult {
        let store = match self.combo_store() {
            Ok(store) => store,
            Err(e) => return crate::ui_api::ActionResult::err(e),
        };
        match store.combo_presets() {
            Ok(rows) => {
                let combos: Vec<ComboView> = rows.into_iter().map(ComboView::from).collect();
                let count = combos.len();
                crate::ui_api::ActionResult::ok(format!("{count} combos"))
                    .with_data(json!({ "combos": combos, "count": count }))
            }
            Err(e) => crate::ui_api::ActionResult::err(format!("combo list failed: {e}")),
        }
    }

    pub fn combo_save_action(&self, combo: ComboView) -> crate::ui_api::ActionResult {
        let name = combo.name.trim();
        if let Err(e) = validate_combo(name, &combo.model, &combo.steps, &self.router) {
            return crate::ui_api::ActionResult::err(e);
        }
        let model = if combo.model.trim().is_empty() {
            combo
                .steps
                .iter()
                .find(|step| step.executes())
                .map(|step| step.model.trim().to_string())
                .unwrap_or_default()
        } else {
            combo.model.trim().to_string()
        };
        let store = match self.combo_store() {
            Ok(store) => store,
            Err(e) => return crate::ui_api::ActionResult::err(e),
        };
        let id = if combo.id.trim().is_empty() {
            match store.save_combo_preset(name, &model, &combo.steps) {
                Ok(id) => id,
                Err(e) => {
                    return crate::ui_api::ActionResult::err(format!("combo save failed: {e}"))
                }
            }
        } else {
            let id = match combo.id.trim().parse::<i64>() {
                Ok(id) if id > 0 => id,
                _ => {
                    return crate::ui_api::ActionResult::err("combo id must be a positive integer")
                }
            };
            if let Err(e) = store.update_combo_preset(id, name, &model, &combo.steps) {
                return crate::ui_api::ActionResult::err(format!("combo save failed: {e}"));
            }
            id
        };
        match store.combo_preset(id) {
            Ok(Some(row)) => {
                let view = ComboView::from(row);
                crate::ui_api::ActionResult::ok(format!("combo {name:?} saved"))
                    .with_data(json!({ "id": view.id, "combo": view }))
            }
            Ok(None) => crate::ui_api::ActionResult::err("combo vanished after save"),
            Err(e) => crate::ui_api::ActionResult::err(format!("combo read failed: {e}")),
        }
    }

    pub fn combo_delete_action(&self, id: &str) -> crate::ui_api::ActionResult {
        let id = match id.trim().parse::<i64>() {
            Ok(id) if id > 0 => id,
            _ => return crate::ui_api::ActionResult::err("combo id must be a positive integer"),
        };
        let store = match self.combo_store() {
            Ok(store) => store,
            Err(e) => return crate::ui_api::ActionResult::err(e),
        };
        match store.delete_combo_preset(id) {
            Ok(true) => crate::ui_api::ActionResult::ok(format!("combo {id} deleted"))
                .with_data(json!({ "id": id.to_string() })),
            Ok(false) => crate::ui_api::ActionResult::err(format!("unknown combo {id}")),
            Err(e) => crate::ui_api::ActionResult::err(format!("combo delete failed: {e}")),
        }
    }

    /// Bounded dry run. The first successful step wins for the overall verdict;
    /// every attempted step is reported with its own status/latency/preview.
    pub async fn combo_test_action(
        &self,
        id: &str,
        model: &str,
        supplied_steps: Vec<rr_store::ComboStep>,
        prompt: &str,
        max_tokens: u32,
        stop_on_error: bool,
    ) -> crate::ui_api::ActionResult {
        let store = self.combo_store();
        let (combo_name, mut steps, mut model) = if id.trim().is_empty() {
            (String::new(), supplied_steps, model.trim().to_string())
        } else {
            let id = match id.trim().parse::<i64>() {
                Ok(id) if id > 0 => id,
                _ => {
                    return crate::ui_api::ActionResult::err("combo id must be a positive integer")
                }
            };
            let store = match store {
                Ok(store) => store,
                Err(e) => return crate::ui_api::ActionResult::err(e),
            };
            let preset = match store.combo_preset(id) {
                Ok(Some(preset)) => preset,
                Ok(None) => return crate::ui_api::ActionResult::err(format!("unknown combo {id}")),
                Err(e) => {
                    return crate::ui_api::ActionResult::err(format!("combo read failed: {e}"))
                }
            };
            let steps = match preset.steps() {
                Ok(steps) => steps,
                Err(e) => return crate::ui_api::ActionResult::err(format!("combo steps: {e}")),
            };
            let model = if model.trim().is_empty() {
                preset.model.clone()
            } else {
                model.trim().to_string()
            };
            (preset.name, steps, model)
        };
        if steps.is_empty() {
            return crate::ui_api::ActionResult::err("combo has no steps");
        }
        if let Err(e) = validate_combo(
            if combo_name.is_empty() {
                "draft"
            } else {
                &combo_name
            },
            &model,
            &steps,
            &self.router,
        ) {
            return crate::ui_api::ActionResult::err(e);
        }
        if model.is_empty() {
            model = steps
                .iter()
                .find(|step| step.executes())
                .map(|step| step.model.trim().to_string())
                .unwrap_or_default();
        }
        if model.is_empty() {
            return crate::ui_api::ActionResult::err("model is required");
        }

        let prompt = if prompt.trim().is_empty() {
            "ping"
        } else {
            prompt.trim()
        };
        let max_tokens = max_tokens.clamp(1, 512);
        let started = Instant::now();
        let mut results: Vec<Value> = Vec::with_capacity(steps.len());
        let mut last_ok: Option<bool> = None;
        let mut last_error = String::new();
        let mut any_ok = false;

        for (index, step) in steps.drain(..).enumerate() {
            let step_id = if step.id.trim().is_empty() {
                format!("n{}", index + 1)
            } else {
                step.id.trim().to_string()
            };
            if !step.executes() {
                results.push(json!({
                    "step": step_id,
                    "kind": step.kind,
                    "provider": step.provider,
                    "model": step.model,
                    "status": 0,
                    "ok": false,
                    "skipped": true,
                    "ms": 0,
                    "content_preview": "",
                    "error": "routing node: not executed",
                }));
                continue;
            }
            if !step_should_run(&step, last_ok, &last_error) {
                results.push(json!({
                    "step": step_id,
                    "kind": step.kind,
                    "provider": step.provider,
                    "model": step.model,
                    "status": 0,
                    "ok": false,
                    "skipped": true,
                    "ms": 0,
                    "content_preview": "",
                    "error": format!("skipped: on={:?}", step.on),
                }));
                continue;
            }
            let step_model = if step.model.trim().is_empty() {
                model.clone()
            } else {
                step.model.trim().to_string()
            };
            let body = json!({
                "model": step_model,
                "messages": [{"role": "user", "content": prompt}],
                "max_tokens": max_tokens,
                "stream": false,
            });
            let body = match serde_json::to_vec(&body) {
                Ok(body) => bytes::Bytes::from(body),
                Err(e) => return crate::ui_api::ActionResult::err(format!("combo body: {e}")),
            };
            // Provider pinning: the router resolves `provider/model` to that
            // provider, so a step's provider is honoured, not just its model.
            let requested = if !step.provider.trim().is_empty() && !step_model.contains('/') {
                format!("{}/{}", step.provider.trim(), step_model)
            } else {
                step_model.clone()
            };
            let step_started = Instant::now();
            let call = tokio::time::timeout(
                COMBO_TEST_TIMEOUT,
                self.router.call("combo-test", &requested, body, false),
            )
            .await;
            let (status, provider, actual_model, preview, usage, error) = match call {
                Err(_) => (
                    0u16,
                    step.provider.clone(),
                    step_model.clone(),
                    String::new(),
                    Value::Null,
                    format!("timed out after {}s", COMBO_TEST_TIMEOUT.as_secs()),
                ),
                Ok(Err(e)) => (
                    0,
                    step.provider.clone(),
                    step_model.clone(),
                    String::new(),
                    Value::Null,
                    e.to_string(),
                ),
                Ok(Ok(response)) => {
                    let status = response.status;
                    let provider = response.provider.clone();
                    let actual_model = response.model.clone();
                    let body = match tokio::time::timeout(
                        COMBO_TEST_TIMEOUT,
                        collect_limited(response.body, COMBO_BODY_LIMIT),
                    )
                    .await
                    {
                        Err(_) => Err("response body timed out".to_string()),
                        Ok(Err(e)) => Err(e),
                        Ok(Ok(bytes)) => Ok(bytes),
                    };
                    match body {
                        Err(e) => (
                            status,
                            provider,
                            actual_model,
                            String::new(),
                            Value::Null,
                            e,
                        ),
                        Ok(bytes) => {
                            let parsed: Value =
                                serde_json::from_slice(&bytes).unwrap_or(Value::Null);
                            let preview = content_preview(&parsed);
                            let usage = parsed.get("usage").cloned().unwrap_or(Value::Null);
                            let error = if (200..300).contains(&status) {
                                String::new()
                            } else {
                                preview_or_body(&parsed, &bytes)
                            };
                            (status, provider, actual_model, preview, usage, error)
                        }
                    }
                }
            };
            let ms = step_started.elapsed().as_millis() as u64;
            let ok = (200..300).contains(&status);
            any_ok |= ok;
            last_ok = Some(ok);
            last_error = error.clone();
            results.push(json!({
                "step": step_id,
                "kind": step.kind,
                "provider": provider,
                "requested_provider": step.provider,
                "model": actual_model,
                "status": status,
                "ok": ok,
                "skipped": false,
                "ms": ms,
                "content_preview": preview,
                "usage": usage,
                "error": error,
            }));
            if step.stop || (!ok && stop_on_error) {
                break;
            }
        }

        let data = json!({
            "combo_name": combo_name,
            "model": model,
            "ok": any_ok,
            "elapsed_ms": started.elapsed().as_millis() as u64,
            "steps": results,
        });
        let result = crate::ui_api::ActionResult::ok(if any_ok {
            "combo test: at least one step succeeded"
        } else {
            "combo test: no step succeeded"
        })
        .with_data(data);
        if any_ok {
            result
        } else {
            crate::ui_api::ActionResult {
                ok: false,
                ..result
            }
        }
    }
}

async fn collect_limited(body: UpstreamBody, limit: usize) -> Result<bytes::Bytes, String> {
    match body {
        UpstreamBody::Bytes(bytes) => Ok(bytes.slice(..bytes.len().min(limit))),
        UpstreamBody::Stream(mut stream) => {
            use futures_util::StreamExt;
            let mut out = Vec::new();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk?;
                let remaining = limit.saturating_sub(out.len());
                if remaining == 0 {
                    break;
                }
                out.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
            }
            Ok(bytes::Bytes::from(out))
        }
    }
}

fn content_preview(parsed: &Value) -> String {
    let content = parsed
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|choices| choices.first())
        .and_then(|choice| choice.get("message"))
        .and_then(|message| message.get("content"));
    let text = match content {
        Some(Value::String(text)) => text.clone(),
        Some(other) => other.to_string(),
        None => String::new(),
    };
    truncate_chars(&text, 200)
}

fn preview_or_body(parsed: &Value, raw: &[u8]) -> String {
    let preview = content_preview(parsed);
    if !preview.is_empty() {
        return preview;
    }
    let text = String::from_utf8_lossy(raw);
    truncate_chars(text.trim(), 200)
}

fn truncate_chars(text: &str, limit: usize) -> String {
    let mut out = String::new();
    for (index, ch) in text.chars().enumerate() {
        if index >= limit {
            out.push('…');
            break;
        }
        out.push(ch);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn step(id: &str, kind: &str, provider: &str, model: &str) -> rr_store::ComboStep {
        rr_store::ComboStep {
            id: id.into(),
            kind: kind.into(),
            provider: provider.into(),
            model: model.into(),
            ..rr_store::ComboStep::default()
        }
    }

    #[test]
    fn validation_rejects_duplicates_unknown_targets_and_back_edges() {
        let mut duplicate = vec![step("a", "step", "p", "m"), step("a", "", "p", "m")];
        assert!(validate_steps(&duplicate).is_err());
        duplicate[1].id = "b".into();
        duplicate[0].to = "missing".into();
        assert!(validate_steps(&duplicate).is_err());
        duplicate[0].to = "b".into();
        assert!(validate_steps(&duplicate).is_ok());
        duplicate[1].to = "a".into();
        assert!(validate_steps(&duplicate).is_err(), "back edge is a cycle");
    }

    #[test]
    fn implicit_ids_are_checked_against_explicit_ones() {
        let mut steps = vec![step("", "step", "p", "m"), step("n1", "step", "p", "m")];
        assert!(validate_steps(&steps).is_err());
        steps[1].id = "n2".into();
        assert!(validate_steps(&steps).is_ok());
    }

    #[test]
    fn step_cap_and_condition_predicate_are_enforced() {
        let mut steps: Vec<_> = (0..MAX_COMBO_STEPS)
            .map(|i| step(&format!("s{i}"), "step", "p", "m"))
            .collect();
        assert!(validate_steps(&steps).is_ok());
        steps.push(step("extra", "step", "p", "m"));
        assert!(validate_steps(&steps).is_err());
        let condition = vec![
            step("start", "start", "p", "m"),
            step("c", "condition", "", ""),
        ];
        assert!(validate_steps(&condition).is_err());
    }

    #[test]
    fn on_semantics_gate_steps_on_the_previous_outcome() {
        let mut always = step("s", "step", "p", "m");
        assert!(step_should_run(&always, None, ""));
        assert!(step_should_run(&always, Some(false), "boom"));
        always.on = vec!["success".into()];
        assert!(step_should_run(&always, None, ""));
        assert!(step_should_run(&always, Some(true), ""));
        assert!(!step_should_run(&always, Some(false), "boom"));
        always.on = vec!["error".into()];
        assert!(step_should_run(&always, Some(false), "boom"));
        assert!(!step_should_run(&always, Some(true), ""));
        always.on = vec!["quota".into()];
        assert!(step_should_run(&always, Some(false), "HTTP 429 rate limit"));
        assert!(!step_should_run(&always, Some(false), "HTTP 500"));
        always.on = vec!["*.x".into()];
        assert!(!step_should_run(&always, Some(false), "HTTP 500"));
    }

    #[test]
    fn quota_only_legacy_flag_follows_a_quota_failure() {
        let mut quota = step("s", "step", "p", "m");
        quota.quota_only = true;
        assert!(step_should_run(&quota, None, ""));
        assert!(!step_should_run(&quota, Some(true), ""));
        assert!(step_should_run(&quota, Some(false), "upstream 429"));
        assert!(!step_should_run(&quota, Some(false), "upstream 503"));
    }

    #[test]
    fn preview_handles_string_and_non_string_content() {
        assert_eq!(
            content_preview(&json!({"choices":[{"message":{"content":"hello"}}]})),
            "hello"
        );
        assert_eq!(
            content_preview(&json!({"choices":[{"message":{"content":[{"text":"x"}]}}]})),
            "[{\"text\":\"x\"}]"
        );
        assert!(content_preview(&json!({"error":"x"})).is_empty());
    }
}
