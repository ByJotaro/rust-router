//! Combo graph-preset editor state.
//!
//! The daemon models combos as a graph of `start|step|condition|finish` nodes,
//! not a linear pipeline: `on` lists error classes, `to` is a forward jump to
//! another node id, `stop` ends the combo and `quota_only` narrows a condition.
//! The editor is a table plus explicit validation; no canvas is required.

use serde::Deserialize;

use crate::model::{ComboStep, ComboView, UiAction};

pub const STEP_KINDS: [&str; 4] = ["start", "step", "condition", "finish"];
pub const CONDITION_CLASSES: [&str; 6] = [
    "quota",
    "auth",
    "network",
    "gate_terminal",
    "pool_exhausted",
    "*",
];
pub const REASONING_EFFORTS: [&str; 5] = ["off", "low", "medium", "high", "max"];

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ComboStepDraft {
    pub id: String,
    pub kind: String,
    pub provider: String,
    pub model: String,
    /// Comma/space separated error classes; `*` means any.
    pub on: String,
    pub to: String,
    pub stop: bool,
    pub quota_only: bool,
}

impl ComboStepDraft {
    pub fn from_step(step: &ComboStep) -> Self {
        Self {
            id: step.id.clone(),
            kind: if step.kind.is_empty() {
                "step".to_owned()
            } else {
                step.kind.clone()
            },
            provider: step.provider.clone(),
            model: step.model.clone(),
            on: step.on.join(", "),
            to: step.to.clone(),
            stop: step.stop,
            quota_only: step.quota_only,
        }
    }

    pub fn to_step(&self) -> ComboStep {
        ComboStep {
            id: self.id.trim().to_owned(),
            kind: self.kind.trim().to_owned(),
            provider: self.provider.trim().to_owned(),
            model: self.model.trim().to_owned(),
            on: split_list(&self.on),
            to: self.to.trim().to_owned(),
            stop: self.stop,
            quota_only: self.quota_only,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ComboDraft {
    pub id: String,
    pub name: String,
    pub model: String,
    pub steps: Vec<ComboStepDraft>,
}

impl ComboDraft {
    pub fn from_combo(combo: &ComboView) -> Self {
        Self {
            id: combo.id.clone(),
            name: combo.name.clone(),
            model: combo.model.clone(),
            steps: combo.steps.iter().map(ComboStepDraft::from_step).collect(),
        }
    }

    pub fn new_combo(index: usize) -> Self {
        Self {
            id: String::new(),
            name: format!("combo-{}", index + 1),
            model: String::new(),
            steps: vec![
                ComboStepDraft {
                    id: "start".to_owned(),
                    kind: "start".to_owned(),
                    ..ComboStepDraft::default()
                },
                ComboStepDraft {
                    id: "finish".to_owned(),
                    kind: "finish".to_owned(),
                    stop: true,
                    ..ComboStepDraft::default()
                },
            ],
        }
    }

    pub fn add_step(&mut self) {
        let id = format!("step-{}", self.steps.len() + 1);
        self.steps.push(ComboStepDraft {
            id,
            kind: "step".to_owned(),
            ..ComboStepDraft::default()
        });
    }

    pub fn remove_step(&mut self, index: usize) {
        if index < self.steps.len() {
            self.steps.remove(index);
        }
    }

    pub fn to_view(&self) -> ComboView {
        ComboView {
            id: self.id.trim().to_owned(),
            name: self.name.trim().to_owned(),
            model: self.model.trim().to_owned(),
            steps: self.steps.iter().map(ComboStepDraft::to_step).collect(),
            ..ComboView::default()
        }
    }

    /// Hard errors block saving; warnings are displayed but do not.
    pub fn validate(&self) -> Result<(), Vec<String>> {
        let mut errors = Vec::new();
        if self.name.trim().is_empty() {
            errors.push("name is required".to_owned());
        }
        if self.model.trim().is_empty() {
            errors.push("model is required".to_owned());
        }
        if self.steps.is_empty() {
            errors.push("at least one step is required".to_owned());
            return Err(errors);
        }
        let mut starts = 0usize;
        let mut ids: Vec<&str> = Vec::new();
        for (index, step) in self.steps.iter().enumerate() {
            let id = step.id.trim();
            let label = format!("step #{}", index + 1);
            if id.is_empty() {
                errors.push(format!("{label}: id is required"));
            } else if ids.contains(&id) {
                errors.push(format!("{label}: duplicate id `{id}`"));
            } else {
                ids.push(id);
            }
            let kind = step.kind.trim();
            if !STEP_KINDS.contains(&kind) {
                errors.push(format!(
                    "{label}: unknown kind `{kind}` (want start|step|condition|finish)"
                ));
            }
            if kind == "start" {
                starts += 1;
            }
            if kind == "condition" && split_list(&step.on).is_empty() {
                errors.push(format!("{label}: condition needs at least one `on` class"));
            }
        }
        if starts != 1 {
            errors.push(format!(
                "exactly one start step is required (found {starts})"
            ));
        }
        for (index, step) in self.steps.iter().enumerate() {
            let to = step.to.trim();
            if !to.is_empty() && !ids.contains(&to) {
                errors.push(format!(
                    "step #{}: `to` references unknown id `{to}`",
                    index + 1
                ));
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }

    pub fn warnings(&self) -> Vec<String> {
        let mut warnings = Vec::new();
        for (index, step) in self.steps.iter().enumerate() {
            let kind = step.kind.trim();
            if kind != "finish" && step.to.trim().is_empty() && !step.stop {
                warnings.push(format!(
                    "step #{} has no `to` and no `stop`: this branch dead-ends",
                    index + 1
                ));
            }
        }
        if !self
            .steps
            .iter()
            .any(|step| step.kind.trim() == "finish" || step.stop)
        {
            warnings.push("no finish node and no stopping step".to_owned());
        }
        warnings
    }
}

#[derive(Clone, Debug, Default)]
pub struct ComboTestResult {
    pub ok: bool,
    pub message: String,
    pub data: String,
}

#[derive(Clone, Debug, Default)]
pub struct CombosState {
    pub items: Vec<ComboView>,
    /// Preset picked on the list page; the route card, its "Тест" button and
    /// the test-result panel all read this one selection.
    pub selected: Option<String>,
    pub loaded: bool,
    pub loading: bool,
    pub error: Option<String>,
    pub notice: Option<String>,
    pub draft: Option<ComboDraft>,
    pub draft_errors: Vec<String>,
    pub test_result: Option<ComboTestResult>,
    pub confirm_delete: Option<String>,
}

impl CombosState {
    pub fn apply_list(&mut self, data: &serde_json::Value) {
        match parse_combos(data) {
            Ok(items) => {
                self.items = items;
                self.loaded = true;
                self.loading = false;
                self.error = None;
            }
            Err(err) => {
                self.loading = false;
                self.error = Some(err);
            }
        }
    }

    pub fn begin_new(&mut self) {
        self.draft = Some(ComboDraft::new_combo(self.items.len()));
        self.draft_errors.clear();
        self.test_result = None;
    }

    pub fn begin_edit(&mut self, id: &str) {
        if let Some(combo) = self.items.iter().find(|combo| combo.id == id) {
            self.draft = Some(ComboDraft::from_combo(combo));
            self.draft_errors.clear();
            self.test_result = None;
        }
    }

    pub fn validate_draft(&mut self) -> bool {
        let Some(draft) = &self.draft else {
            self.draft_errors = vec!["no combo draft".to_owned()];
            return false;
        };
        match draft.validate() {
            Ok(()) => {
                self.draft_errors.clear();
                true
            }
            Err(errors) => {
                self.draft_errors = errors;
                false
            }
        }
    }

    pub fn save_action(&mut self) -> Option<UiAction> {
        if !self.validate_draft() {
            return None;
        }
        self.draft.as_ref().map(|draft| UiAction::ComboSave {
            combo: draft.to_view(),
        })
    }

    pub fn test_action(&mut self) -> Option<UiAction> {
        if !self.validate_draft() {
            return None;
        }
        let draft = self.draft.as_ref()?;
        Some(UiAction::ComboTest {
            model: draft.model.trim().to_owned(),
            steps: draft.steps.iter().map(ComboStepDraft::to_step).collect(),
        })
    }

    pub fn delete_action(&self, id: &str) -> UiAction {
        UiAction::ComboDelete { id: id.to_owned() }
    }
}

fn split_list(raw: &str) -> Vec<String> {
    raw.split([',', ';', ' ', '\n', '\r'])
        .map(str::trim)
        .filter(|piece| !piece.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Accept `{combos:[...]}` or a bare array; each row is a `ComboView`.
pub fn parse_combos(data: &serde_json::Value) -> Result<Vec<ComboView>, String> {
    #[derive(Deserialize, Default)]
    #[serde(default)]
    struct Wire {
        combos: Vec<ComboView>,
    }
    if data.is_array() {
        return serde_json::from_value(data.clone()).map_err(|err| format!("combo_list: {err}"));
    }
    let wire: Wire =
        serde_json::from_value(data.clone()).map_err(|err| format!("combo_list: {err}"))?;
    Ok(wire.combos)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn draft() -> ComboDraft {
        ComboDraft {
            id: "c1".into(),
            name: "fallback".into(),
            model: "muse".into(),
            steps: vec![
                ComboStepDraft {
                    id: "start".into(),
                    kind: "start".into(),
                    provider: "opencode".into(),
                    model: "muse".into(),
                    to: "cond".into(),
                    ..ComboStepDraft::default()
                },
                ComboStepDraft {
                    id: "cond".into(),
                    kind: "condition".into(),
                    on: "quota, auth".into(),
                    to: "finish".into(),
                    quota_only: true,
                    ..ComboStepDraft::default()
                },
                ComboStepDraft {
                    id: "finish".into(),
                    kind: "finish".into(),
                    stop: true,
                    ..ComboStepDraft::default()
                },
            ],
        }
    }

    #[test]
    fn graph_draft_roundtrips_exact_contract_fields() {
        let view = draft().to_view();
        let value = serde_json::to_value(&view.steps[1]).unwrap();
        assert_eq!(value["id"], "cond");
        assert_eq!(value["kind"], "condition");
        assert_eq!(value["on"], json!(["quota", "auth"]));
        assert_eq!(value["to"], "finish");
        assert_eq!(value["quota_only"], true);
        assert_eq!(value["stop"], false);

        let action = UiAction::ComboSave {
            combo: view.clone(),
        };
        let value = serde_json::to_value(action).unwrap();
        assert_eq!(value["action"], "combo_save");
        assert_eq!(value["combo"]["steps"][0]["kind"], "start");
        assert_eq!(value["combo"]["steps"][1]["on"][0], "quota");
    }

    #[test]
    fn validation_rejects_duplicate_ids_and_unknown_jumps() {
        let mut bad = draft();
        bad.steps[1].id = "start".into();
        bad.steps[0].to = "missing".into();
        let errors = bad.validate().unwrap_err();
        assert!(errors.iter().any(|e| e.contains("duplicate id")));
        assert!(errors.iter().any(|e| e.contains("unknown id")));
    }

    #[test]
    fn condition_requires_error_classes() {
        let mut bad = draft();
        bad.steps[1].on.clear();
        assert!(bad
            .validate()
            .unwrap_err()
            .iter()
            .any(|e| e.contains("needs at least one")));
    }

    #[test]
    fn step_add_remove_and_test_action() {
        let mut state = CombosState {
            draft: Some(draft()),
            ..Default::default()
        };
        state.draft.as_mut().unwrap().add_step();
        assert_eq!(state.draft.as_ref().unwrap().steps.len(), 4);
        state.draft.as_mut().unwrap().remove_step(3);
        assert_eq!(state.draft.as_ref().unwrap().steps.len(), 3);
        let action = state.test_action().expect("valid test action");
        let value = serde_json::to_value(action).unwrap();
        assert_eq!(value["action"], "combo_test");
        assert_eq!(value["model"], "muse");
        assert_eq!(value["steps"].as_array().unwrap().len(), 3);
    }

    #[test]
    fn invalid_draft_blocks_save() {
        let mut state = CombosState::default();
        state.begin_new();
        state.draft.as_mut().unwrap().name.clear();
        assert!(state.save_action().is_none());
        assert!(!state.draft_errors.is_empty());
    }

    #[test]
    fn combo_list_parses_object_and_array() {
        let items =
            parse_combos(&json!({"combos": [{"id": "c", "name": "n", "steps": []}]})).unwrap();
        assert_eq!(items.len(), 1);
        let items = parse_combos(&json!([{"id": "d"}])).unwrap();
        assert_eq!(items[0].id, "d");
    }
}
