//! Bypass-panel state: identity catalog, manual run form, live lanes/rows.
//!
//! The bypass is a manual emergency enumeration: the panel never starts it on
//! its own. Run is disabled while a run is active, when the catalog has not
//! loaded, or when no model is selected.

use serde::Deserialize;

use crate::model::{BypassCatalogItem, BypassState, UiAction};

#[derive(Clone, Debug, Default)]
pub struct BypassUi {
    pub fresh: u32,
    pub model: String,
    pub all_params: bool,
    pub apply_id: String,
    pub notice: Option<String>,
    /// The manual sweep is an emergency tool, not the page's primary content.
    /// Keep it collapsed so the pool KPIs and tables are visible on arrival.
    pub open: bool,
    /// Last gateway error for a Bypass action. Rendered in the panel card so a
    /// refused sweep or apply is visible next to the controls, not only in the
    /// window-wide status strip.
    pub error: Option<String>,
    pub requested_catalog: bool,
    pub requested_state: bool,
}

impl BypassUi {
    pub fn new() -> Self {
        Self {
            fresh: 8,
            ..Self::default()
        }
    }

    /// Seed the run form once from the live state/active identity.
    pub fn adopt(&mut self, state: &BypassState, fallback_model: &str) {
        if self.model.is_empty() {
            if !state.active.model.is_empty() {
                self.model = state.active.model.clone();
            } else {
                self.model = fallback_model.to_owned();
            }
        }
        if !state.rows.is_empty()
            && (self.apply_id.is_empty() || !state.rows.iter().any(|row| row.id == self.apply_id))
        {
            self.apply_id = state.rows[0].id.clone();
        }
        if !state.catalog.is_empty() {
            self.requested_catalog = true;
        }
    }

    pub fn can_run(&self, state: &BypassState) -> Result<(), String> {
        if state.running {
            return Err("bypass is already running".to_owned());
        }
        if self.model.trim().is_empty() {
            return Err("model is required".to_owned());
        }
        if state.catalog.is_empty() {
            return Err("catalog is empty: load the bypass catalog first".to_owned());
        }
        Ok(())
    }

    pub fn run_action(&self, state: &BypassState) -> Result<UiAction, String> {
        self.can_run(state)?;
        Ok(UiAction::BypassRun {
            fresh: self.fresh.max(1),
            model: self.model.trim().to_owned(),
            all_params: self.all_params,
        })
    }

    pub fn apply_action(&self) -> Result<UiAction, String> {
        if self.apply_id.trim().is_empty() {
            return Err("select a winner row first".to_owned());
        }
        Ok(UiAction::BypassApply {
            id: self.apply_id.trim().to_owned(),
        })
    }

    pub fn reset_action(&self) -> UiAction {
        UiAction::BypassReset
    }

    pub fn apply_catalog(&mut self, data: &serde_json::Value) {
        match parse_catalog(data) {
            Ok(catalog) => {
                self.error = None;
                self.notice = if catalog.is_empty() {
                    Some("catalog is empty".to_owned())
                } else {
                    Some(format!("{} catalog variants", catalog.len()))
                };
                self.requested_catalog = true;
                // A catalog-only answer is merged by the caller's snapshot;
                // keep the notice so an empty catalog is not silent.
                let _ = catalog;
            }
            Err(err) => self.error = Some(err),
        }
    }

    pub fn apply_state(&mut self, data: &serde_json::Value) -> Result<BypassState, String> {
        let state = parse_state(data)?;
        self.error = None;
        self.adopt(&state, "");
        self.requested_state = true;
        Ok(state)
    }
}

/// Accept `{catalog:[...]}` or a bare array.
pub fn parse_catalog(data: &serde_json::Value) -> Result<Vec<BypassCatalogItem>, String> {
    #[derive(Deserialize, Default)]
    #[serde(default)]
    struct Wire {
        catalog: Vec<BypassCatalogItem>,
    }
    if data.is_array() {
        return serde_json::from_value(data.clone())
            .map_err(|err| format!("bypass_catalog: {err}"));
    }
    let wire: Wire =
        serde_json::from_value(data.clone()).map_err(|err| format!("bypass_catalog: {err}"))?;
    Ok(wire.catalog)
}

/// Accept a whole `BypassState` or `{bypass:{...}}`.
pub fn parse_state(data: &serde_json::Value) -> Result<BypassState, String> {
    #[derive(Deserialize, Default)]
    #[serde(default)]
    struct Wire {
        bypass: Option<BypassState>,
    }
    if let Ok(wire) = serde_json::from_value::<Wire>(data.clone()) {
        if let Some(state) = wire.bypass {
            return Ok(state);
        }
    }
    serde_json::from_value(data.clone()).map_err(|err| format!("bypass_state: {err}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn state() -> BypassState {
        BypassState {
            catalog: vec![BypassCatalogItem {
                id: "k1".into(),
                label: "kit".into(),
                ..BypassCatalogItem::default()
            }],
            ..BypassState::default()
        }
    }

    #[test]
    fn run_is_disabled_without_catalog_or_model() {
        let mut ui = BypassUi::new();
        let mut live = state();
        assert!(ui.can_run(&live).is_err(), "model empty");
        ui.model = "muse".into();
        live.catalog.clear();
        assert!(ui.can_run(&live).is_err(), "catalog empty");
        live.catalog.push(BypassCatalogItem::default());
        assert!(ui.can_run(&live).is_ok());
        live.running = true;
        assert!(ui.can_run(&live).is_err(), "already running");
    }

    #[test]
    fn run_action_serializes_contract_fields() {
        let ui = BypassUi {
            fresh: 8,
            model: "deepseek-v4.1-flash-free".into(),
            all_params: true,
            ..BypassUi::new()
        };
        let action = ui.run_action(&state()).unwrap();
        let value = serde_json::to_value(action).unwrap();
        assert_eq!(value["action"], "bypass_run");
        assert_eq!(value["fresh"], 8);
        assert_eq!(value["model"], "deepseek-v4.1-flash-free");
        assert_eq!(value["all_params"], true);
    }

    #[test]
    fn catalog_and_state_parse_both_envelopes() {
        let catalog = parse_catalog(&json!([{"id": "a", "label": "A"}])).unwrap();
        assert_eq!(catalog[0].id, "a");
        let state = parse_state(&json!({"bypass": {"running": true, "phase": "probing"}})).unwrap();
        assert!(state.running);
        assert_eq!(state.phase, "probing");
        let state =
            parse_state(&json!({"catalog": [{"id": "b"}], "rows": [{"id": "r1"}]})).unwrap();
        assert_eq!(state.catalog[0].id, "b");
        assert_eq!(state.rows[0].id, "r1");
    }

    #[test]
    fn gateway_run_envelope_parses_flat_state_and_plan() {
        // Shape returned by `Gateway::bypass_run_options_action`: the panel's
        // flat BypassState plus `plan`/template metadata. Unknown keys must not
        // break the panel and the `plan` must stay out of the typed state.
        let data = json!({
            "running": true,
            "phase": "starting",
            "started_at": "2026-12-12T01:36:00Z",
            "finished_at": "",
            "fresh": 4,
            "all_params": false,
            "catalog": [{"id": "current", "label": "current identity"}],
            "active": {"tool_kit": "camel", "ua": "opencode/latest", "session": "", "model": "mock-text"},
            "lanes": [],
            "rows": [],
            "error": "",
            "plan": {"fresh": 4, "model": "mock-text", "variants": 8, "feature_enabled": true},
            "template": null,
            "default_model": "deepseek-v4.1-flash-free",
            "feature_enabled": true,
            "recipe": "base -> variant -> base"
        });
        let state = parse_state(&data).unwrap();
        assert!(state.running);
        assert_eq!(state.phase, "starting");
        assert_eq!(state.fresh, 4);
        assert_eq!(state.active.model, "mock-text");
        assert_eq!(state.catalog[0].id, "current");

        // A refused run keeps the gateway's error in the panel model.
        let mut ui = BypassUi::new();
        ui.error = Some("no gate provider serves model mock-text".into());
        ui.apply_state(&data).unwrap();
        assert!(ui.error.is_none(), "a parsed state clears the stale error");
    }

    #[test]
    fn adopt_replaces_a_stale_winner_selection() {
        let mut ui = BypassUi::new();
        ui.apply_id = "old-row".into();
        let state = BypassState {
            rows: vec![crate::model::BypassRow {
                id: "new-row".into(),
                ..crate::model::BypassRow::default()
            }],
            ..BypassState::default()
        };
        ui.adopt(&state, "m");
        assert_eq!(ui.apply_id, "new-row", "apply must target a live row");
    }

    #[test]
    fn apply_requires_a_winner() {
        let mut ui = BypassUi::new();
        assert!(ui.apply_action().is_err());
        ui.apply_id = "row-2".into();
        let value = serde_json::to_value(ui.apply_action().unwrap()).unwrap();
        assert_eq!(value["action"], "bypass_apply");
        assert_eq!(value["id"], "row-2");
    }
}
