//! Combo-chain presets edited by the panel.
//!
//! One row per named chain. `steps_json` stores the full graph so the editor
//! can round-trip `id/kind/on/to/stop/quota_only/params` without a lossy
//! column-per-field mapping. Validation of graph shape lives in the gateway
//! (`rr_gateway::combos`) because it needs the live provider table; this
//! module only parses and persists.

use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};

use crate::clock::now_rfc3339;
use crate::db::{Result, Store, StoreError};

/// One node of a combo chain. Legacy presets carry only `provider` + `model`
/// (an empty `kind` means `step`); graph presets add routing fields.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ComboStep {
    pub id: String,
    /// `start` | `step` | `condition` | `finish` (empty means `step`).
    pub kind: String,
    pub provider: String,
    pub model: String,
    /// Error classes a condition edge reacts to, or the on-gate of a step.
    pub on: Vec<String>,
    /// Forward jump target id. Backward jumps are rejected by validation.
    pub to: String,
    pub stop: bool,
    /// Legacy quota-gate flag; `params.quota_only` and `on: [quota]` also count.
    pub quota_only: bool,
    /// Editor pass-through parameters.
    pub params: serde_json::Value,
}

impl ComboStep {
    pub fn is_condition(&self) -> bool {
        self.kind.trim() == "condition"
    }

    pub fn is_finish(&self) -> bool {
        self.kind.trim() == "finish"
    }

    pub fn is_start(&self) -> bool {
        self.kind.trim() == "start"
    }

    /// `quota_only` in any of its three historical spellings.
    pub fn quota_only_effective(&self) -> bool {
        if self.quota_only {
            return true;
        }
        if self.on.len() == 1 && self.on[0].eq_ignore_ascii_case("quota") {
            return true;
        }
        self.params
            .get("quota_only")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
    }

    /// Whether this node performs an upstream attempt.
    pub fn executes(&self) -> bool {
        match self.kind.trim() {
            "condition" | "finish" => false,
            "start" => !self.provider.trim().is_empty(),
            _ => true,
        }
    }
}

/// Stored preset row.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ComboPreset {
    pub id: i64,
    pub name: String,
    pub model: String,
    pub steps_json: String,
    pub created_at: String,
    pub updated_at: String,
}

impl ComboPreset {
    pub fn steps(&self) -> Result<Vec<ComboStep>> {
        parse_combo_steps(&self.steps_json)
    }
}

/// Decode stored steps JSON. Empty input yields an empty list.
pub fn parse_combo_steps(raw: &str) -> Result<Vec<ComboStep>> {
    if raw.trim().is_empty() {
        return Ok(Vec::new());
    }
    serde_json::from_str(raw).map_err(StoreError::from)
}

/// Encode steps for storage. An empty slice is stored as `[]`.
pub fn combo_steps_json(steps: &[ComboStep]) -> Result<String> {
    Ok(serde_json::to_string(steps)?)
}

const COMBO_SELECT: &str =
    "SELECT id, name, model, steps_json, created_at, updated_at FROM combo_presets";

fn map_combo(row: &rusqlite::Row<'_>) -> rusqlite::Result<ComboPreset> {
    Ok(ComboPreset {
        id: row.get(0)?,
        name: row.get(1)?,
        model: row.get(2)?,
        steps_json: row.get(3)?,
        created_at: row.get(4)?,
        updated_at: row.get(5)?,
    })
}

impl Store {
    /// All presets, newest edited first.
    pub fn combo_presets(&self) -> Result<Vec<ComboPreset>> {
        let mut stmt = self
            .conn()
            .prepare(&format!("{COMBO_SELECT} ORDER BY updated_at DESC, id DESC"))?;
        let rows = stmt.query_map([], map_combo)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    pub fn combo_preset(&self, id: i64) -> Result<Option<ComboPreset>> {
        self.conn()
            .query_row(
                &format!("{COMBO_SELECT} WHERE id=?"),
                params![id],
                map_combo,
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn combo_preset_by_name(&self, name: &str) -> Result<Option<ComboPreset>> {
        self.conn()
            .query_row(
                &format!("{COMBO_SELECT} WHERE name=?"),
                params![name.trim()],
                map_combo,
            )
            .optional()
            .map_err(Into::into)
    }

    /// Insert a preset, or replace the steps/model of the row with the same
    /// name. Returns the row id. The unique name is the editor's identity:
    /// repeated saves never duplicate a chain.
    pub fn save_combo_preset(&self, name: &str, model: &str, steps: &[ComboStep]) -> Result<i64> {
        let name = name.trim();
        let now = now_rfc3339();
        let steps_json = combo_steps_json(steps)?;
        self.conn().execute(
            "INSERT INTO combo_presets(name, model, steps_json, created_at, updated_at)
             VALUES(?,?,?,?,?)
             ON CONFLICT(name) DO UPDATE SET
                 model=excluded.model,
                 steps_json=excluded.steps_json,
                 updated_at=excluded.updated_at",
            params![name, model.trim(), steps_json, now, now],
        )?;
        self.conn()
            .query_row(
                "SELECT id FROM combo_presets WHERE name=?",
                params![name],
                |row| row.get(0),
            )
            .map_err(Into::into)
    }

    /// Update one preset by id. A rename onto another preset's name fails with
    /// the unique constraint instead of silently merging two chains.
    pub fn update_combo_preset(
        &self,
        id: i64,
        name: &str,
        model: &str,
        steps: &[ComboStep],
    ) -> Result<()> {
        let steps_json = combo_steps_json(steps)?;
        let changed = self.conn().execute(
            "UPDATE combo_presets SET name=?, model=?, steps_json=?, updated_at=? WHERE id=?",
            params![name.trim(), model.trim(), steps_json, now_rfc3339(), id],
        )?;
        if changed == 0 {
            return Err(StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows));
        }
        Ok(())
    }

    /// Delete one preset. Returns `false` when the id does not exist.
    pub fn delete_combo_preset(&self, id: i64) -> Result<bool> {
        Ok(self
            .conn()
            .execute("DELETE FROM combo_presets WHERE id=?", params![id])?
            > 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn steps() -> Vec<ComboStep> {
        vec![
            ComboStep {
                id: "start".into(),
                kind: "start".into(),
                provider: "p1".into(),
                model: "m1".into(),
                to: "cond".into(),
                ..ComboStep::default()
            },
            ComboStep {
                id: "cond".into(),
                kind: "condition".into(),
                on: vec!["quota".into()],
                to: "finish".into(),
                quota_only: true,
                ..ComboStep::default()
            },
            ComboStep {
                id: "finish".into(),
                kind: "finish".into(),
                stop: true,
                ..ComboStep::default()
            },
        ]
    }

    #[test]
    fn crud_round_trips_graph_fields_and_unique_names() {
        let store = Store::open_in_memory().unwrap();
        let id = store.save_combo_preset("fallback", "m1", &steps()).unwrap();
        let row = store.combo_preset(id).unwrap().expect("row");
        assert_eq!(row.name, "fallback");
        assert_eq!(row.model, "m1");
        let parsed = row.steps().unwrap();
        assert_eq!(parsed[1].kind, "condition");
        assert_eq!(parsed[1].to, "finish");
        assert!(parsed[1].quota_only_effective());

        // Saving the same name updates in place: no duplicate rows.
        let again = store.save_combo_preset("fallback", "m2", &steps()).unwrap();
        assert_eq!(again, id);
        assert_eq!(store.combo_presets().unwrap().len(), 1);
        assert_eq!(store.combo_preset(id).unwrap().unwrap().model, "m2");

        store
            .update_combo_preset(id, "renamed", "m3", &steps())
            .unwrap();
        assert_eq!(store.combo_preset(id).unwrap().unwrap().name, "renamed");
        assert!(store.delete_combo_preset(id).unwrap());
        assert!(!store.delete_combo_preset(id).unwrap());
        assert!(store.combo_presets().unwrap().is_empty());
    }

    #[test]
    fn rename_onto_an_existing_name_is_rejected() {
        let store = Store::open_in_memory().unwrap();
        let a = store.save_combo_preset("a", "m", &steps()).unwrap();
        store.save_combo_preset("b", "m", &steps()).unwrap();
        assert!(store.update_combo_preset(a, "b", "m", &steps()).is_err());
    }

    #[test]
    fn empty_steps_json_parses_as_empty_list() {
        assert!(parse_combo_steps("").unwrap().is_empty());
        assert!(parse_combo_steps("[]").unwrap().is_empty());
        assert!(parse_combo_steps("not json").is_err());
    }
}
