//! Config-screen state: redacted YAML editor with dirty tracking and honest
//! save errors. The daemon never sends unredacted secrets, so the panel never
//! displays more than `config_yaml`.

use crate::model::UiAction;

#[derive(Clone, Debug, Default)]
pub struct ConfigState {
    pub text: String,
    pub synced: bool,
    pub dirty: bool,
    pub error: Option<String>,
    pub notice: Option<String>,
    pub confirm_reload: bool,
    /// Loading from the daemon throws away unsaved edits too, so it gets the
    /// same explicit second click as "Reload from disk".
    pub confirm_daemon_load: bool,
    pub saving: bool,
}

impl ConfigState {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adopt the redacted YAML unless the user has unsaved edits.
    pub fn sync_from_snapshot(&mut self, yaml: &str) {
        if self.dirty {
            return;
        }
        if yaml != self.text {
            self.text = yaml.to_owned();
        }
        self.synced = true;
        self.error = None;
    }

    pub fn edit(&mut self, text: String) {
        if text != self.text {
            self.text = text;
            self.dirty = true;
            self.notice = None;
        }
    }

    /// Local structural check before asking the daemon to apply the config.
    /// This is deliberately not a fake YAML validator: it rejects only input
    /// that cannot be a mapping (empty or no `key:` lines).
    pub fn validate(&self) -> Result<(), String> {
        let trimmed = self.text.trim();
        if trimmed.is_empty() {
            return Err("config is empty".to_owned());
        }
        if !trimmed.contains(':') && !trimmed.starts_with('{') {
            return Err("config does not look like YAML (no `key:` entries)".to_owned());
        }
        Ok(())
    }

    pub fn save_action(&self) -> Result<UiAction, String> {
        self.validate()?;
        Ok(UiAction::SaveConfig {
            config: self.text.clone(),
        })
    }

    pub fn reload_action(&self) -> UiAction {
        UiAction::ReloadConfig
    }

    pub fn saved(&mut self) {
        self.dirty = false;
        self.saving = false;
        self.confirm_reload = false;
        self.confirm_daemon_load = false;
    }

    pub fn save_failed(&mut self, message: impl Into<String>) {
        self.saving = false;
        self.error = Some(message.into());
        // Keep the editor content: an error must stay visible and fixable.
        self.dirty = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dirty_state_tracks_edits_and_snapshot_sync() {
        let mut state = ConfigState::new();
        state.sync_from_snapshot("providers:\n  p: {}\n");
        assert!(!state.dirty);
        state.edit("providers:\n  p:\n    base_url: x\n".to_owned());
        assert!(state.dirty);
        state.sync_from_snapshot("providers:\n  p: {}\n");
        assert_eq!(state.text, "providers:\n  p:\n    base_url: x\n");
        assert!(state.dirty, "unsaved edit survives a snapshot refresh");
    }

    #[test]
    fn validation_and_save_action() {
        let mut state = ConfigState::new();
        assert!(state.validate().is_err());
        state.text = "not yaml".to_owned();
        assert!(state.validate().is_err());
        state.text = "providers: {}\n".to_owned();
        let action = state.save_action().unwrap();
        let value = serde_json::to_value(action).unwrap();
        assert_eq!(value["action"], "save_config");
        assert_eq!(value["config"], "providers: {}\n");
    }

    #[test]
    fn save_failure_keeps_text_and_dirty() {
        let mut state = ConfigState::new();
        state.text = "providers: {}\n".to_owned();
        state.dirty = true;
        state.save_failed("invalid config: unknown key");
        assert!(state.dirty);
        assert_eq!(state.text, "providers: {}\n");
        assert!(state.error.unwrap().contains("unknown key"));
    }
}
