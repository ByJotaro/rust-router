//! YAML configuration schemas for the two Go daemons.
//!
//! These are wire/schema mirrors, not policy engines: defaults match the Go
//! `Default()` constructors, unknown keys are ignored like `yaml.v3`, and
//! save is atomic. Secrets stay `String` here; `ArouterConfig::redacted`
//! produces the shape the UI API may return.

mod arouter;
mod wrouter;

pub use arouter::*;
pub use wrouter::*;

use std::fs;
use std::io;
use std::path::Path;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("config io: {0}")]
    Io(#[from] io::Error),
    #[error("config yaml: {0}")]
    Yaml(#[from] serde_yaml::Error),
    #[error("invalid config: {0}")]
    Invalid(String),
}

pub(crate) fn read_to_string(path: &Path) -> Result<String, ConfigError> {
    Ok(fs::read_to_string(path)?)
}

/// Write via a sibling temp file + rename so a crash never truncates the
/// live config. Creates the parent directory when needed.
pub(crate) fn save_atomic(path: &Path, data: &[u8]) -> Result<(), ConfigError> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let tmp = path.with_extension(match path.extension().and_then(|s| s.to_str()) {
        Some(ext) => format!("{ext}.tmp"),
        None => "tmp".to_string(),
    });
    fs::write(&tmp, data)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600));
    }
    fs::rename(&tmp, path)?;
    Ok(())
}

/// Serde default for booleans whose Go zero-value is `true`.
pub(crate) fn true_bool() -> bool {
    true
}

/// True when a token is a known placeholder or shorter than `min`.
pub fn weak_token(value: &str, min: usize) -> bool {
    matches!(value, "" | "insecure-fallback-token" | "changeme" | "token") || value.len() < min
}
