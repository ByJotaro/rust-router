//! Login autostart for the Rust stack.
//!
//! Windows writes the same `HKCU\...\Run` value the cutover script records
//! (`rust-router-stack`). Linux writes a small XDG autostart `.desktop` file.
//! The panel only offers the toggle when the launcher script path was passed
//! with `--stack-script`; this keeps a demo or a relocated binary from editing
//! an unrelated login entry.

use std::path::{Path, PathBuf};
#[cfg(windows)]
use std::process::Command;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AutostartStatus {
    pub supported: bool,
    pub enabled: bool,
    pub detail: String,
}

#[cfg(windows)]
const RUN_KEY: &str = r"HKCU\Software\Microsoft\Windows\CurrentVersion\Run";
#[cfg(windows)]
const RUN_VALUE: &str = "rust-router-stack";

fn resolve_stack_script(path: Option<&str>) -> Result<PathBuf, String> {
    let path = path
        .filter(|p| !p.trim().is_empty())
        .ok_or_else(|| "launcher not configured; start the panel with --stack-script".to_owned())?;
    let path = PathBuf::from(path);
    if !path.is_file() {
        return Err(format!("launcher script not found: {}", path.display()));
    }
    Ok(path)
}

/// Path-safe command line for the Windows Run value. Paths with whitespace are
/// rejected instead of emitting a command Windows would split incorrectly.
#[cfg(windows)]
fn compose_windows_command(launcher: Option<&Path>, script: &Path) -> Result<String, String> {
    let script = script.to_string_lossy();
    if script.chars().any(char::is_whitespace) {
        return Err(
            "launcher path contains whitespace; move the repository or use RR_HIDDEN_LAUNCHER"
                .to_owned(),
        );
    }
    if let Some(launcher) = launcher {
        let launcher = launcher.to_string_lossy();
        if launcher.chars().any(char::is_whitespace) {
            return Err("hidden launcher path contains whitespace".to_owned());
        }
        Ok(format!(
            "wscript.exe //B //Nologo \"{launcher}\" \"powershell.exe -NoProfile -ExecutionPolicy Bypass -File {script} -NoPanel\""
        ))
    } else {
        Ok(format!(
            "powershell.exe -NoProfile -WindowStyle Hidden -ExecutionPolicy Bypass -File {script} -NoPanel"
        ))
    }
}

#[cfg(windows)]
fn hidden_launcher(script: &Path) -> Option<PathBuf> {
    if let Ok(path) = std::env::var("RR_HIDDEN_LAUNCHER") {
        if !path.trim().is_empty() {
            return Some(PathBuf::from(path));
        }
    }
    let candidate = script.parent()?.join("run_hidden.vbs");
    candidate.is_file().then_some(candidate)
}

#[cfg(windows)]
fn run_quiet(program: &str, args: &[&str]) -> Result<std::process::Output, String> {
    use std::os::windows::process::CommandExt;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    Command::new(program)
        .args(args)
        .creation_flags(CREATE_NO_WINDOW)
        .output()
        .map_err(|e| format!("{program}: {e}"))
}

#[cfg(windows)]
pub fn status(stack_script: Option<&str>) -> AutostartStatus {
    let script = match resolve_stack_script(stack_script) {
        Ok(path) => path,
        Err(detail) => {
            return AutostartStatus {
                supported: false,
                enabled: false,
                detail,
            }
        }
    };
    run_value_status(RUN_VALUE, &script)
}

#[cfg(windows)]
fn run_value_status(value: &str, script: &Path) -> AutostartStatus {
    let out = run_quiet("reg.exe", &["query", RUN_KEY, "/v", value]);
    let enabled = out.map(|o| o.status.success()).unwrap_or(false);
    AutostartStatus {
        supported: true,
        enabled,
        detail: if enabled {
            format!("HKCU Run: {value}")
        } else {
            format!("not registered: {}", script.display())
        },
    }
}

#[cfg(windows)]
fn set_enabled_for(
    value: &str,
    stack_script: &str,
    enabled: bool,
) -> Result<AutostartStatus, String> {
    let script = resolve_stack_script(Some(stack_script))?;
    if enabled {
        let command = compose_windows_command(hidden_launcher(&script).as_deref(), &script)?;
        let out = run_quiet(
            "reg.exe",
            &[
                "add", RUN_KEY, "/v", value, "/t", "REG_SZ", "/d", &command, "/f",
            ],
        )?;
        if !out.status.success() {
            return Err(format!(
                "reg add failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            ));
        }
    } else {
        let out = run_quiet("reg.exe", &["delete", RUN_KEY, "/v", value, "/f"])?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            if !stderr.contains("unable to find") && !stderr.contains("не удалось найти")
            {
                return Err(format!("reg delete failed: {}", stderr.trim()));
            }
        }
    }
    Ok(run_value_status(value, &script))
}

#[cfg(windows)]
pub fn set_enabled(stack_script: &str, enabled: bool) -> Result<AutostartStatus, String> {
    set_enabled_for(RUN_VALUE, stack_script, enabled)
}

/// XDG autostart path. Kept platform-neutral so Windows CI compiles and tests
/// the exact Linux `.desktop` target instead of trusting cfg-only code.
pub fn xdg_autostart_file(config_home: Option<&Path>, home: Option<&Path>) -> PathBuf {
    let base = config_home
        .map(Path::to_path_buf)
        .or_else(|| home.map(|h| h.join(".config")))
        .unwrap_or_else(|| PathBuf::from(".config"));
    base.join("autostart").join("rust-router-stack.desktop")
}

#[cfg(not(windows))]
fn autostart_file() -> PathBuf {
    xdg_autostart_file(
        std::env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .as_deref(),
        std::env::var_os("HOME").map(PathBuf::from).as_deref(),
    )
}

/// XDG desktop entry body. Pure and cross-platform so the Linux launch path
/// (Exec/--no-panel/Terminal=false) is verified by `cargo test` on Windows too.
pub fn desktop_entry(script: &Path) -> String {
    let exec = format!("/bin/sh \"{}\" --no-panel", script.display());
    format!(
        "[Desktop Entry]\nType=Application\nName=rust-router\nComment=One-process Rust router stack\nExec={exec}\nTerminal=false\nX-GNOME-Autostart-enabled=true\n"
    )
}

#[cfg(not(windows))]
pub fn status(stack_script: Option<&str>) -> AutostartStatus {
    let script = match resolve_stack_script(stack_script) {
        Ok(path) => path,
        Err(detail) => {
            return AutostartStatus {
                supported: false,
                enabled: false,
                detail,
            }
        }
    };
    let file = autostart_file();
    let enabled = file.is_file();
    AutostartStatus {
        supported: true,
        enabled,
        detail: if enabled {
            format!("XDG autostart: {}", file.display())
        } else {
            format!("not registered: {}", script.display())
        },
    }
}

#[cfg(not(windows))]
pub fn set_enabled(stack_script: &str, enabled: bool) -> Result<AutostartStatus, String> {
    let script = resolve_stack_script(Some(stack_script))?;
    let file = autostart_file();
    if enabled {
        if let Some(parent) = file.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("create {}: {e}", parent.display()))?;
        }
        std::fs::write(&file, desktop_entry(&script))
            .map_err(|e| format!("write {}: {e}", file.display()))?;
    } else if file.exists() {
        std::fs::remove_file(&file).map_err(|e| format!("remove {}: {e}", file.display()))?;
    }
    Ok(status(Some(stack_script)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn desktop_entry_has_exec_and_no_terminal() {
        let text = desktop_entry(Path::new("/opt/rust-router/scripts/start-rust-stack.sh"));
        assert!(text
            .contains("Exec=/bin/sh \"/opt/rust-router/scripts/start-rust-stack.sh\" --no-panel"));
        assert!(text.contains("Terminal=false"));
        assert!(text.contains("[Desktop Entry]"));
    }

    #[test]
    fn xdg_path_prefers_config_home_then_home() {
        let config = Path::new("/tmp/xdg");
        let home = Path::new("/home/user");
        assert_eq!(
            xdg_autostart_file(Some(config), Some(home)),
            Path::new("/tmp/xdg/autostart/rust-router-stack.desktop")
        );
        assert_eq!(
            xdg_autostart_file(None, Some(home)),
            Path::new("/home/user/.config/autostart/rust-router-stack.desktop")
        );
        assert_eq!(
            xdg_autostart_file(None, None),
            Path::new(".config/autostart/rust-router-stack.desktop")
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_command_quotes_hidden_launcher() {
        use super::compose_windows_command;
        let command = compose_windows_command(
            Some(Path::new("scripts/run_hidden.vbs")),
            Path::new("scripts/start-rust-stack.ps1"),
        )
        .unwrap();
        assert!(command.starts_with("wscript.exe //B //Nologo"));
        assert!(command.contains("start-rust-stack.ps1 -NoPanel"));
        assert!(command.contains("powershell.exe -NoProfile"));
    }

    #[cfg(windows)]
    #[test]
    fn windows_command_rejects_spaces() {
        use super::compose_windows_command;
        assert!(compose_windows_command(None, Path::new(r"D:\bad path\start.ps1")).is_err());
    }

    #[cfg(windows)]
    #[test]
    fn windows_status_reads_the_real_launcher() {
        let script = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../scripts/start-rust-stack.ps1"
        );
        let status = super::status(Some(script));
        assert!(status.supported, "{}", status.detail);
        assert!(status.detail.contains("HKCU") || status.detail.contains("not registered"));
    }

    #[cfg(windows)]
    #[test]
    fn windows_toggle_writes_and_removes_a_unique_value() {
        let script = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../scripts/start-rust-stack.ps1"
        );
        let value = format!("rust-router-stack-selftest-{}", std::process::id());
        let enabled = super::set_enabled_for(&value, script, true).expect("enable");
        assert!(enabled.enabled, "{}", enabled.detail);
        let disabled = super::set_enabled_for(&value, script, false).expect("disable");
        assert!(!disabled.enabled, "{}", disabled.detail);
    }
}
