//! WARP account registry for the control API.
//!
//! On-disk contract matches the Go daemon: `accounts/<id>/{reg,conf,meta}.json`
//! per registration, plus a shared engine slot directory (`identity/`) that
//! `activate` refreshes atomically. Rotation mode is persisted in
//! `<data-root>/state.json` so a restart keeps the configured cadence.
//!
//! Auto-rotation follows Go `service.go` (`startRotate`/`SwapIP`): any
//! non-manual mode with a positive interval advances to the next account,
//! wrapping around, and skips ticks while a registration job is running.

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rr_pool::api::{AccountRegistry, AccountView, ProgressFn};
use rr_pool::Control;
use serde::Deserialize;

const MAX_ACCOUNTS: usize = 1000;

#[derive(Clone, Debug, Default, Deserialize)]
struct PersistedState {
    #[serde(default)]
    active_account_id: String,
    #[serde(default)]
    rotate_mode: String,
    #[serde(default)]
    rotate_interval_s: i64,
}

struct RegistryState {
    active: String,
    rotate_mode: String,
    rotate_interval_s: i64,
}

pub type RotateHook = Arc<dyn Fn() -> Result<usize, String> + Send + Sync>;

struct RegistryCore {
    accounts_dir: PathBuf,
    slot_dir: PathBuf,
    state_path: PathBuf,
    state: Mutex<RegistryState>,
    cv: Condvar,
    registering: AtomicUsize,
    stop: AtomicBool,
    /// Reconnects the serving pool lanes after an automatic account swap.
    /// Go `SwapIP` re-establishes the tunnel when the engine is running; a
    /// bare `active_account_id` flip would leave lanes on the old identity.
    rotate_hook: Mutex<Option<RotateHook>>,
}

pub struct WarpAccountRegistry {
    core: Arc<RegistryCore>,
}

impl WarpAccountRegistry {
    /// Dormant registry (tests, tools): persisted state is honoured but no
    /// ticker is started.
    #[allow(dead_code)]
    pub fn new(accounts_dir: PathBuf, slot_dir: PathBuf, state_path: PathBuf) -> Self {
        Self::build(accounts_dir, slot_dir, state_path, "manual", 0)
    }

    /// Runtime registry: seeds first-run rotation from config, activates the
    /// first account when none is active, and starts the auto-rotation ticker.
    pub fn new_runtime(
        accounts_dir: PathBuf,
        slot_dir: PathBuf,
        state_path: PathBuf,
        seed_mode: &str,
        seed_interval_s: i64,
        control: Arc<Control>,
    ) -> Self {
        let registry = Self::build(
            accounts_dir,
            slot_dir,
            state_path,
            seed_mode,
            seed_interval_s,
        );
        if let Err(err) = registry.core.ensure_active() {
            control.record_activity("accounts.activate", "startup", false, &err);
        }
        let core = registry.core.clone();
        let thread_core = core.clone();
        let spawned = std::thread::Builder::new()
            .name("account-rotate".to_string())
            .spawn(move || rotation_loop(thread_core, control));
        if let Err(err) = spawned {
            core.state
                .lock()
                .map(|mut state| state.rotate_mode = "manual".to_string())
                .ok();
            tracing::warn!(error = %err, "auto-rotation ticker failed to start; mode forced to manual");
        }
        registry
    }

    fn build(
        accounts_dir: PathBuf,
        slot_dir: PathBuf,
        state_path: PathBuf,
        seed_mode: &str,
        seed_interval_s: i64,
    ) -> Self {
        let has_state = state_path.is_file();
        let persisted = fs::read(&state_path)
            .ok()
            .and_then(|raw| serde_json::from_slice::<PersistedState>(&raw).ok())
            .unwrap_or_default();
        let mut mode = if has_state {
            persisted.rotate_mode
        } else {
            String::new()
        };
        let mut interval = if has_state {
            persisted.rotate_interval_s.max(0)
        } else {
            0
        };
        if mode.is_empty() {
            let seed_mode = seed_mode.trim();
            if !seed_mode.is_empty() && seed_mode != "manual" {
                mode = seed_mode.to_string();
                interval = seed_interval_s.max(0);
            } else {
                mode = "manual".to_string();
            }
        }
        Self {
            core: Arc::new(RegistryCore {
                accounts_dir,
                slot_dir,
                state_path,
                state: Mutex::new(RegistryState {
                    active: persisted.active_account_id,
                    rotate_mode: mode,
                    rotate_interval_s: interval,
                }),
                cv: Condvar::new(),
                registering: AtomicUsize::new(0),
                stop: AtomicBool::new(false),
                rotate_hook: Mutex::new(None),
            }),
        }
    }

    /// Install the callback that redraws serving pool lanes after a swap.
    /// Kept separate from construction so the ticker (started here) cannot
    /// deadlock on the manager it is about to rotate.
    pub fn set_rotate_hook(&self, hook: RotateHook) {
        match self.core.rotate_hook.lock() {
            Ok(mut slot) => *slot = Some(hook),
            Err(_) => tracing::warn!("account registry rotate hook lock poisoned"),
        }
    }
}

impl Drop for WarpAccountRegistry {
    fn drop(&mut self) {
        self.core.stop.store(true, Ordering::SeqCst);
        self.core.cv.notify_all();
    }
}

impl RegistryCore {
    fn registration_guard(&self) -> RegistrationGuard<'_> {
        self.registering.fetch_add(1, Ordering::SeqCst);
        RegistrationGuard {
            counter: &self.registering,
        }
    }

    fn persist(&self, state: &RegistryState) -> Result<(), String> {
        rr_pool::update_state_file(
            &self.state_path,
            &[
                (
                    "active_account_id",
                    serde_json::Value::String(state.active.clone()),
                ),
                (
                    "rotate_mode",
                    serde_json::Value::String(state.rotate_mode.clone()),
                ),
                (
                    "rotate_interval_s",
                    serde_json::json!(state.rotate_interval_s),
                ),
            ],
        )
    }

    fn existing(&self) -> usize {
        fs::read_dir(&self.accounts_dir)
            .map(|entries| {
                entries
                    .flatten()
                    .filter(|entry| {
                        let path = entry.path();
                        path.is_dir()
                            && path.join("reg.json").is_file()
                            && path.join("conf.json").is_file()
                    })
                    .count()
            })
            .unwrap_or(0)
    }

    fn activate_slot_files(&self, id: &str) -> Result<(), String> {
        if !valid_id(id) {
            return Err(format!("invalid account id {id:?}"));
        }
        let dir = self.accounts_dir.join(id);
        let reg = dir.join("reg.json");
        let conf = dir.join("conf.json");
        if !reg.is_file() {
            return Err(format!("account {id} not found"));
        }
        if !conf.is_file() {
            return Err(format!("account {id} incomplete"));
        }
        let reg_data = fs::read(&reg).map_err(|err| format!("read {}: {err}", reg.display()))?;
        let conf_data = fs::read(&conf).map_err(|err| format!("read {}: {err}", conf.display()))?;
        fs::create_dir_all(&self.slot_dir)
            .map_err(|err| format!("create slot {}: {err}", self.slot_dir.display()))?;
        let tmp_reg = self.slot_dir.join("reg.json.tmp");
        let tmp_conf = self.slot_dir.join("conf.json.tmp");
        fs::write(&tmp_reg, reg_data).map_err(|err| format!("write slot: {err}"))?;
        fs::write(&tmp_conf, conf_data).map_err(|err| {
            let _ = fs::remove_file(&tmp_reg);
            format!("write slot: {err}")
        })?;
        fs::rename(&tmp_reg, self.slot_dir.join("reg.json")).map_err(|err| {
            let _ = fs::remove_file(&tmp_conf);
            format!("activate slot: {err}")
        })?;
        fs::rename(&tmp_conf, self.slot_dir.join("conf.json"))
            .map_err(|err| format!("activate slot: {err}"))?;
        Ok(())
    }

    fn set_active_locked(&self, state: &mut RegistryState, id: &str) -> Result<(), String> {
        let previous = state.active.clone();
        state.active = id.to_string();
        if let Err(err) = self.persist(state) {
            state.active = previous;
            return Err(err);
        }
        Ok(())
    }

    fn ensure_active(&self) -> Result<Option<String>, String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "account registry lock poisoned".to_string())?;
        if !state.active.is_empty() {
            return Ok(Some(state.active.clone()));
        }
        let mut metas = rr_warp::list_accounts(&self.accounts_dir)
            .map_err(|err| format!("read accounts {}: {err}", self.accounts_dir.display()))?;
        metas.sort_by(|a, b| a.id.cmp(&b.id));
        let Some(first) = metas.first().map(|m| m.id.clone()) else {
            return Ok(None);
        };
        self.activate_slot_files(&first)?;
        self.set_active_locked(&mut state, &first)?;
        Ok(Some(first))
    }

    /// Activate the first account only when no identity is selected yet.
    fn activate_first_if_none(&self) -> Result<Option<String>, String> {
        {
            let state = self
                .state
                .lock()
                .map_err(|_| "account registry lock poisoned".to_string())?;
            if !state.active.is_empty() {
                return Ok(None);
            }
        }
        self.ensure_active()
    }

    fn swap_next(&self) -> Result<String, String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "account registry lock poisoned".to_string())?;
        let mut metas = rr_warp::list_accounts(&self.accounts_dir)
            .map_err(|err| format!("read accounts {}: {err}", self.accounts_dir.display()))?;
        metas.sort_by(|a, b| a.id.cmp(&b.id));
        if metas.len() < 2 {
            return Err("need at least 2 accounts to swap IP".to_string());
        }
        let active = state.active.clone();
        let mut next = metas[0].id.clone();
        for (index, meta) in metas.iter().enumerate() {
            if meta.id == active {
                if index + 1 < metas.len() {
                    next = metas[index + 1].id.clone();
                }
                break;
            }
        }
        self.activate_slot_files(&next)?;
        self.set_active_locked(&mut state, &next)?;
        Ok(next)
    }

    /// One automatic rotation step: swap the active account, then ask the
    /// serving pool to redraw its lanes onto the new identity. A hook
    /// failure is recorded but never rolls the active account back — the
    /// next enable/rotate retries the data plane with the new identity.
    fn rotate_once(&self, control: &Control) -> bool {
        let id = match self.swap_next() {
            Ok(id) => id,
            Err(err) => {
                control.record_activity("accounts.rotate", "auto", false, &err);
                return false;
            }
        };
        let hook = match self.rotate_hook.lock() {
            Ok(hook) => hook.clone(),
            Err(_) => {
                control.record_activity(
                    "accounts.rotate",
                    format!("auto active={id}"),
                    false,
                    "account registry rotate hook lock poisoned",
                );
                return false;
            }
        };
        let redrawn = match hook {
            Some(hook) => match hook() {
                Ok(count) => count,
                Err(err) => {
                    control.record_activity(
                        "accounts.rotate",
                        format!("auto active={id}"),
                        false,
                        &err,
                    );
                    return false;
                }
            },
            None => 0,
        };
        control.record_activity(
            "accounts.rotate",
            format!("auto active={id} redrawn={redrawn}"),
            true,
            "",
        );
        control.log_line(format!("auto-rotation activated account {id}"));
        true
    }
}

struct RegistrationGuard<'a> {
    counter: &'a AtomicUsize,
}

impl Drop for RegistrationGuard<'_> {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::SeqCst);
    }
}

fn rotation_loop(core: Arc<RegistryCore>, control: Arc<Control>) {
    loop {
        if core.stop.load(Ordering::SeqCst) {
            return;
        }
        let (mode, interval) = core
            .state
            .lock()
            .map(|state| (state.rotate_mode.clone(), state.rotate_interval_s))
            .unwrap_or_else(|_| ("manual".to_string(), 0));
        if mode == "manual" || interval <= 0 {
            let guard = match core.state.lock() {
                Ok(guard) => guard,
                Err(_) => return,
            };
            let _ = core
                .cv
                .wait_timeout(guard, Duration::from_secs(60))
                .map(|(guard, _)| drop(guard));
            continue;
        }
        let guard = match core.state.lock() {
            Ok(guard) => guard,
            Err(_) => return,
        };
        let (guard, outcome) =
            match core
                .cv
                .wait_timeout_while(guard, Duration::from_secs(interval as u64), |state| {
                    state.rotate_mode == mode && state.rotate_interval_s == interval
                }) {
                Ok(value) => value,
                Err(_) => return,
            };
        drop(guard);
        if core.stop.load(Ordering::SeqCst) {
            return;
        }
        if !outcome.timed_out() {
            // Mode/interval changed: recompute immediately.
            continue;
        }
        if core.registering.load(Ordering::SeqCst) > 0 {
            continue;
        }
        core.rotate_once(&control);
    }
}

fn valid_id(id: &str) -> bool {
    !id.is_empty() && !id.contains('/') && !id.contains('\\') && !id.contains("..")
}

#[derive(Deserialize)]
struct MetaFile {
    #[serde(default)]
    created_at: String,
    #[serde(default)]
    virtual_ip: String,
}

impl AccountRegistry for WarpAccountRegistry {
    fn list(&self) -> Result<Vec<AccountView>, String> {
        let active = self.active();
        let mut accounts = rr_warp::list_accounts(&self.core.accounts_dir)
            .map_err(|err| format!("read accounts {}: {err}", self.core.accounts_dir.display()))?
            .into_iter()
            .map(|account| {
                let meta = fs::read(account.path.join("meta.json"))
                    .ok()
                    .and_then(|raw| serde_json::from_slice::<MetaFile>(&raw).ok())
                    .unwrap_or(MetaFile {
                        created_at: String::new(),
                        virtual_ip: String::new(),
                    });
                AccountView {
                    active: account.id == active,
                    created_at: meta.created_at,
                    virtual_ip: if meta.virtual_ip.is_empty() {
                        account.virtual_ip.unwrap_or_default()
                    } else {
                        meta.virtual_ip
                    },
                    id: account.id,
                }
            })
            .collect::<Vec<_>>();
        accounts.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(accounts)
    }

    fn active(&self) -> String {
        self.core
            .state
            .lock()
            .map(|state| state.active.clone())
            .unwrap_or_default()
    }

    fn register(&self, count: usize, delay_s: u64, progress: ProgressFn) -> Result<usize, String> {
        if count == 0 {
            return Err("count must be at least 1".to_string());
        }
        let existing = self.core.existing();
        if existing + count > MAX_ACCOUNTS {
            return Err(format!("account limit reached ({MAX_ACCOUNTS})"));
        }
        fs::create_dir_all(&self.core.accounts_dir).map_err(|err| {
            format!(
                "create accounts dir {}: {err}",
                self.core.accounts_dir.display()
            )
        })?;
        let _guard = self.core.registration_guard();
        let mut created = 0usize;
        for index in 0..count {
            // Cloudflare returns 429/5xx during registration bursts. Go
            // retries three times with a linear backoff; giving up on the
            // first refusal turns a recoverable throttle into a dead job.
            let mut last_err = String::new();
            let mut identity = None;
            for attempt in 0..3u64 {
                if attempt > 0 {
                    std::thread::sleep(Duration::from_secs(30 * attempt));
                }
                match rr_warp::register_sync(&self.core.accounts_dir) {
                    Ok(value) => {
                        identity = Some(value);
                        break;
                    }
                    Err(err) => last_err = err.to_string(),
                }
            }
            let identity = identity
                .ok_or_else(|| format!("register account {}/{}: {last_err}", index + 1, count))?;
            if self.core.existing() > MAX_ACCOUNTS {
                return Err(format!("account limit reached ({MAX_ACCOUNTS})"));
            }
            created += 1;
            progress(
                (created * 100 / count) as i32,
                &format!("registered {}", short_id(&identity.id)),
            );
            if index + 1 < count {
                let delay = if delay_s > 0 {
                    Duration::from_secs(delay_s)
                } else {
                    // Go parity: stay under Cloudflare's per-IP registration
                    // limit with a jittered 20-60 s gap.
                    let jitter = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .map(|d| d.subsec_nanos() as u64 % 40)
                        .unwrap_or(0);
                    Duration::from_secs(20 + jitter)
                };
                std::thread::sleep(delay);
            }
        }
        // Go service.go RegisterAccounts: once the batch succeeds, activate
        // the first account when the registry has no active identity. Without
        // this a freshly provisioned daemon reports connected lanes while the
        // panel's active account is blank, and the next Swap IP has no origin.
        if let Err(err) = self.core.activate_first_if_none() {
            tracing::warn!(error = %err, "registered accounts but could not activate the first one");
        }
        Ok(created)
    }

    fn activate(&self, id: &str) -> Result<(), String> {
        let mut state = self
            .core
            .state
            .lock()
            .map_err(|_| "account registry lock poisoned".to_string())?;
        self.core.activate_slot_files(id)?;
        self.core.set_active_locked(&mut state, id)
    }

    fn delete(&self, id: &str) -> Result<(), String> {
        if !valid_id(id) {
            return Err(format!("invalid account id {id:?}"));
        }
        let dir = self.core.accounts_dir.join(id);
        if !dir.join("reg.json").is_file() {
            return Err(format!("account {id} not found"));
        }
        fs::remove_dir_all(&dir).map_err(|err| format!("delete account {id}: {err}"))?;
        let mut state = self
            .core
            .state
            .lock()
            .map_err(|_| "account registry lock poisoned".to_string())?;
        if state.active == id {
            state.active.clear();
        }
        self.core.persist(&state)
    }

    fn rotate(&self) -> (String, i64) {
        self.core
            .state
            .lock()
            .map(|state| (state.rotate_mode.clone(), state.rotate_interval_s))
            .unwrap_or_else(|_| ("manual".to_string(), 0))
    }

    fn set_rotate(&self, mode: &str, interval_s: u64) -> Result<(), String> {
        let normalized = match mode {
            "manual" => ("manual", 0),
            "interval" | "roundrobin" | "auto" => {
                if interval_s < 60 {
                    return Err("rotate interval must be at least 60s".to_string());
                }
                (mode, interval_s as i64)
            }
            other => {
                return Err(format!(
                    "unknown rotate mode {other:?} (want manual|interval|roundrobin|auto)"
                ))
            }
        };
        let mut state = self
            .core
            .state
            .lock()
            .map_err(|_| "account registry lock poisoned".to_string())?;
        let previous = (state.rotate_mode.clone(), state.rotate_interval_s);
        state.rotate_mode = normalized.0.to_string();
        state.rotate_interval_s = normalized.1;
        if let Err(err) = self.core.persist(&state) {
            state.rotate_mode = previous.0;
            state.rotate_interval_s = previous.1;
            return Err(err);
        }
        // Wake the ticker now: start, stop or retime without a restart.
        self.core.cv.notify_all();
        Ok(())
    }

    fn swap_next(&self) -> Result<String, String> {
        self.core.swap_next()
    }
}

fn short_id(id: &str) -> &str {
    id.get(..8).unwrap_or(id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn scratch(label: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("rr-wrouter-{label}-{}-{nanos}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn seed_account(root: &Path, id: &str) {
        let dir = root.join("accounts").join(id);
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("reg.json"),
            format!(
                r#"{{"registration_id":"{id}","token":"t","private_key":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}}"#
            ),
        )
        .unwrap();
        fs::write(
            dir.join("conf.json"),
            r#"{"account":{},"config":{"peers":[{"public_key":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}],"interface":{"addresses":{"v4":"172.16.0.2","v6":""}}}}"#,
        )
        .unwrap();
        fs::write(
            dir.join("meta.json"),
            format!(
                r#"{{"id":"{id}","created_at":"2026-12-11T00:00:00Z","virtual_ip":"172.16.0.2"}}"#
            ),
        )
        .unwrap();
    }

    #[test]
    fn lists_activates_and_deletes_accounts() {
        let root = scratch("accounts");
        seed_account(&root, "acct-b");
        seed_account(&root, "acct-a");
        let registry = WarpAccountRegistry::new(
            root.join("accounts"),
            root.join("identity"),
            root.join("state.json"),
        );
        let listed = registry.list().unwrap();
        assert_eq!(listed.len(), 2);
        assert_eq!(listed[0].id, "acct-a");
        assert_eq!(listed[0].virtual_ip, "172.16.0.2");

        registry.activate("acct-b").unwrap();
        assert_eq!(registry.active(), "acct-b");
        assert_eq!(
            fs::read(root.join("identity").join("reg.json")).unwrap(),
            fs::read(root.join("accounts/acct-b/reg.json")).unwrap()
        );

        registry.delete("acct-a").unwrap();
        assert_eq!(registry.list().unwrap().len(), 1);
        assert!(registry.delete("missing").is_err());
        assert!(registry.activate("missing").is_err());
        assert!(registry.activate("../escape").is_err());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn swap_next_wraps_and_requires_two_accounts() {
        let root = scratch("swap");
        seed_account(&root, "acct-b");
        seed_account(&root, "acct-a");
        let registry = WarpAccountRegistry::new(
            root.join("accounts"),
            root.join("identity"),
            root.join("state.json"),
        );
        let first = registry.swap_next().unwrap();
        assert_eq!(first, "acct-a");
        assert_eq!(registry.active(), "acct-a");
        let second = registry.swap_next().unwrap();
        assert_eq!(second, "acct-b");
        assert_eq!(registry.active(), "acct-b");
        assert_eq!(registry.swap_next().unwrap(), "acct-a");

        registry.delete("acct-a").unwrap();
        let err = registry.swap_next().unwrap_err();
        assert!(err.contains("at least 2 accounts"), "{err}");
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn rotate_once_redraws_lanes_after_swap() {
        let root = scratch("rotate-hook");
        seed_account(&root, "acct-a");
        seed_account(&root, "acct-b");
        let control = Control::new();
        let registry = WarpAccountRegistry::new(
            root.join("accounts"),
            root.join("identity"),
            root.join("state.json"),
        );
        registry.activate("acct-b").unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let hook_calls = calls.clone();
        registry.set_rotate_hook(Arc::new(move || {
            hook_calls.fetch_add(1, Ordering::SeqCst);
            Ok(3)
        }));

        assert!(registry.core.rotate_once(&control));
        assert_eq!(calls.load(Ordering::SeqCst), 1, "rotate hook not called");
        assert_eq!(registry.active(), "acct-a");
        let activity = control.activity(1);
        assert_eq!(activity.len(), 1);
        assert_eq!(activity[0].action, "accounts.rotate");
        assert!(activity[0].ok, "{:?}", activity[0].err);
        assert_eq!(activity[0].detail, "auto active=acct-a redrawn=3");
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn rotate_hook_failure_keeps_the_new_active_account() {
        let root = scratch("rotate-hook-error");
        seed_account(&root, "acct-a");
        seed_account(&root, "acct-b");
        let control = Control::new();
        let registry = WarpAccountRegistry::new(
            root.join("accounts"),
            root.join("identity"),
            root.join("state.json"),
        );
        registry.activate("acct-b").unwrap();
        registry.set_rotate_hook(Arc::new(|| Err("lane reconnect failed".to_string())));

        assert!(!registry.core.rotate_once(&control));
        assert_eq!(registry.active(), "acct-a");
        let activity = control.activity(1);
        assert_eq!(activity.len(), 1);
        assert!(!activity[0].ok);
        assert!(
            activity[0].err.contains("lane reconnect failed"),
            "{:?}",
            activity[0].err
        );
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn rotate_mode_persists_across_instances() {
        let root = scratch("rotate");
        let state_path = root.join("state.json");
        {
            let registry = WarpAccountRegistry::new(
                root.join("accounts"),
                root.join("identity"),
                state_path.clone(),
            );
            assert_eq!(registry.rotate(), ("manual".to_string(), 0));
            assert!(registry.set_rotate("interval", 30).is_err());
            registry.set_rotate("interval", 120).unwrap();
            assert!(registry.set_rotate("bogus", 120).is_err());
        }
        let reloaded =
            WarpAccountRegistry::new(root.join("accounts"), root.join("identity"), state_path);
        assert_eq!(reloaded.rotate(), ("interval".to_string(), 120));
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn account_state_writes_preserve_pool_settings() {
        let root = scratch("merge");
        let state_path = root.join("state.json");
        fs::write(
            &state_path,
            r#"{"pool":{"enabled":false,"size":7,"rotation":"sticky_slot"}}"#,
        )
        .unwrap();
        let registry = WarpAccountRegistry::new(
            root.join("accounts"),
            root.join("identity"),
            state_path.clone(),
        );
        registry.set_rotate("interval", 120).unwrap();
        let saved: serde_json::Value =
            serde_json::from_slice(&fs::read(&state_path).unwrap()).unwrap();
        assert_eq!(saved["rotate_mode"], "interval");
        assert_eq!(saved["rotate_interval_s"], 120);
        assert_eq!(saved["pool"]["enabled"], false);
        assert_eq!(saved["pool"]["size"], 7);
        assert_eq!(saved["pool"]["rotation"], "sticky_slot");
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn auto_rotation_ticker_advances_active_account() {
        let root = scratch("ticker");
        seed_account(&root, "acct-a");
        seed_account(&root, "acct-b");
        let control = Arc::new(Control::new());
        let registry = WarpAccountRegistry::new_runtime(
            root.join("accounts"),
            root.join("identity"),
            root.join("state.json"),
            "auto",
            1,
            control,
        );
        assert_eq!(registry.active(), "acct-a");
        let mut active = registry.active();
        for _ in 0..50 {
            std::thread::sleep(Duration::from_millis(100));
            active = registry.active();
            if active == "acct-b" {
                break;
            }
        }
        assert_eq!(
            active, "acct-b",
            "ticker did not advance the active account"
        );
        drop(registry);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn first_registered_account_becomes_active_when_none_is_selected() {
        let root = scratch("first-active");
        seed_account(&root, "acct-a");
        let registry = WarpAccountRegistry::new(
            root.join("accounts"),
            root.join("identity"),
            root.join("state.json"),
        );
        assert_eq!(registry.active(), "");
        let activated = registry.core.activate_first_if_none().unwrap();
        assert_eq!(activated.as_deref(), Some("acct-a"));
        assert_eq!(registry.active(), "acct-a");
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn register_is_refused_at_the_cap_without_network() {
        let root = scratch("cap");
        let registry = WarpAccountRegistry::new(
            root.join("accounts"),
            root.join("identity"),
            root.join("state.json"),
        );
        for i in 0..MAX_ACCOUNTS {
            let dir = root.join("accounts").join(format!("a{i}"));
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("reg.json"), "{}").unwrap();
            fs::write(dir.join("conf.json"), "{}").unwrap();
        }
        let progress: ProgressFn = Arc::new(|_, _| {});
        let err = registry.register(1, 0, progress).unwrap_err();
        assert!(err.contains("limit reached"), "{err}");
        let _ = fs::remove_dir_all(root);
    }
}
