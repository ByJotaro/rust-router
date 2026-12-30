//! Durable wrouter control state: SQLite mirror of the Go daemon's JSON state.
//!
//! The Go daemon keeps `state.json`, the `accounts/<id>/` registry and
//! `endpoints.json` on disk and rewrites each of them in place. The Rust port
//! keeps the same files as the Go-compatible interchange format, but stores
//! the durable copy in `<data-root>/wrouter.db`:
//!
//! * [`WrouterPersistence::restore_files`] imports the JSON mirrors when the
//!   database is empty and recreates them when they are missing, so a restart
//!   (or a lost/renamed JSON file) cannot forget the active account, the
//!   rotation mode, the pool settings, the scan cache or the selected server.
//! * [`StoreAccountRegistry`] writes the selection after every registry
//!   mutation and from the auto-rotation hook, before the pool redraw runs.
//! * [`StoreEndpointScanner`] rewrites the endpoint table after every scan and
//!   records every selection.
//! * [`PoolStateMirror`] follows `state.json`, which the pool manager owns
//!   (set size/enable/rotation), and folds its operator-visible settings into
//!   the database. `state.json` is written atomically before the API call
//!   returns, so even a kill inside the mirror interval is recovered on the
//!   next start by [`WrouterPersistence::restore_files`].
//!
//! Not persisted, matching Go: pool `epoch` and pool events. Go keeps both in
//! memory (`internal/pool/leases.go:382-385`) and the epoch intentionally
//! resets on daemon start so v2 clients re-check their leases
//! (`internal/server/v2pool.go:72-132`).

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use rr_pool::api::{AccountRegistry, AccountView, ProgressFn, ServerEndpoint, ServerScanner};
use rr_store::wrouter::{WrouterAccount, WrouterEndpoint, WrouterSettings, WrouterStore};
use serde_json::{json, Value};

use crate::accounts::{RotateHook, WarpAccountRegistry};
use crate::scanner::EndpointScanner;

/// Filename under `--data-root` for the durable control state.
pub const WROUTER_DB_FILE: &str = "wrouter.db";

/// Owns the SQLite handle and knows the three Go-compatible JSON paths.
pub struct WrouterPersistence {
    store: Arc<WrouterStore>,
    state_path: PathBuf,
    endpoints_path: PathBuf,
    selected_path: PathBuf,
}

impl WrouterPersistence {
    /// Open `<data-root>/wrouter.db` (WAL, schema created if needed).
    pub fn open(data_root: &Path) -> Result<Self, String> {
        let store = WrouterStore::open(data_root.join(WROUTER_DB_FILE))
            .map_err(|err| format!("open {}: {err}", data_root.join(WROUTER_DB_FILE).display()))?;
        Ok(Self {
            store: Arc::new(store),
            state_path: data_root.join("state.json"),
            endpoints_path: data_root.join("endpoints.json"),
            selected_path: data_root.join("selected_endpoint"),
        })
    }

    pub fn store(&self) -> Arc<WrouterStore> {
        self.store.clone()
    }

    /// Merge the JSON files into SQLite and then rewrite them from the merged
    /// state. Call before constructing the registry, scanner and pool manager.
    pub fn restore_files(&self) -> Result<(), String> {
        self.restore_state()?;
        self.restore_endpoints()?;
        self.restore_selected()?;
        Ok(())
    }

    fn restore_state(&self) -> Result<(), String> {
        let mut settings = self
            .store
            .settings()
            .map_err(|err| format!("read wrouter state: {err}"))?
            .unwrap_or_default();
        match read_json_object(&self.state_path)? {
            Some(object) => {
                apply_state_object(&object, &mut settings);
                self.store
                    .save_settings(&settings)
                    .map_err(|err| format!("save wrouter state: {err}"))?;
                write_state_file(&self.state_path, &settings)?;
            }
            None => {
                // No `state.json`: the account registry may still have a real
                // selection in SQLite that must survive a crash which lost the
                // JSON mirror. Recreate only those fields. The pool fields are
                // not written unless the operator actually set them: account
                // selection creates a default row (pool_enabled=0, size=0),
                // and copying that row would silently disable a configured
                // pool on the next boot. The pool manager persists the
                // effective pool settings when it starts.
                let has_account = !settings.active_account_id.is_empty()
                    || settings.rotate_mode != "manual"
                    || settings.rotate_interval_s > 0
                    || !settings.mode.is_empty();
                let has_pool = settings.pool_enabled
                    || settings.pool_size > 0
                    || !settings.pool_rotation.is_empty()
                    || !settings.pool_countries.is_empty();
                if has_account || has_pool {
                    let mut object = serde_json::Map::new();
                    object.insert(
                        "active_account_id".to_string(),
                        json!(settings.active_account_id),
                    );
                    object.insert("rotate_mode".to_string(), json!(settings.rotate_mode));
                    object.insert(
                        "rotate_interval_s".to_string(),
                        json!(settings.rotate_interval_s.max(0)),
                    );
                    if !settings.mode.is_empty() {
                        object.insert("mode".to_string(), json!(settings.mode));
                    }
                    if has_pool {
                        object.insert("pool_enabled".to_string(), json!(settings.pool_enabled));
                        object.insert("pool_size".to_string(), json!(settings.pool_size));
                        if !settings.pool_countries.is_empty() {
                            object.insert(
                                "pool_countries".to_string(),
                                json!(settings.pool_countries),
                            );
                        }
                        let mut pool = serde_json::Map::new();
                        pool.insert("enabled".to_string(), json!(settings.pool_enabled));
                        pool.insert("size".to_string(), json!(settings.pool_size));
                        if !settings.pool_rotation.is_empty() {
                            pool.insert("rotation".to_string(), json!(settings.pool_rotation));
                        }
                        object.insert("pool".to_string(), Value::Object(pool));
                    }
                    write_json_atomic(&self.state_path, &Value::Object(object))?;
                }
            }
        }
        Ok(())
    }

    fn restore_endpoints(&self) -> Result<(), String> {
        let stored = self
            .store
            .list_endpoints()
            .map_err(|err| format!("read endpoint cache: {err}"))?;
        let file_rows: Vec<ServerEndpoint> = match read_json(&self.endpoints_path)? {
            Some(value) => serde_json::from_value(value)
                .map_err(|err| format!("parse {}: {err}", self.endpoints_path.display()))?,
            None => Vec::new(),
        };
        let mut merged: BTreeMap<String, WrouterEndpoint> = BTreeMap::new();
        for row in stored {
            merged.insert(row.addr.clone(), row);
        }
        for row in file_rows {
            let candidate = endpoint_from_view(row);
            match merged.get(&candidate.addr) {
                // The file is the last complete scan write; only a newer
                // measured row (larger `scanned_at`) replaces the database
                // copy. Equal timestamps keep the file's dead/fail fields.
                Some(existing) if existing.scanned_at > candidate.scanned_at => {}
                _ => {
                    merged.insert(candidate.addr.clone(), candidate);
                }
            }
        }
        if merged.is_empty() {
            return Ok(());
        }
        let rows: Vec<WrouterEndpoint> = merged.into_values().collect();
        self.store
            .replace_endpoints(&rows)
            .map_err(|err| format!("save endpoint cache: {err}"))?;
        let views: Vec<ServerEndpoint> = rows.into_iter().map(endpoint_view).collect();
        write_json_atomic(&self.endpoints_path, &views)?;
        Ok(())
    }

    fn restore_selected(&self) -> Result<(), String> {
        let file = fs::read_to_string(&self.selected_path)
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        let stored = self
            .store
            .settings()
            .map_err(|err| format!("read wrouter state: {err}"))?
            .map(|settings| settings.selected_endpoint)
            .unwrap_or_default();
        match file {
            // The scanner writes the file after the API select; on a kill
            // between the two writes the file is the newer intent.
            Some(addr) => self
                .store
                .set_selected_endpoint(&addr)
                .map_err(|err| format!("save selected endpoint: {err}"))?,
            None if !stored.is_empty() => {
                write_atomic(&self.selected_path, format!("{stored}\n").as_bytes())?
            }
            _ => {}
        }
        Ok(())
    }
}

/// `AccountRegistry` that mirrors every mutation into SQLite. Reads stay on
/// the existing registry so listing stays Go-identical (the identity files
/// under `accounts/<id>/` remain the authority for existence).
pub struct StoreAccountRegistry {
    inner: Arc<WarpAccountRegistry>,
    store: Arc<WrouterStore>,
}

impl StoreAccountRegistry {
    pub fn new(inner: Arc<WarpAccountRegistry>, store: Arc<WrouterStore>) -> Self {
        let registry = Self { inner, store };
        if let Err(err) = registry.reconcile() {
            tracing::warn!(error = %err, "account registry mirror");
        }
        registry.restore_active_slot();
        registry
    }

    /// Re-read the on-disk registry, replace the mirror and persist the
    /// selection (active account + rotation mode).
    fn reconcile(&self) -> Result<(), String> {
        let accounts = self
            .inner
            .list()
            .map_err(|err| format!("list accounts: {err}"))?
            .into_iter()
            .map(|account| WrouterAccount {
                id: account.id,
                created_at: account.created_at,
                virtual_ip: account.virtual_ip,
                state: String::new(),
            })
            .collect::<Vec<_>>();
        self.store
            .sync_accounts(&accounts)
            .map_err(|err| format!("save account mirror: {err}"))?;
        persist_selection(&self.store, &self.inner)
    }

    /// Go `Service.Start` re-copies the selected identity into the engine slot
    /// (`internal/service/service.go:338-346`). Without it a restored
    /// selection whose slot directory was wiped reports an active account but
    /// the lanes have no identity.
    fn restore_active_slot(&self) {
        let active = self.inner.active();
        if active.is_empty() {
            return;
        }
        let exists = self
            .inner
            .list()
            .map(|accounts| accounts.iter().any(|account| account.id == active))
            .unwrap_or(false);
        if !exists {
            return;
        }
        match self.inner.activate(&active) {
            Ok(()) => self.persist_selection(),
            Err(err) => {
                tracing::warn!(account = %active, error = %err, "restore active account slot")
            }
        }
    }

    fn persist_selection(&self) {
        if let Err(err) = persist_selection(&self.store, &self.inner) {
            tracing::warn!(error = %err, "persist account selection");
        }
    }

    /// Mirror the full registry after a mutation. A store failure never fails
    /// the API call: the identity mutation already happened on disk, and Go
    /// ignores its own `state.json` write errors the same way
    /// (`internal/service/service.go:2553`).
    fn after_mutation(&self) {
        if let Err(err) = self.reconcile() {
            tracing::warn!(error = %err, "account registry mirror");
        }
    }
}

impl AccountRegistry for StoreAccountRegistry {
    fn list(&self) -> Result<Vec<AccountView>, String> {
        self.inner.list()
    }

    fn active(&self) -> String {
        self.inner.active()
    }

    fn register(&self, count: usize, delay_s: u64, progress: ProgressFn) -> Result<usize, String> {
        let result = self.inner.register(count, delay_s, progress);
        // A partial registration still leaves usable accounts on disk.
        self.after_mutation();
        result
    }

    fn activate(&self, id: &str) -> Result<(), String> {
        let result = self.inner.activate(id);
        if result.is_ok() {
            self.after_mutation();
        }
        result
    }

    fn delete(&self, id: &str) -> Result<(), String> {
        let result = self.inner.delete(id);
        if result.is_ok() {
            self.after_mutation();
        }
        result
    }

    fn rotate(&self) -> (String, i64) {
        self.inner.rotate()
    }

    fn set_rotate(&self, mode: &str, interval_s: u64) -> Result<(), String> {
        let result = self.inner.set_rotate(mode, interval_s);
        if result.is_ok() {
            self.after_mutation();
        }
        result
    }

    fn swap_next(&self) -> Result<String, String> {
        let result = self.inner.swap_next();
        if result.is_ok() {
            self.after_mutation();
        }
        result
    }
}

impl StoreAccountRegistry {
    /// Install the pool-redraw hook. The durable selection is written before
    /// the redraw so a crash cannot leave the old account selected after the
    /// identity slot already changed.
    pub fn set_rotate_hook(&self, hook: RotateHook) {
        let inner = self.inner.clone();
        let store = self.store.clone();
        let composed: RotateHook = Arc::new(move || {
            if let Err(err) = persist_selection(&store, &inner) {
                tracing::warn!(error = %err, "persist auto-rotation selection");
            }
            hook()
        });
        self.inner.set_rotate_hook(composed);
    }
}

fn persist_selection(store: &WrouterStore, inner: &WarpAccountRegistry) -> Result<(), String> {
    let active = inner.active();
    let (mode, interval_s) = inner.rotate();
    store
        .set_account_selection(&active, &mode, interval_s)
        .map_err(|err| format!("save account selection: {err}"))
}

/// `ServerScanner` that mirrors scan results and the selected endpoint into
/// SQLite while delegating the probe/merge behaviour to the existing scanner.
pub struct StoreEndpointScanner {
    inner: Arc<EndpointScanner>,
    store: Arc<WrouterStore>,
}

impl StoreEndpointScanner {
    pub fn new(inner: Arc<EndpointScanner>, store: Arc<WrouterStore>) -> Self {
        Self { inner, store }
    }
}

impl ServerScanner for StoreEndpointScanner {
    fn list(&self) -> Result<Vec<ServerEndpoint>, String> {
        self.inner.list()
    }

    fn scan(
        &self,
        timeout: Duration,
        ipv4: bool,
        deep: bool,
        progress: ProgressFn,
    ) -> Result<Vec<ServerEndpoint>, String> {
        let rows = self.inner.scan(timeout, ipv4, deep, progress)?;
        let stored: Vec<WrouterEndpoint> = rows.iter().map(endpoint_from_view_ref).collect();
        if let Err(err) = self.store.replace_endpoints(&stored) {
            tracing::warn!(error = %err, "persist endpoint scan cache");
        }
        Ok(rows)
    }

    fn select(&self, addr: &str) -> Result<(), String> {
        self.inner.select(addr)?;
        if let Err(err) = self.store.set_selected_endpoint(addr) {
            tracing::warn!(addr = %addr, error = %err, "persist selected endpoint");
        }
        Ok(())
    }
}

/// Follows the pool manager's `state.json` writes into SQLite. The mirror does
/// not own the pool: it only copies `enabled`/`size`/`rotation`/`countries`
/// (the fields Go persists) while leaving account fields untouched.
pub struct PoolStateMirror {
    store: Arc<WrouterStore>,
    state_path: PathBuf,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl PoolStateMirror {
    pub fn start(store: Arc<WrouterStore>, state_path: PathBuf, interval: Duration) -> Self {
        let interval = interval.max(Duration::from_millis(50));
        let stop = Arc::new(AtomicBool::new(false));
        let thread_stop = stop.clone();
        let thread_store = store.clone();
        let thread_path = state_path.clone();
        let handle = thread::Builder::new()
            .name("pool-state-mirror".to_string())
            .spawn(move || {
                let mut last_error: Option<String> = None;
                while !thread_stop.load(Ordering::Acquire) {
                    match sync_pool_state(&thread_store, &thread_path) {
                        Ok(()) => last_error = None,
                        Err(err) => {
                            if last_error.as_deref() != Some(err.as_str()) {
                                tracing::warn!(error = %err, "pool state mirror");
                                last_error = Some(err);
                            }
                        }
                    }
                    thread::sleep(interval);
                }
            })
            .ok();
        Self {
            store,
            state_path,
            stop,
            handle,
        }
    }

    /// Fold the current `state.json` pool block into SQLite immediately.
    pub fn sync_now(&self) -> Result<(), String> {
        sync_pool_state(&self.store, &self.state_path)
    }
}

impl Drop for PoolStateMirror {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn sync_pool_state(store: &WrouterStore, state_path: &Path) -> Result<(), String> {
    let Some(object) = read_json_object(state_path)? else {
        return Ok(());
    };
    let stored = store
        .settings()
        .map_err(|err| format!("read wrouter state: {err}"))?
        .unwrap_or_default();
    let mut enabled = stored.pool_enabled;
    let mut size = stored.pool_size;
    let current_rotation = stored.pool_rotation.clone();
    let current_countries = stored.pool_countries.clone();
    let mut rotation = stored.pool_rotation;
    let mut countries = stored.pool_countries;
    let nested = object.get("pool").and_then(Value::as_object);
    if let Some(value) = object.get("pool_enabled").and_then(Value::as_bool) {
        enabled = value;
    } else if let Some(value) = nested
        .and_then(|pool| pool.get("enabled"))
        .and_then(Value::as_bool)
    {
        enabled = value;
    }
    if let Some(value) = object.get("pool_size").and_then(Value::as_u64) {
        size = value as usize;
    } else if let Some(value) = nested
        .and_then(|pool| pool.get("size"))
        .and_then(Value::as_u64)
    {
        size = value as usize;
    }
    if let Some(value) = object
        .get("pool_rotation")
        .and_then(Value::as_str)
        .or_else(|| {
            nested
                .and_then(|pool| pool.get("rotation"))
                .and_then(Value::as_str)
        })
    {
        rotation = value.to_string();
    }
    if let Some(value) = object.get("pool_countries").and_then(Value::as_array) {
        countries = value
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect();
    }
    if enabled == stored.pool_enabled
        && size == stored.pool_size
        && rotation == current_rotation
        && countries == current_countries
    {
        return Ok(());
    }
    store
        .set_pool_settings(enabled, size, &rotation, &countries)
        .map_err(|err| format!("save pool settings: {err}"))
}

fn apply_state_object(object: &serde_json::Map<String, Value>, settings: &mut WrouterSettings) {
    if let Some(value) = object.get("active_account_id").and_then(Value::as_str) {
        settings.active_account_id = value.to_string();
    }
    if let Some(value) = object.get("rotate_mode").and_then(Value::as_str) {
        settings.rotate_mode = value.to_string();
    }
    if let Some(value) = object.get("rotate_interval_s").and_then(Value::as_i64) {
        settings.rotate_interval_s = value.max(0);
    }
    if let Some(value) = object.get("mode").and_then(Value::as_str) {
        settings.mode = value.to_string();
    }
    let nested = object.get("pool").and_then(Value::as_object);
    if let Some(value) = object.get("pool_enabled").and_then(Value::as_bool) {
        settings.pool_enabled = value;
    } else if let Some(value) = nested
        .and_then(|pool| pool.get("enabled"))
        .and_then(Value::as_bool)
    {
        settings.pool_enabled = value;
    }
    if let Some(value) = object.get("pool_size").and_then(Value::as_u64) {
        settings.pool_size = value as usize;
    } else if let Some(value) = nested
        .and_then(|pool| pool.get("size"))
        .and_then(Value::as_u64)
    {
        settings.pool_size = value as usize;
    }
    if let Some(value) = object
        .get("pool_rotation")
        .and_then(Value::as_str)
        .or_else(|| {
            nested
                .and_then(|pool| pool.get("rotation"))
                .and_then(Value::as_str)
        })
    {
        settings.pool_rotation = value.to_string();
    }
    if let Some(value) = object.get("pool_countries").and_then(Value::as_array) {
        settings.pool_countries = value
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect();
    }
}

/// Write the Go-shaped `state.json` while preserving keys this build does not
/// own (a Go daemon may have written extra fields).
fn write_state_file(path: &Path, settings: &WrouterSettings) -> Result<(), String> {
    let mut root = read_json(path)?.unwrap_or_else(|| json!({}));
    let object = root
        .as_object_mut()
        .ok_or_else(|| format!("{} is not a JSON object", path.display()))?;
    object.insert(
        "active_account_id".to_string(),
        json!(settings.active_account_id),
    );
    object.insert("rotate_mode".to_string(), json!(settings.rotate_mode));
    object.insert(
        "rotate_interval_s".to_string(),
        json!(settings.rotate_interval_s.max(0)),
    );
    if settings.mode.is_empty() {
        object.remove("mode");
    } else {
        object.insert("mode".to_string(), json!(settings.mode));
    }
    object.insert("pool_enabled".to_string(), json!(settings.pool_enabled));
    object.insert("pool_size".to_string(), json!(settings.pool_size));
    if settings.pool_countries.is_empty() {
        object.remove("pool_countries");
    } else {
        object.insert("pool_countries".to_string(), json!(settings.pool_countries));
    }
    let pool = object
        .entry("pool".to_string())
        .or_insert_with(|| json!({}));
    if let Some(pool) = pool.as_object_mut() {
        pool.insert("enabled".to_string(), json!(settings.pool_enabled));
        pool.insert("size".to_string(), json!(settings.pool_size));
        if !settings.pool_rotation.is_empty() {
            pool.insert("rotation".to_string(), json!(settings.pool_rotation));
        }
    }
    write_json_atomic(path, &root)
}

fn read_json(path: &Path) -> Result<Option<Value>, String> {
    match fs::read(path) {
        Ok(raw) if raw.iter().all(u8::is_ascii_whitespace) => Ok(None),
        Ok(raw) => serde_json::from_slice(&raw)
            .map(Some)
            .map_err(|err| format!("parse {}: {err}", path.display())),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(format!("read {}: {err}", path.display())),
    }
}

fn read_json_object(path: &Path) -> Result<Option<serde_json::Map<String, Value>>, String> {
    match read_json(path)? {
        Some(Value::Object(object)) => Ok(Some(object)),
        Some(_) => Err(format!("{} is not a JSON object", path.display())),
        None => Ok(None),
    }
}

fn write_json_atomic(path: &Path, value: &impl serde::Serialize) -> Result<(), String> {
    let data = serde_json::to_vec_pretty(value)
        .map_err(|err| format!("serialize {}: {err}", path.display()))?;
    write_atomic(path, &data)
}

fn write_atomic(path: &Path, data: &[u8]) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)
                .map_err(|err| format!("create {}: {err}", parent.display()))?;
        }
    }
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, data).map_err(|err| format!("write {}: {err}", tmp.display()))?;
    fs::rename(&tmp, path).map_err(|err| format!("rename {}: {err}", path.display()))?;
    Ok(())
}

fn endpoint_from_view(row: ServerEndpoint) -> WrouterEndpoint {
    endpoint_from_view_ref(&row)
}

fn endpoint_from_view_ref(row: &ServerEndpoint) -> WrouterEndpoint {
    WrouterEndpoint {
        addr: row.addr.clone(),
        rtt_ms: row.rtt_ms,
        scanned_at: row.scanned_at.clone(),
        colo: row.colo.clone(),
        country: row.country.clone(),
        lat: row.lat,
        lon: row.lon,
        dead: row.dead,
        fail_count: row.fail_count,
        last_probe: row.last_probe.clone(),
        last_ok: row.last_ok.clone(),
    }
}

fn endpoint_view(row: WrouterEndpoint) -> ServerEndpoint {
    ServerEndpoint {
        addr: row.addr,
        rtt_ms: row.rtt_ms,
        scanned_at: row.scanned_at,
        colo: row.colo,
        country: row.country,
        lat: row.lat,
        lon: row.lon,
        dead: row.dead,
        fail_count: row.fail_count,
        last_probe: row.last_probe,
        last_ok: row.last_ok,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::time::{SystemTime, UNIX_EPOCH};

    use rr_pool::api::ProgressFn;
    use rr_pool::Control;
    use serde_json::Value;

    use crate::scanner::{ProbeFn, ProbeReply};

    fn scratch(label: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "rr-wrouter-store-{label}-{}-{nanos}",
            std::process::id()
        ));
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

    fn no_progress() -> ProgressFn {
        Arc::new(|_, _| {})
    }

    #[test]
    fn account_selection_survives_lost_state_file() {
        let root = scratch("accounts");
        seed_account(&root, "acct-a");
        seed_account(&root, "acct-b");
        let persistence = WrouterPersistence::open(&root).unwrap();
        persistence.restore_files().unwrap();
        let inner = Arc::new(WarpAccountRegistry::new(
            root.join("accounts"),
            root.join("identity"),
            root.join("state.json"),
        ));
        let registry = StoreAccountRegistry::new(inner, persistence.store());
        registry.activate("acct-b").unwrap();
        registry.set_rotate("interval", 120).unwrap();

        let stored = persistence.store().settings().unwrap().unwrap();
        assert_eq!(stored.active_account_id, "acct-b");
        assert_eq!(stored.rotate_mode, "interval");
        assert_eq!(stored.rotate_interval_s, 120);

        // Simulate a crash that lost the JSON mirror: SQLite must recreate it.
        fs::remove_file(root.join("state.json")).unwrap();
        persistence.restore_files().unwrap();
        let file: Value =
            serde_json::from_slice(&fs::read(root.join("state.json")).unwrap()).unwrap();
        assert_eq!(file["active_account_id"], "acct-b");
        assert_eq!(file["rotate_mode"], "interval");
        assert_eq!(file["rotate_interval_s"], 120);

        let fresh = Arc::new(WarpAccountRegistry::new(
            root.join("accounts"),
            root.join("identity"),
            root.join("state.json"),
        ));
        let restored = StoreAccountRegistry::new(fresh, persistence.store());
        assert_eq!(restored.active(), "acct-b");
        assert_eq!(restored.rotate(), ("interval".to_string(), 120));
        drop(restored);
        drop(registry);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn deletion_updates_the_mirror_and_clears_the_selection() {
        let root = scratch("delete");
        seed_account(&root, "acct-a");
        seed_account(&root, "acct-b");
        let persistence = WrouterPersistence::open(&root).unwrap();
        persistence.restore_files().unwrap();
        let inner = Arc::new(WarpAccountRegistry::new(
            root.join("accounts"),
            root.join("identity"),
            root.join("state.json"),
        ));
        let registry = StoreAccountRegistry::new(inner, persistence.store());
        registry.activate("acct-b").unwrap();
        let rows = persistence.store().list_accounts().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].state, "active");

        registry.delete("acct-b").unwrap();
        let rows = persistence.store().list_accounts().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "acct-a");
        assert_eq!(
            persistence
                .store()
                .settings()
                .unwrap()
                .unwrap()
                .active_account_id,
            ""
        );
        drop(registry);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn scan_cache_and_selection_survive_lost_json_files() {
        let root = scratch("scan");
        let persistence = WrouterPersistence::open(&root).unwrap();
        persistence.restore_files().unwrap();
        let probe: ProbeFn = Arc::new(|_, _| Ok(ProbeReply::rtt(7)));
        let inner = Arc::new(
            EndpointScanner::new(
                root.join("endpoints.json"),
                root.join("selected_endpoint"),
                Vec::new(),
                800,
                probe,
            )
            .with_scan_config(&["127.0.0.1/32"], &[], &[9], 1, 4)
            .unwrap(),
        );
        let scanner = StoreEndpointScanner::new(inner, persistence.store());
        let rows = scanner
            .scan(Duration::from_secs(1), true, false, no_progress())
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].addr, "127.0.0.1:9");
        let stored = persistence.store().list_endpoints().unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].addr, "127.0.0.1:9");

        scanner.select("127.0.0.1:9").unwrap();
        assert_eq!(
            persistence
                .store()
                .settings()
                .unwrap()
                .unwrap()
                .selected_endpoint,
            "127.0.0.1:9"
        );

        fs::remove_file(root.join("endpoints.json")).unwrap();
        fs::remove_file(root.join("selected_endpoint")).unwrap();
        persistence.restore_files().unwrap();
        assert!(root.join("endpoints.json").is_file());
        assert_eq!(
            fs::read_to_string(root.join("selected_endpoint"))
                .unwrap()
                .trim(),
            "127.0.0.1:9"
        );

        // A fresh scanner constructed after restore sees the cached endpoint.
        let fresh_probe: ProbeFn = Arc::new(|_, _| Ok(ProbeReply::rtt(7)));
        let fresh = EndpointScanner::new(
            root.join("endpoints.json"),
            root.join("selected_endpoint"),
            Vec::new(),
            800,
            fresh_probe,
        );
        let listed = fresh.list().unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].addr, "127.0.0.1:9");
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn endpoint_merge_keeps_the_newer_measurement() {
        let root = scratch("merge");
        let endpoints_path = root.join("endpoints.json");
        fs::write(
            &endpoints_path,
            r#"[{"addr":"162.159.192.1:2408","rtt_ms":50,"scanned_at":"2026-12-11T00:00:00Z"},
                {"addr":"162.159.195.1:890","rtt_ms":80,"scanned_at":"2026-12-11T00:00:00Z"}]"#,
        )
        .unwrap();
        let persistence = WrouterPersistence::open(&root).unwrap();
        persistence.restore_files().unwrap();
        assert_eq!(persistence.store().list_endpoints().unwrap().len(), 2);

        // A later scan updated one row; a stale file row must not win.
        fs::write(
            &endpoints_path,
            r#"[{"addr":"162.159.192.1:2408","rtt_ms":12,"scanned_at":"2026-12-12T00:00:00Z"},
                {"addr":"162.159.195.1:890","rtt_ms":80,"scanned_at":"2026-12-11T00:00:00Z"}]"#,
        )
        .unwrap();
        persistence.restore_files().unwrap();
        let rows = persistence.store().list_endpoints().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].addr, "162.159.192.1:2408");
        assert_eq!(rows[0].rtt_ms, 12);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn pool_mirror_tracks_state_file_without_touching_accounts() {
        let root = scratch("pool");
        let state_path = root.join("state.json");
        fs::write(
            &state_path,
            r#"{"active_account_id":"acct-x","rotate_mode":"manual",
                 "pool_enabled":false,"pool_size":7,
                 "pool":{"enabled":false,"size":7,"rotation":"sticky_slot"}}"#,
        )
        .unwrap();
        let persistence = WrouterPersistence::open(&root).unwrap();
        persistence.restore_files().unwrap();
        let stored = persistence.store().settings().unwrap().unwrap();
        assert_eq!(stored.active_account_id, "acct-x");
        assert_eq!(stored.pool_size, 7);
        assert_eq!(stored.pool_rotation, "sticky_slot");

        let mirror = PoolStateMirror::start(
            persistence.store(),
            state_path.clone(),
            Duration::from_millis(50),
        );
        fs::write(
            &state_path,
            r#"{"active_account_id":"acct-x","rotate_mode":"manual",
                 "pool_enabled":true,"pool_size":3,
                 "pool":{"enabled":true,"size":3,"rotation":"per_connection"}}"#,
        )
        .unwrap();
        mirror.sync_now().unwrap();
        let stored = persistence.store().settings().unwrap().unwrap();
        assert!(stored.pool_enabled);
        assert_eq!(stored.pool_size, 3);
        assert_eq!(stored.pool_rotation, "per_connection");
        assert_eq!(
            stored.active_account_id, "acct-x",
            "pool mirror must not clear the account selection"
        );

        // A missing state file is not an error and keeps the last settings.
        fs::remove_file(&state_path).unwrap();
        mirror.sync_now().unwrap();
        let stored = persistence.store().settings().unwrap().unwrap();
        assert!(stored.pool_enabled);
        assert_eq!(stored.pool_size, 3);
        drop(mirror);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn auto_rotation_writes_the_new_active_account() {
        let root = scratch("auto");
        seed_account(&root, "acct-a");
        seed_account(&root, "acct-b");
        let persistence = WrouterPersistence::open(&root).unwrap();
        persistence.restore_files().unwrap();
        let inner = Arc::new(WarpAccountRegistry::new_runtime(
            root.join("accounts"),
            root.join("identity"),
            root.join("state.json"),
            "auto",
            1,
            Arc::new(Control::new()),
        ));
        let registry = StoreAccountRegistry::new(inner, persistence.store());
        let hook_calls = Arc::new(AtomicUsize::new(0));
        let calls = hook_calls.clone();
        registry.set_rotate_hook(Arc::new(move || {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(0)
        }));

        let mut active = String::new();
        for _ in 0..100 {
            std::thread::sleep(Duration::from_millis(50));
            active = persistence
                .store()
                .settings()
                .unwrap()
                .map(|settings| settings.active_account_id)
                .unwrap_or_default();
            if active == "acct-b" {
                break;
            }
        }
        assert_eq!(active, "acct-b", "auto-rotation did not reach the mirror");
        assert!(
            hook_calls.load(Ordering::SeqCst) >= 1,
            "rotate hook was not invoked"
        );
        drop(registry);
        let _ = fs::remove_dir_all(root);
    }
}
