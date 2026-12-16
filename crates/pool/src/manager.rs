//! Pool state machine: lanes, non-exclusive leases, rotation and telemetry.
//!
//! The port follows the Go `internal/pool` contract, with one deliberate
//! model change: a lane identity (`Lane::id`) is stable and the WARP account
//! is a separate field, so rotating accounts never changes lease IDs. The
//! wire contracts (`/api/v1`, `/api/v2`) keep the Go shapes.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rr_common::LaneState;
use serde::Serialize;
use serde_json::{json, Value};

use crate::child::{ChildSpec, ChildStatus, ChildSupervisor};
use crate::driver::{LaneDriver, LaneRuntime, ProbeInfo};
use crate::error::{PoolError, PoolErrorKind};
use crate::lane::{http_url, BackendView, Lane, LaneSeed};

pub const EVENT_RING_CAP: usize = 512;
pub const DEFAULT_ROTATION: &str = "sticky_destination";
pub const DEFAULT_ROTATION_TTL_S: u64 = 600;

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn lock<T>(inner: &Mutex<T>) -> MutexGuard<'_, T> {
    inner.lock().unwrap_or_else(|poison| poison.into_inner())
}

/// Key of the egress IP a gate verdict applies to: the public IP when known,
/// otherwise the /64 group (a lane that has not received an IP yet).
fn gate_ip_key(lane: &Lane) -> Option<String> {
    lane.public_ip
        .as_deref()
        .map(str::trim)
        .filter(|ip| !ip.is_empty())
        .map(str::to_string)
        .or_else(|| {
            lane.group64
                .as_deref()
                .map(str::trim)
                .filter(|group| !group.is_empty())
                .map(str::to_string)
        })
}

fn gate_refusal_ttl_ms() -> i64 {
    let seconds = std::env::var("RR_GATE_REFUSAL_TTL_S")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(600);
    (seconds as i64) * 1000
}

/// Drop expired IP refusals and re-admit lanes whose IP is no longer blocked.
fn prune_gate_refusals_locked(inner: &mut Inner, now: i64) {
    if inner.gate_refused_ips.is_empty() {
        return;
    }
    let before = inner.gate_refused_ips.len();
    inner.gate_refused_ips.retain(|_, until| *until > now);
    if inner.gate_refused_ips.len() == before {
        return;
    }
    let active: HashSet<String> = inner.gate_refused_ips.keys().cloned().collect();
    for lane in &mut inner.lanes {
        if lane.gate_status == 429 {
            if let Some(key) = gate_ip_key(lane) {
                if !active.contains(&key) {
                    lane.gate_status = 0;
                    lane.last_error = None;
                }
            }
        }
    }
}

/// Top-level key this manager owns in the shared `<data-root>/state.json`.
pub const POOL_STATE_KEY: &str = "pool";

static STATE_FILE_LOCK: Mutex<()> = Mutex::new(());

/// Merge top-level `updates` into the JSON object at `path` and replace it
/// atomically. Keys the caller does not touch (the account registry owns
/// `active_account_id`, `rotate_mode`, `rotate_interval_s`) are preserved, so
/// both writers can share one state file.
pub fn update_state_file(path: &Path, updates: &[(&str, Value)]) -> Result<(), String> {
    let _guard = STATE_FILE_LOCK
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let mut root = match std::fs::read(path) {
        Ok(raw) if !raw.is_empty() => serde_json::from_slice::<Value>(&raw)
            .map_err(|err| format!("parse state file {}: {err}", path.display()))?,
        _ => Value::Object(serde_json::Map::new()),
    };
    let Some(object) = root.as_object_mut() else {
        return Err(format!(
            "state file {} is not a JSON object",
            path.display()
        ));
    };
    for (key, value) in updates {
        object.insert((*key).to_string(), value.clone());
    }
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)
                .map_err(|err| format!("create state dir {}: {err}", parent.display()))?;
        }
    }
    let data =
        serde_json::to_vec_pretty(&root).map_err(|err| format!("serialize state file: {err}"))?;
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, data).map_err(|err| format!("write {}: {err}", tmp.display()))?;
    std::fs::rename(&tmp, path).map_err(|err| format!("rename {}: {err}", path.display()))?;
    Ok(())
}

/// Read one top-level value from a state file. A missing or malformed file is
/// treated as "no persisted value": the caller keeps its configured default.
pub fn state_file_value(path: &Path, key: &str) -> Option<Value> {
    let raw = std::fs::read(path).ok()?;
    let root: Value = serde_json::from_slice(&raw).ok()?;
    root.get(key).cloned()
}

/// Slot template for pools that grow lanes from a port block.
#[derive(Clone, Debug)]
pub struct LaneTemplate {
    pub id_prefix: String,
    pub base_socks: u16,
    pub base_http: u16,
}

impl LaneTemplate {
    pub fn seed(&self, slot: usize) -> LaneSeed {
        LaneSeed::managed(
            format!("{}{}", self.id_prefix, slot),
            format!("127.0.0.1:{}", self.base_socks as u32 + slot as u32),
            format!("127.0.0.1:{}", self.base_http as u32 + slot as u32),
        )
    }
}

#[derive(Clone, Debug)]
pub struct PoolOptions {
    pub enabled: bool,
    pub size: usize,
    pub rotation: String,
    pub rotation_ttl_s: u64,
    pub default_lease_ttl_s: u64,
    pub max_lease_ttl_s: u64,
    pub cooldown_s: u64,
    pub accounts: Vec<String>,
    pub seeds: Vec<LaneSeed>,
    pub template: Option<LaneTemplate>,
    /// Control-API base URL reported by `pool/stats` (`api` key).
    pub api_url: Option<String>,
    /// Rolling rotate spacing. Zero for the mock stand and unit tests; the
    /// live child driver will use the Go 1-2 s stagger.
    pub rotate_stagger_ms: u64,
    /// Restore attempts after a failed replacement before the lane is left
    /// down (Go bind retry: 12 x 3 s). Tests shrink this.
    pub restore_attempts: u32,
    pub restore_delay_ms: u64,
    /// The driver owns identity selection (WARP accounts on disk); the
    /// manager must not fabricate `acct-NN` placeholders for its lanes.
    pub accounts_managed_by_driver: bool,
    /// Optional provider process (mihomo fleet, static-lane endpoint) that
    /// this daemon owns: single-instance, stderr-logged, restart-backoff and
    /// killed with the daemon. `None` keeps the external-fleet model.
    pub child: Option<ChildSpec>,
    /// Upper bound on concurrently draining replacement lanes. A redraw of a
    /// leased lane allocates a spare port; this caps the transient growth.
    pub replacement_slots: usize,
    /// How long a replaced lane stays reachable for active leases before its
    /// runtime is retired (its own lease TTL is the hard ceiling).
    pub replacement_drain_s: u64,
}

impl Default for PoolOptions {
    fn default() -> Self {
        Self {
            enabled: true,
            size: 4,
            rotation: DEFAULT_ROTATION.to_string(),
            rotation_ttl_s: DEFAULT_ROTATION_TTL_S,
            default_lease_ttl_s: 300,
            max_lease_ttl_s: 3600,
            cooldown_s: 60,
            accounts: Vec::new(),
            seeds: Vec::new(),
            template: None,
            api_url: None,
            rotate_stagger_ms: 0,
            restore_attempts: 12,
            restore_delay_ms: 3_000,
            accounts_managed_by_driver: false,
            child: None,
            replacement_slots: 8,
            replacement_drain_s: 120,
        }
    }
}

#[derive(Clone, Debug)]
struct AccountSlot {
    id: String,
    last_spawn_ms: Option<i64>,
    created_seq: u64,
}

#[derive(Clone, Debug)]
struct SnapEntry {
    state: LaneState,
    generation: u64,
    ip: String,
}

struct Inner {
    options: PoolOptions,
    lanes: Vec<Lane>,
    accounts: Vec<AccountSlot>,
    enabled: bool,
    started: bool,
    epoch: u64,
    rr: usize,
    recent: VecDeque<String>,
    leases: HashMap<String, Lease>,
    lz_seq: u64,
    event_ring: VecDeque<PoolEvent>,
    event_seq: u64,
    snap: HashMap<String, SnapEntry>,
    last_rotate_event_total: u64,
    acquire_total: u64,
    acquire_ok: u64,
    acquire_fail: u64,
    release_total: u64,
    rotate_total: u64,
    restarts: u64,
    started_at_ms: Option<i64>,
    last_acquire_at_ms: Option<i64>,
    last_acquire_err: Option<String>,
    last_rotate_at_ms: Option<i64>,
    /// Rolling start index for `rotate(n)`; Go keeps a shared rotate cursor so
    /// repeated calls walk the fleet instead of hammering the first slots.
    rotate_cursor: usize,
    /// Lane ids with a redraw in flight. Per-lane: redrawing one burned lane
    /// must not block every other lane's recovery behind one global lock
    /// (measured 2026-12-14: gate recovery emitted 61 HTTP 409 "pool busy"
    /// for lane-8 while the first redraw was still handshaking, then gave up;
    /// only restarting the daemon recovered the pool).
    redrawing: HashSet<String>,
    /// Lane ids whose driver.start is running right now, with the generation
    /// being started. `health_tick` must never launch a second start for a
    /// Starting lane whose handshake is still in flight: the generation bump
    /// would discard the first start's result and leak its stack.
    starting: HashMap<String, u64>,
    /// Gate-refused egress IPs -> refusal expiry (ms). The verdict belongs to
    /// the IP, not to one lane: every lane on that IP is withheld, and a lane
    /// that swaps to another IP becomes usable again. TTL is the safety net
    /// when the gateway recovery task is gone.
    gate_refused_ips: HashMap<String, i64>,
}

/// Non-exclusive v2 lease. `lease_id` is the v2 handle; `backend_id` is the
/// stable lane id.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct Lease {
    pub lease_id: String,
    pub backend_id: String,
    pub proxy_url: String,
    pub public_ip: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub country: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    pub anycast: bool,
    pub epoch: u64,
    pub acquired_at: i64,
    pub expires_at: i64,
    pub heartbeats: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub affinity: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
}

/// One sampled pool transition (v2 event ring).
#[derive(Clone, Debug, Serialize)]
pub struct PoolEvent {
    pub seq: u64,
    pub kind: String,
    pub at: i64,
    pub epoch: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct PoolStatus {
    pub enabled: bool,
    pub state: String,
    pub size: usize,
    pub backends: Vec<BackendView>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct BackendStat {
    pub id: String,
    pub state: String,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub managed: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub draining: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replacement_of: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub public_ip: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub country: Option<String>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub socks_addr: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub http_addr: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub up_at: Option<i64>,
    pub requests: u64,
    pub errors: u64,
    pub fails: u32,
    pub rotations: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub account: Option<String>,
    pub direct: bool,
    pub gate_status: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub colo: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct PoolStats {
    pub enabled: bool,
    pub state: String,
    pub size: usize,
    pub total: usize,
    /// Serving lanes available to new leases (`!draining && !retired`).
    pub serving: usize,
    pub up: usize,
    pub starting: usize,
    pub down: usize,
    /// Identities the driver can still bind (Go `/stats` `spares`).
    pub spares: usize,
    pub unique_egresses: usize,
    pub anycast_egresses: usize,
    pub acquire_total: u64,
    pub acquire_ok: u64,
    pub acquire_fail: u64,
    pub release_total: u64,
    pub rotate_total: u64,
    pub restarts: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_acquire_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_acquire_err: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_rotate_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uptime_s: Option<i64>,
    pub backends: Vec<BackendStat>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub child: Option<ChildStatus>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct PoolHealth {
    pub enabled: bool,
    pub total: usize,
    /// Lanes that can accept new leases. Draining/retired lanes excluded.
    pub up: usize,
    pub healthy: bool,
    pub rotation: String,
    pub rotation_ttl_s: u64,
}

/// Internal proxy-front acquire: the public v1 result plus the lane runtime a
/// [`crate::front::LaneConnector`] needs to reach the configured upstream.
#[derive(Clone, Debug)]
pub struct ProxyLease {
    pub lease: AcquireResult,
    pub runtime: LaneRuntime,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct AcquireResult {
    pub id: String,
    pub lease_id: String,
    pub proxy_url: String,
    pub public_ip: String,
    pub country: String,
    pub anycast: bool,
    /// Bound WARP identity (account directory) when the lane is managed.
    pub account: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct RedrawResult {
    pub slot: usize,
    pub id: String,
    /// The redraw allocated a replacement lane on a fresh port and left the
    /// old lane draining its active leases (`replaced_id`).
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub replacement: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub replaced_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub http_addr: String,
    pub state: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub public_ip: String,
    /// The replacement failed and the previous serving identity was restored.
    pub rolled_back: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct PoolSnapshot {
    pub epoch: u64,
    pub enabled: bool,
    pub state: String,
    pub size: usize,
    pub up: usize,
    pub unique_groups: usize,
    pub lanes: Vec<rr_common::Lane>,
}

#[derive(Clone, Debug, Default)]
pub struct RedrawSelector {
    pub slot: Option<usize>,
    pub port: Option<u16>,
    pub id: Option<String>,
}

/// A prepared lane replacement: the runtime to stop, the runtime to start,
/// and the identity/state needed to roll back if the replacement fails.
#[derive(Clone, Debug)]
struct RestartPlan {
    old: LaneRuntime,
    next: LaneRuntime,
    fallback_account: Option<String>,
    old_rotations: u64,
    old_public_ip: Option<String>,
    old_colo: Option<String>,
    old_country: Option<String>,
    old_endpoint: Option<String>,
}

#[derive(Clone, Debug, Default)]
struct RestartOutcome {
    replaced: bool,
    rolled_back: bool,
    error: Option<String>,
}

/// RAII guard for the single-writer rotate path (Go `rotateMu.TryLock`).
struct RotateGuard<'a> {
    flag: &'a AtomicBool,
}

impl Drop for RotateGuard<'_> {
    fn drop(&mut self) {
        self.flag.store(false, Ordering::Release);
    }
}

/// RAII guard for one lane's redraw. Only that lane is busy; other lanes
/// redraw concurrently.
struct RedrawGuard<'a> {
    manager: &'a PoolManager,
    id: String,
}

impl Drop for RedrawGuard<'_> {
    fn drop(&mut self) {
        let mut inner = lock(&self.manager.inner);
        inner.redrawing.remove(&self.id);
    }
}

pub struct PoolManager {
    inner: Mutex<Inner>,
    driver: Arc<dyn LaneDriver>,
    rotate_busy: AtomicBool,
    /// Set by the Arc constructors so enable/disable can start/stop lanes on
    /// a background thread without holding the API call open.
    self_ref: std::sync::OnceLock<std::sync::Weak<PoolManager>>,
    /// Shared `<data-root>/state.json` when the daemon runs this pool live.
    /// Tests and library callers leave it `None`, so nothing is written.
    state_path: Option<PathBuf>,
    /// Single supervised provider process, when configured.
    child: Mutex<ChildSlot>,
}

#[derive(Default)]
struct ChildSlot {
    supervisor: Option<Arc<ChildSupervisor>>,
    error: Option<String>,
}

/// Operator overrides persisted in `state.json` under [`POOL_STATE_KEY`].
#[derive(Clone, Debug, Default, serde::Deserialize)]
struct PersistedPoolOptions {
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    size: Option<usize>,
    #[serde(default)]
    rotation: Option<String>,
}

impl Drop for PoolManager {
    fn drop(&mut self) {
        if let Ok(mut slot) = self.child.lock() {
            if let Some(supervisor) = slot.supervisor.take() {
                supervisor.stop();
            }
        }
    }
}

impl PoolManager {
    pub fn new(options: PoolOptions, driver: Arc<dyn LaneDriver>) -> Arc<Self> {
        Self::with_state_path(options, driver, None)
    }

    /// Build a manager that loads operator overrides (`enabled`, `size`,
    /// `rotation`) from `state_path` and persists every later change there.
    /// Only these three settings are stored; lanes are transient and are
    /// rebuilt from the template on the next start.
    ///
    /// Go writes `pool_enabled`/`pool_size` at the top level of
    /// `state.json`; older Rust builds wrote a nested `pool` object. Both
    /// are read (top level wins) and both are written, so either daemon can
    /// take over the file without losing the operator's setting.
    pub fn with_state_path(
        options: PoolOptions,
        driver: Arc<dyn LaneDriver>,
        state_path: Option<PathBuf>,
    ) -> Arc<Self> {
        let mut options = options;
        if let Some(path) = &state_path {
            let nested = state_file_value(path, POOL_STATE_KEY);
            let top_enabled =
                state_file_value(path, "pool_enabled").and_then(|value| value.as_bool());
            let top_size = state_file_value(path, "pool_size")
                .and_then(|value| value.as_u64())
                .map(|value| value as usize);
            if let Some(value) = nested {
                match serde_json::from_value::<PersistedPoolOptions>(value) {
                    Ok(persisted) => {
                        if top_enabled.is_none() {
                            if let Some(enabled) = persisted.enabled {
                                options.enabled = enabled;
                            }
                        }
                        if top_size.is_none() {
                            if let Some(size) = persisted.size {
                                if (1..=600).contains(&size) {
                                    options.size = size;
                                }
                            }
                        }
                        if let Some(rotation) = persisted.rotation {
                            if !rotation.is_empty() {
                                options.rotation = rotation;
                            }
                        }
                    }
                    Err(err) => {
                        tracing::warn!(
                            state = %path.display(),
                            error = %err,
                            "ignoring malformed persisted pool settings"
                        );
                    }
                }
            }
            if let Some(enabled) = top_enabled {
                options.enabled = enabled;
            }
            if let Some(size) = top_size.filter(|size| (1..=600).contains(size)) {
                options.size = size;
            }
        }
        // Never ask for more lanes than there are identities to bind. The
        // Go service caps the same way (service.go pool size vs accounts).
        if let Some(total) = driver.registered_accounts() {
            if total > 0 && options.size > total {
                options.size = total;
            }
        }
        if driver.owns_accounts() {
            options.accounts_managed_by_driver = true;
        }
        let mut accounts = build_accounts(&options);
        // A disabled pool has no serving lanes (Go `Stop` clears backends);
        // enabling rebuilds them from the template at the persisted size.
        let lanes = if options.enabled {
            build_initial_lanes(&options, &mut accounts, now_ms())
        } else {
            Vec::new()
        };
        let enabled = options.enabled;
        let now = now_ms();
        let mut gate_refused_ips: HashMap<String, i64> = state_path
            .as_ref()
            .and_then(|path| state_file_value(path, "pool_gate_refused_ips"))
            .and_then(|value| serde_json::from_value(value).ok())
            .unwrap_or_default();
        gate_refused_ips.retain(|_, until| *until > now);
        let inner = Inner {
            options,
            lanes,
            accounts,
            enabled,
            started: false,
            epoch: 0,
            rr: 0,
            recent: VecDeque::new(),
            leases: HashMap::new(),
            lz_seq: 0,
            event_ring: VecDeque::new(),
            event_seq: 0,
            snap: HashMap::new(),
            last_rotate_event_total: 0,
            acquire_total: 0,
            acquire_ok: 0,
            acquire_fail: 0,
            release_total: 0,
            rotate_total: 0,
            restarts: 0,
            started_at_ms: None,
            last_acquire_at_ms: None,
            last_acquire_err: None,
            last_rotate_at_ms: None,
            rotate_cursor: 0,
            redrawing: HashSet::new(),
            starting: HashMap::new(),
            gate_refused_ips,
        };
        let manager = Arc::new(Self {
            inner: Mutex::new(inner),
            driver,
            rotate_busy: AtomicBool::new(false),
            self_ref: std::sync::OnceLock::new(),
            state_path,
            child: Mutex::new(ChildSlot::default()),
        });
        let _ = manager.self_ref.set(Arc::downgrade(&manager));
        manager
    }

    pub fn driver_name(&self) -> &'static str {
        self.driver.name()
    }

    /// Start every configured lane with bounded parallelism. Idempotent while
    /// the pool is already running (returns the lane count without respawning).
    pub fn start(&self) -> usize {
        self.ensure_child_started();
        let runtimes = {
            let mut inner = lock(&self.inner);
            if !inner.enabled || inner.started {
                return inner.lanes.len();
            }
            inner.started = true;
            inner.started_at_ms = Some(now_ms());
            inner.epoch = if inner.epoch == 0 { 1 } else { inner.epoch + 1 };
            for lane in &mut inner.lanes {
                lane.generation += 1;
                lane.state = LaneState::Starting;
                lane.fails = 0;
                lane.next_try_ms = None;
            }
            let starting: Vec<(String, u64)> = inner
                .lanes
                .iter()
                .map(|lane| (lane.id.clone(), lane.generation))
                .collect();
            for (id, generation) in starting {
                inner.starting.insert(id, generation);
            }
            inner.lanes.iter().map(runtime_of).collect::<Vec<_>>()
        };
        // `start` is also the normal path after a config-driven boot: without
        // this write the next restart sees a missing state.json, the SQLite
        // row created by account selection (pool_enabled=0/default size) is
        // mistaken for operator intent, and the configured pool comes up
        // disabled. Persist the effective settings before starting lanes.
        self.persist_pool_state();
        let ok = self.start_lanes(&runtimes);
        tracing::info!(
            driver = self.driver.name(),
            lanes = runtimes.len(),
            up = ok,
            "pool started"
        );
        runtimes.len()
    }

    /// Start a batch of lanes: a cheap 64x600 ms TCP prefilter drops external
    /// fronts whose listener answers nothing (Go stand behaviour), then both
    /// halves start in bounded parallel waves. A serial pass over 200 WARP
    /// handshakes used to keep the fleet cold for minutes.
    fn start_lanes(&self, runtimes: &[LaneRuntime]) -> usize {
        let (static_lanes, warp_lanes): (Vec<_>, Vec<_>) =
            runtimes.iter().cloned().partition(|lane| !lane.managed);
        let mut ok = 0usize;
        let (live, dead) = prefilter_fronts(&static_lanes);
        for runtime in dead {
            self.apply_start(
                &runtime,
                Err("static front did not accept TCP within 600 ms".to_string()),
            );
        }
        ok += self.start_in_waves(&live, 16);
        ok += self.start_in_waves(&warp_lanes, 16);
        ok
    }

    fn start_in_waves(&self, runtimes: &[LaneRuntime], width: usize) -> usize {
        let ok = AtomicUsize::new(0);
        for chunk in runtimes.chunks(width.max(1)) {
            std::thread::scope(|scope| {
                for runtime in chunk {
                    let ok = &ok;
                    scope.spawn(move || {
                        let res = self.driver.start(runtime);
                        if self.apply_start(runtime, res) {
                            ok.fetch_add(1, Ordering::Relaxed);
                        }
                    });
                }
            });
        }
        ok.load(Ordering::Relaxed)
    }

    pub fn enabled(&self) -> bool {
        lock(&self.inner).enabled
    }

    pub fn epoch(&self) -> u64 {
        let inner = lock(&self.inner);
        epoch_value_locked(&inner)
    }

    pub fn lane_count(&self) -> usize {
        lock(&self.inner)
            .lanes
            .iter()
            .filter(|lane| !lane.retired)
            .count()
    }

    fn ensure_child_started(&self) {
        let spec = lock(&self.inner).options.child.clone();
        let Some(spec) = spec else { return };
        let mut slot = lock(&self.child);
        if slot.supervisor.is_some() {
            return;
        }
        let base = self
            .state_path
            .as_deref()
            .and_then(Path::parent)
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));
        match ChildSupervisor::start(spec.clone(), &base) {
            Ok(supervisor) => {
                tracing::info!(
                    child = %spec.name,
                    pid = supervisor.status().pid.unwrap_or(0),
                    "supervised child started"
                );
                slot.error = None;
                slot.supervisor = Some(Arc::new(supervisor));
            }
            Err(err) => {
                tracing::error!(child = %spec.name, error = %err, "supervised child start failed");
                slot.error = Some(err);
            }
        }
    }

    fn stop_child(&self) {
        let supervisor = lock(&self.child).supervisor.take();
        if let Some(supervisor) = supervisor {
            supervisor.stop();
        }
    }

    fn child_status(&self) -> Option<ChildStatus> {
        let spec = lock(&self.inner).options.child.clone();
        let slot = lock(&self.child);
        if let Some(supervisor) = slot.supervisor.as_ref() {
            let mut status = supervisor.status();
            if let Some(err) = slot.error.as_ref() {
                status.last_error = Some(err.clone());
            }
            return Some(status);
        }
        let spec = spec?;
        if !spec.is_configured() {
            return None;
        }
        Some(ChildStatus::stopped(&spec, slot.error.clone()))
    }

    pub fn lane(&self, id: &str) -> Option<rr_common::Lane> {
        let inner = lock(&self.inner);
        inner
            .lanes
            .iter()
            .find(|lane| lane.id == id)
            .map(Lane::to_dto)
    }

    pub fn snapshot(&self) -> PoolSnapshot {
        let inner = lock(&self.inner);
        PoolSnapshot {
            epoch: epoch_value_locked(&inner),
            enabled: inner.enabled,
            state: state_locked(&inner),
            size: status_size_locked(&inner),
            up: inner.lanes.iter().filter(|lane| lane.serving()).count(),
            unique_groups: unique_groups_locked(&inner),
            lanes: inner
                .lanes
                .iter()
                .filter(|lane| !lane.retired)
                .map(Lane::to_dto)
                .collect(),
        }
    }

    /// Go stand `/stats` lanes: the bound identity directory, rotations,
    /// probe counters and the serving address of every lane.
    pub fn lane_details(&self) -> Vec<crate::lane::LaneDetail> {
        let inner = lock(&self.inner);
        inner
            .lanes
            .iter()
            .filter(|lane| !lane.retired)
            .map(crate::lane::LaneDetail::from_lane)
            .collect()
    }

    /// Free identities the driver can still bind. Zero when it has no
    /// account reserve of its own (static/mock) or when the file scan fails.
    pub fn spares(&self) -> usize {
        if let Some(spares) = self.driver.spare_accounts() {
            return spares;
        }
        let inner = lock(&self.inner);
        if inner.options.accounts.is_empty() {
            return 0;
        }
        let bound: HashSet<&str> = inner
            .lanes
            .iter()
            .filter(|lane| lane.managed)
            .filter_map(|lane| lane.account.as_deref())
            .collect();
        inner
            .options
            .accounts
            .iter()
            .filter(|account| !bound.contains(account.as_str()))
            .count()
    }

    /// First serving egress in slot order, used by `/api/v1/status` so a
    /// "connected" panel never reports an empty IP while lanes serve.
    pub fn serving_egress(&self) -> Option<crate::lane::LaneDetail> {
        let inner = lock(&self.inner);
        inner
            .lanes
            .iter()
            .find(|lane| lane.serving() && lane.public_ip.is_some())
            .map(crate::lane::LaneDetail::from_lane)
    }

    /// True when at least one managed WARP lane (not a static front) serves.
    pub fn warp_serving(&self) -> bool {
        lock(&self.inner)
            .lanes
            .iter()
            .any(|lane| lane.managed && lane.serving())
    }

    /// v1 `GET /api/v1/pool` shape (Go `pool.Backend` fields).
    /// Pool rotation strategy from the configuration (reported by
    /// `/api/v1/status` and `pool/stats`).
    pub fn rotation(&self) -> String {
        lock(&self.inner).options.rotation.clone()
    }

    pub fn status(&self) -> PoolStatus {
        let inner = lock(&self.inner);
        let shared = anycast_set_locked(&inner);
        let mut backends = Vec::with_capacity(inner.lanes.len());
        for lane in &inner.lanes {
            if lane.retired {
                continue;
            }
            let ip = lane.public_ip.as_deref().filter(|ip| !ip.is_empty());
            backends.push(BackendView::from_lane(
                lane,
                ip.map(|ip| shared.contains(ip)).unwrap_or(false),
            ));
        }
        PoolStatus {
            enabled: inner.enabled,
            state: state_locked(&inner),
            size: status_size_locked(&inner),
            backends,
        }
    }

    pub fn stats(&self) -> PoolStats {
        let driver_spares = self.driver.spare_accounts();
        let child = self.child_status();
        let inner = lock(&self.inner);
        let now = now_ms();
        let mut up = 0usize;
        let mut serving = 0usize;
        let mut starting = 0usize;
        let mut down = 0usize;
        let mut uniq = HashSet::new();
        let mut shared_counts: HashMap<String, usize> = HashMap::new();
        for lane in &inner.lanes {
            if lane.retired {
                continue;
            }
            if lane.serving() {
                serving += 1;
            }
            if lane.state == LaneState::Up {
                up += 1;
                if let Some(ip) = lane.public_ip.as_deref().filter(|ip| !ip.is_empty()) {
                    uniq.insert(ip.to_string());
                    *shared_counts.entry(ip.to_string()).or_default() += 1;
                }
            } else if lane.state == LaneState::Starting {
                starting += 1;
            } else {
                down += 1;
            }
        }
        // Go counts distinct egress IPs that are shared by two or more healthy
        // lanes, not the number of shared groups: two addresses inside one
        // /48 are two anycast egresses.
        let anycast = shared_counts
            .iter()
            .filter(|(_, count)| **count > 1)
            .map(|(ip, _)| ip.clone())
            .collect::<HashSet<_>>()
            .len();
        let started_at = inner.started_at_ms.map(|ms| ms / 1000);
        let uptime_s = inner.started_at_ms.map(|ms| ((now - ms).max(0)) / 1000);
        let spares = driver_spares.unwrap_or_else(|| {
            let bound: HashSet<&str> = inner
                .lanes
                .iter()
                .filter(|lane| !lane.retired)
                .filter_map(|lane| lane.account.as_deref())
                .collect();
            inner
                .accounts
                .iter()
                .filter(|account| !bound.contains(account.id.as_str()))
                .count()
        });
        PoolStats {
            enabled: inner.enabled,
            state: state_locked(&inner),
            size: status_size_locked(&inner),
            total: inner.lanes.iter().filter(|lane| !lane.retired).count(),
            serving,
            up,
            starting,
            down,
            spares,
            unique_egresses: uniq.len(),
            anycast_egresses: anycast,
            acquire_total: inner.acquire_total,
            acquire_ok: inner.acquire_ok,
            acquire_fail: inner.acquire_fail,
            release_total: inner.release_total,
            rotate_total: inner.rotate_total,
            restarts: inner.restarts,
            last_acquire_at: inner.last_acquire_at_ms.map(|ms| ms / 1000),
            last_acquire_err: inner.last_acquire_err.clone(),
            last_rotate_at: inner.last_rotate_at_ms.map(|ms| ms / 1000),
            started_at,
            uptime_s,
            backends: inner
                .lanes
                .iter()
                .filter(|lane| !lane.retired)
                .map(|lane| BackendStat {
                    id: lane.id.clone(),
                    state: lane.v1_state().to_string(),
                    managed: lane.managed,
                    draining: lane.draining,
                    replacement_of: lane.replacement_of.clone(),
                    public_ip: lane.public_ip.clone(),
                    country: lane.country.clone(),
                    socks_addr: lane.socks.clone(),
                    http_addr: lane.proxy.trim_start_matches("http://").to_string(),
                    endpoint: lane.endpoint.clone(),
                    up_at: lane.up_at_ms.map(|ms| ms / 1000),
                    requests: lane.requests,
                    errors: lane.errors,
                    fails: lane.fails,
                    rotations: lane.rotations,
                    account: lane.account.clone(),
                    direct: lane.direct,
                    gate_status: lane.gate_status,
                    colo: lane.colo.clone(),
                })
                .collect(),
            api: inner.options.api_url.clone(),
            child,
        }
    }

    pub fn health(&self) -> PoolHealth {
        let inner = lock(&self.inner);
        let up = inner.lanes.iter().filter(|lane| lane.serving()).count();
        let rotation = if inner.options.rotation.is_empty() {
            DEFAULT_ROTATION.to_string()
        } else {
            inner.options.rotation.clone()
        };
        let ttl = if inner.options.rotation_ttl_s == 0 {
            DEFAULT_ROTATION_TTL_S
        } else {
            inner.options.rotation_ttl_s
        };
        PoolHealth {
            enabled: inner.enabled,
            total: inner.lanes.iter().filter(|lane| !lane.retired).count(),
            up,
            healthy: inner.enabled && up > 0,
            rotation,
            rotation_ttl_s: ttl,
        }
    }

    /// v1 acquire: non-exclusive lease keyed by the stable lane id.
    pub fn acquire(&self) -> Result<AcquireResult, PoolError> {
        self.acquire_inner().map(|(lease, _)| lease)
    }

    /// Acquire for a proxy front: same pick/counters as v1, plus the lane's
    /// socks/http upstream endpoints. The caller must `release` the lease
    /// when the tunnel ends.
    pub fn acquire_for_proxy(&self) -> Result<ProxyLease, PoolError> {
        self.acquire_inner()
            .map(|(lease, runtime)| ProxyLease { lease, runtime })
    }

    fn acquire_inner(&self) -> Result<(AcquireResult, LaneRuntime), PoolError> {
        let now = now_ms();
        let mut inner = lock(&self.inner);
        prune_gate_refusals_locked(&mut inner, now);
        if !inner.enabled {
            return Err(PoolError::disabled());
        }
        if inner.lanes.is_empty() {
            inner.acquire_total += 1;
            inner.acquire_fail += 1;
            inner.last_acquire_at_ms = Some(now);
            inner.last_acquire_err = Some("no healthy pool backend".into());
            return Err(PoolError::no_healthy());
        }
        let seen: HashSet<String> = inner.recent.iter().cloned().collect();
        let src = &inner.lanes;
        let n = src.len();
        let chosen = best_candidate(src, inner.rr, &seen, false, &HashSet::new());
        let (idx, unique) = match chosen {
            Some((idx, unique)) => (idx, unique),
            None => {
                inner.acquire_total += 1;
                inner.acquire_fail += 1;
                inner.last_acquire_at_ms = Some(now);
                inner.last_acquire_err = Some("no healthy pool backend".into());
                return Err(PoolError::no_healthy());
            }
        };
        if !unique {
            // Every healthy group was already handed out in this cycle:
            // start a new cycle, like the Go Acquire fallback.
            inner.recent.clear();
        }
        inner.rr = (idx + 1) % n;
        let key = lane_group_key(&inner.lanes[idx]);
        remember_recent_locked(&mut inner, key);
        inner.lanes[idx].requests += 1;
        inner.lanes[idx].last_lease_ms = Some(now);
        inner.acquire_total += 1;
        inner.acquire_ok += 1;
        inner.last_acquire_at_ms = Some(now);
        inner.last_acquire_err = None;
        let lane = &inner.lanes[idx];
        let anycast = is_anycast_locked(&inner, lane.public_ip.as_deref());
        let runtime = runtime_of(lane);
        Ok((
            AcquireResult {
                id: lane.id.clone(),
                lease_id: lane.id.clone(),
                proxy_url: lane.proxy.clone(),
                public_ip: lane.public_ip.clone().unwrap_or_default(),
                country: lane.country.clone().unwrap_or_default(),
                anycast,
                account: lane
                    .account
                    .clone()
                    .filter(|value| !value.trim().is_empty()),
            },
            runtime,
        ))
    }

    /// v1 release: confirmation only. Workers are shared, never exclusive.
    pub fn release(&self, lease_id: &str) -> Result<(), PoolError> {
        let mut inner = lock(&self.inner);
        if !inner.enabled {
            return Err(PoolError::disabled());
        }
        if inner
            .lanes
            .iter()
            .any(|lane| lane.id == lease_id && !lane.retired)
        {
            inner.release_total += 1;
            Ok(())
        } else {
            Err(PoolError::new(
                PoolErrorKind::UnknownLease,
                format!("unknown lease: {lease_id}"),
            ))
        }
    }

    /// v2 batch acquire: up to `n` leases, distinct /64 inside the batch when
    /// possible. Falls back to already-seen groups instead of returning 503
    /// for a remainder, exactly like the Go lease registry.
    pub fn acquire_leases(
        &self,
        n: usize,
        ttl_s: u64,
        affinity: Option<String>,
        owner: Option<String>,
    ) -> Result<Vec<Lease>, PoolError> {
        let n = n.clamp(1, 16);
        let ttl = self.clamp_ttl(ttl_s);
        let now = now_ms();
        let mut inner = lock(&self.inner);
        prune_gate_refusals_locked(&mut inner, now);
        if !inner.enabled {
            return Err(PoolError::disabled());
        }
        if inner.lanes.is_empty() {
            return Err(PoolError::no_healthy());
        }
        let mut seen: HashSet<String> = inner.recent.iter().cloned().collect();
        // A group may repeat (the fallback branch), but a LANE must not: one
        // acquire(n) handing the same proxy n times overloads a single egress
        // and hides the real capacity (regression test below).
        let mut picked: HashSet<usize> = HashSet::new();
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            let Some((idx, unique)) =
                best_candidate(&inner.lanes, inner.rr, &seen, false, &picked)
            else {
                break;
            };
            picked.insert(idx);
            if unique {
                let key = lane_group_key(&inner.lanes[idx]);
                seen.insert(key);
            }
            inner.rr = (idx + 1) % inner.lanes.len();
            let key = lane_group_key(&inner.lanes[idx]);
            remember_recent_locked(&mut inner, key);
            inner.lz_seq += 1;
            inner.lanes[idx].requests += 1;
            inner.lanes[idx].last_lease_ms = Some(now);
            let lane = &inner.lanes[idx];
            let anycast = is_anycast_locked(&inner, lane.public_ip.as_deref());
            let lease = Lease {
                lease_id: format!("lz_{}", inner.lz_seq),
                backend_id: lane.id.clone(),
                proxy_url: lane.proxy.clone(),
                public_ip: lane.public_ip.clone().unwrap_or_default(),
                country: lane.country.clone(),
                endpoint: lane.endpoint.clone(),
                anycast,
                epoch: epoch_value_locked(&inner),
                acquired_at: now / 1000,
                expires_at: (now + (ttl as i64) * 1000) / 1000,
                heartbeats: 0,
                affinity: affinity.clone(),
                owner: owner.clone(),
            };
            inner.leases.insert(lease.lease_id.clone(), lease.clone());
            out.push(lease);
        }
        if out.is_empty() {
            return Err(PoolError::no_healthy());
        }
        Ok(out)
    }

    fn clamp_ttl(&self, ttl_s: u64) -> u64 {
        let inner = lock(&self.inner);
        let default = inner.options.default_lease_ttl_s.max(1);
        let max = inner.options.max_lease_ttl_s.max(default);
        if ttl_s == 0 {
            default
        } else {
            ttl_s.min(max)
        }
    }

    pub fn heartbeat(
        &self,
        ids: &[String],
        ttl_s: u64,
    ) -> Result<(Vec<String>, Vec<String>, u64), PoolError> {
        let ttl = self.clamp_ttl(ttl_s);
        let now = now_ms();
        let mut inner = lock(&self.inner);
        if !inner.enabled {
            return Err(PoolError::disabled());
        }
        sweep_expired_locked(&mut inner, now);
        let mut extended = Vec::new();
        let mut unknown = Vec::new();
        for id in ids {
            match inner.leases.get_mut(id) {
                Some(lease) => {
                    lease.expires_at = (now + (ttl as i64) * 1000) / 1000;
                    lease.heartbeats = lease.heartbeats.saturating_add(1);
                    extended.push(id.clone());
                }
                None => unknown.push(id.clone()),
            }
        }
        Ok((extended, unknown, epoch_value_locked(&inner)))
    }

    pub fn release_leases(&self, ids: &[String]) -> Result<(Vec<String>, Vec<String>), PoolError> {
        let mut inner = lock(&self.inner);
        if !inner.enabled {
            return Err(PoolError::disabled());
        }
        let mut released = Vec::new();
        let mut unknown = Vec::new();
        for id in ids {
            if inner.leases.remove(id).is_some() {
                released.push(id.clone());
            } else {
                unknown.push(id.clone());
            }
        }
        Ok((released, unknown))
    }

    pub fn live_leases(&self) -> Result<(Vec<Lease>, u64), PoolError> {
        let now = now_ms();
        let mut inner = lock(&self.inner);
        if !inner.enabled {
            return Err(PoolError::disabled());
        }
        sweep_expired_locked(&mut inner, now);
        let mut out: Vec<Lease> = inner.leases.values().cloned().collect();
        out.sort_by(|a, b| a.lease_id.cmp(&b.lease_id));
        Ok((out, epoch_value_locked(&inner)))
    }

    /// Mark a lane healthy/admitted with the egress the caller observed.
    pub fn mark_ok(&self, lane_id: &str, info: ProbeInfo) -> Result<(), PoolError> {
        let now = now_ms();
        let mut inner = lock(&self.inner);
        let idx = inner
            .lanes
            .iter()
            .position(|lane| lane.id == lane_id)
            .ok_or_else(|| {
                PoolError::new(PoolErrorKind::NotFound, format!("unknown lane: {lane_id}"))
            })?;
        let has_ip = info
            .public_ip
            .as_deref()
            .map(|ip| !ip.is_empty())
            .unwrap_or(false)
            || inner.lanes[idx]
                .public_ip
                .as_deref()
                .map(|ip| !ip.is_empty())
                .unwrap_or(false);
        if !has_ip {
            return Err(PoolError::bad_request("public_ip is required"));
        }
        let new_ip_key = info
            .public_ip
            .as_deref()
            .map(str::trim)
            .filter(|ip| !ip.is_empty())
            .map(str::to_string);
        let clear_gate = new_ip_key
            .as_deref()
            .is_some_and(|key| !inner.gate_refused_ips.contains_key(key));
        inner.lanes[idx].set_ok(info.public_ip, info.colo, info.country, now);
        if clear_gate && inner.lanes[idx].gate_status == 429 {
            inner.lanes[idx].gate_status = 0;
        }
        if let Some(endpoint) = info.endpoint {
            inner.lanes[idx].endpoint = Some(endpoint);
        }
        Ok(())
    }

    /// Mark a lane rate-limited: it leaves the pick set for `retry_after_s`
    /// and loses half its score. No worker is killed; lease expiry never
    /// touches workers (non-exclusive economy).
    pub fn mark_429(&self, lane_id: &str, retry_after_s: u64) -> Result<(), PoolError> {
        let now = now_ms();
        let mut inner = lock(&self.inner);
        let default = inner.options.cooldown_s;
        let idx = inner
            .lanes
            .iter()
            .position(|lane| lane.id == lane_id)
            .ok_or_else(|| {
                PoolError::new(PoolErrorKind::NotFound, format!("unknown lane: {lane_id}"))
            })?;
        let wait = if retry_after_s == 0 {
            if default == 0 {
                60
            } else {
                default
            }
        } else {
            retry_after_s
        };
        inner.lanes[idx].set_cooldown(wait, now, format!("429 retry_after={wait}s"));
        Ok(())
    }

    /// The gate answered 429 for this lane's egress IP. The verdict belongs
    /// to the IP, not the lane: every lane on that IP is withheld, and the
    /// lane is expected to swap to a new IP. A TTL (RR_GATE_REFUSAL_TTL_S,
    /// default 10 min) is the safety net if no probe or swap ever arrives.
    pub fn mark_gate_refused(&self, lane_id: &str) -> Result<(), PoolError> {
        let now = now_ms();
        let mut inner = lock(&self.inner);
        prune_gate_refusals_locked(&mut inner, now);
        let idx = inner
            .lanes
            .iter()
            .position(|lane| lane.id == lane_id)
            .ok_or_else(|| {
                PoolError::new(PoolErrorKind::NotFound, format!("unknown lane: {lane_id}"))
            })?;
        let key = gate_ip_key(&inner.lanes[idx]);
        let mut changed = false;
        if let Some(key) = key {
            let until = now + gate_refusal_ttl_ms();
            inner.gate_refused_ips.insert(key.clone(), until);
            for lane in &mut inner.lanes {
                if gate_ip_key(lane).as_deref() == Some(key.as_str()) {
                    lane.gate_status = 429;
                    lane.last_error = Some("gate 429; IP withheld until probe 200/swap".to_string());
                }
            }
            changed = true;
        } else {
            inner.lanes[idx].gate_status = 429;
            inner.lanes[idx].last_error = Some("gate 429; awaiting probe 200".to_string());
        }
        let map = inner.gate_refused_ips.clone();
        drop(inner);
        if changed {
            self.persist_gate_refusals(&map);
        }
        Ok(())
    }

    /// A shaped gate probe (or a swap to a fresh IP) admitted this egress.
    pub fn mark_gate_ok(&self, lane_id: &str, public_ip: &str) -> Result<(), PoolError> {
        let now = now_ms();
        let mut inner = lock(&self.inner);
        prune_gate_refusals_locked(&mut inner, now);
        let idx = inner
            .lanes
            .iter()
            .position(|lane| lane.id == lane_id)
            .ok_or_else(|| {
                PoolError::new(PoolErrorKind::NotFound, format!("unknown lane: {lane_id}"))
            })?;
        let old_key = gate_ip_key(&inner.lanes[idx]);
        let ip = (!public_ip.trim().is_empty()).then(|| public_ip.to_string());
        inner.lanes[idx].set_ok(ip, None, None, now);
        inner.lanes[idx].gate_status = 200;
        inner.lanes[idx].last_error = None;
        let new_key = gate_ip_key(&inner.lanes[idx]);
        let mut keys: HashSet<String> = HashSet::new();
        if let Some(key) = old_key {
            keys.insert(key);
        }
        if let Some(key) = new_key {
            keys.insert(key);
        }
        if !public_ip.trim().is_empty() {
            keys.insert(public_ip.trim().to_string());
        }
        let mut removed = false;
        for key in &keys {
            if inner.gate_refused_ips.remove(key).is_some() {
                removed = true;
            }
        }
        for (i, lane) in inner.lanes.iter_mut().enumerate() {
            if i != idx
                && lane.gate_status == 429
                && gate_ip_key(lane).is_some_and(|key| keys.contains(&key))
            {
                lane.gate_status = 0;
                lane.last_error = None;
            }
        }
        let map = inner.gate_refused_ips.clone();
        drop(inner);
        if removed {
            self.persist_gate_refusals(&map);
        }
        Ok(())
    }

    fn persist_gate_refusals(&self, map: &HashMap<String, i64>) {
        let Some(path) = &self.state_path else {
            return;
        };
        if let Err(err) = update_state_file(
            path,
            &[("pool_gate_refused_ips", json!(map))],
        ) {
            tracing::warn!(state = %path.display(), error = %err, "persist gate refusals");
        }
    }

    /// Mark a transport/probe failure explicitly (e.g. the gate saw no bytes).
    pub fn mark_failure(&self, lane_id: &str, message: impl Into<String>) -> Result<(), PoolError> {
        let now = now_ms();
        let mut inner = lock(&self.inner);
        let idx = inner
            .lanes
            .iter()
            .position(|lane| lane.id == lane_id)
            .ok_or_else(|| {
                PoolError::new(PoolErrorKind::NotFound, format!("unknown lane: {lane_id}"))
            })?;
        inner.lanes[idx].set_failure(message, now, true);
        inner.lanes[idx].next_try_ms = Some(now + 15_000);
        Ok(())
    }

    /// One health pass, matching the Go stand's economy:
    ///   * a healthy lane is probed only when its egress is empty or the
    ///     cached verdict is older than 90 s, at most 24 wide;
    ///   * a dead lane is stopped (releasing listeners/stack) and started
    ///     again after its backoff, advancing the identity after repeated
    ///     failures;
    ///   * a cooled-down egress is replaced by a fresh handshake;
    ///   * duplicate `/64`s are converged to two lanes per group.
    pub fn health_tick(&self) {
        let now = now_ms();
        let mut restart_slots: Vec<(usize, bool)> = Vec::new();
        let mut probe_tasks: Vec<LaneRuntime> = Vec::new();
        {
            let mut inner = lock(&self.inner);
            if !inner.enabled {
                return;
            }
            for idx in 0..inner.lanes.len() {
                // A lane with a live lease may still be streaming an answer.
                // Never stop/restart it here: the stream would be cut.
                let busy = live_lease_count_locked(&inner, &inner.lanes[idx].id, now) > 0;
                let start_in_flight = {
                    let current = &inner.lanes[idx];
                    matches!(inner.starting.get(&current.id), Some(g) if *g == current.generation)
                };
                let lane = &mut inner.lanes[idx];
                if lane.retired || lane.draining || busy {
                    // A replaced lane serves only its existing leases; it is
                    // never restarted, probed or picked. `reap_draining`
                    // retires it when the last lease is gone.
                    continue;
                }
                match lane.state {
                    LaneState::Cooldown
                        if lane.cooldown_until_ms.map(|at| now >= at).unwrap_or(true) =>
                    {
                        // A spent egress is replaced by a fresh handshake, not
                        // by waiting for the old address to become usable.
                        let advance = true;
                        restart_slots.push((idx, advance));
                    }
                    LaneState::Dead if lane.next_try_ms.map(|at| now >= at).unwrap_or(false) => {
                        let advance = lane.consecutive_start_failures >= 2 || lane.fails >= 2;
                        restart_slots.push((idx, advance));
                    }
                    LaneState::Starting => {
                        // A start that landed leaves the lane Up; a Starting
                        // lane whose driver runtime vanished needs a start,
                        // not a probe (a probe cannot bind a missing lane).
                        // A start already in flight is left alone: launching
                        // a second one bumps the generation and discards the
                        // first result (measured: redraw returned "starting"
                        // and left a duplicate WARP stack behind).
                        if !start_in_flight && !self.driver.lane_running(lane.slot) {
                            let advance = lane.consecutive_start_failures >= 2 || lane.fails >= 2;
                            restart_slots.push((idx, advance));
                        }
                    }
                    LaneState::Up => {
                        // Go prober economy: a healthy lane is touched only
                        // when the cached verdict is 90 s old. Two failures
                        // therefore span ~3 min before the lane is marked
                        // down, never one 5 s tick.
                        let due = lane
                            .last_probe_ms
                            .map(|at| now - at >= 90_000)
                            .unwrap_or(true);
                        if due {
                            lane.last_probe_ms = Some(now);
                            probe_tasks.push(runtime_of(lane));
                        }
                    }
                    _ => {}
                }
            }
        }
        let plans: Vec<RestartPlan> = restart_slots
            .into_iter()
            .filter_map(|(slot, advance)| self.prepare_restart(slot, advance, false))
            .collect();
        self.run_restarts(plans, 8);
        // Egress probes: 24 workers, like the Go prober, and only the lanes
        // due above. A failure removes the lane from the pick set after two
        // consecutive verdicts (roughly the Go ~3 min window at this cadence).
        for chunk in probe_tasks.chunks(24) {
            std::thread::scope(|scope| {
                for runtime in chunk {
                    scope.spawn(move || match self.driver.probe(runtime) {
                        Ok(info) => self.apply_ok(runtime, info),
                        Err(err) => self.apply_probe_failure(runtime, err),
                    });
                }
            });
        }
        self.prune_duplicate_groups();
        self.reap_draining(now);
    }

    /// Retire replaced lanes whose drain window elapsed and whose active
    /// leases are gone. The lease TTL bounds the wait even if a client never
    /// calls release.
    fn reap_draining(&self, now: i64) {
        let mut retire: Vec<(usize, LaneRuntime)> = Vec::new();
        {
            let inner = lock(&self.inner);
            if !inner.enabled {
                return;
            }
            for (idx, lane) in inner.lanes.iter().enumerate() {
                if !lane.draining || lane.retired {
                    continue;
                }
                let deadline = lane.drain_deadline_ms.unwrap_or(now);
                if deadline > now {
                    continue;
                }
                if live_lease_count_locked(&inner, &lane.id, now) > 0 {
                    continue;
                }
                retire.push((idx, runtime_of(lane)));
            }
        }
        for (idx, runtime) in retire {
            self.driver.stop(&runtime);
            let mut inner = lock(&self.inner);
            let epoch = inner.epoch;
            let retired_id = if let Some(lane) = inner.lanes.get_mut(idx) {
                if lane.id == runtime.id && lane.draining {
                    lane.state = LaneState::Dead;
                    lane.draining = false;
                    lane.retired = true;
                    lane.last_error = Some("draining lane retired".to_string());
                    Some(lane.id.clone())
                } else {
                    None
                }
            } else {
                None
            };
            if let Some(id) = retired_id {
                emit_locked(
                    &mut inner,
                    "pool.replaced_lane_retired",
                    epoch,
                    now,
                    Some(json!({"id": id, "slot": idx})),
                );
            }
        }
    }

    /// Mark a lane for a controlled restart and return the old/new runtimes.
    /// `advance_account` asks the driver for a different identity (rotate,
    /// heal after repeated failures, duplicate `/64`); otherwise the current
    /// identity is pinned (redraw keeps the account, a fresh handshake).
    fn prepare_restart(
        &self,
        slot: usize,
        advance_account: bool,
        count_rotation: bool,
    ) -> Option<RestartPlan> {
        let now = now_ms();
        let mut inner = lock(&self.inner);
        if slot >= inner.lanes.len() || !inner.lanes[slot].managed {
            return None;
        }
        {
            let lane = &inner.lanes[slot];
            if matches!(inner.starting.get(&lane.id), Some(g) if *g == lane.generation) {
                return None;
            }
        }
        let old = runtime_of(&inner.lanes[slot]);
        let chosen = if advance_account {
            pick_account_locked(&mut inner.accounts, now)
        } else {
            None
        };
        let lane = &mut inner.lanes[slot];
        let old_rotations = lane.rotations;
        lane.generation += 1;
        lane.state = LaneState::Starting;
        lane.public_ip = None;
        lane.group64 = None;
        lane.colo = None;
        lane.up_at_ms = None;
        lane.cooldown_until_ms = None;
        lane.next_try_ms = None;
        lane.fails = 0;
        lane.last_error = None;
        if advance_account {
            lane.account = chosen;
        }
        if count_rotation {
            lane.rotations = lane.rotations.saturating_add(1);
        }
        let mut next = runtime_of(lane);
        // A redraw keeps the WARP identity but must move to another SS/SOCKS5
        // path: the same path returns the same colo and the same burned /64.
        next.avoid_account = advance_account || count_rotation;
        inner.starting.insert(next.id.clone(), next.generation);
        let fallback_account = old.account.clone();
        let old_public_ip = old.public_ip.clone();
        let old_colo = old.colo.clone();
        let old_country = old.country.clone();
        let old_endpoint = old.endpoint.clone();
        Some(RestartPlan {
            old,
            next,
            fallback_account,
            old_rotations,
            old_public_ip,
            old_colo,
            old_country,
            old_endpoint,
        })
    }

    fn run_restarts(&self, plans: Vec<RestartPlan>, width: usize) -> usize {
        let ok = AtomicUsize::new(0);
        for chunk in plans.chunks(width.max(1)) {
            std::thread::scope(|scope| {
                for plan in chunk {
                    let ok = &ok;
                    scope.spawn(move || {
                        if self.apply_restart(plan.clone()).replaced {
                            ok.fetch_add(1, Ordering::Relaxed);
                        }
                    });
                }
            });
        }
        ok.load(Ordering::Relaxed)
    }

    /// Replace one lane's runtime. The old runtime is stopped first (its
    /// listeners and stack are released), the replacement is verified by the
    /// driver's start probe, and a failed replacement is rolled back to the
    /// previous account/path with the Go 12 x 3 s bind retry so a redraw never
    /// shrinks the fleet.
    fn apply_restart(&self, plan: RestartPlan) -> RestartOutcome {
        self.driver.stop(&plan.old);
        let outcome = match self.driver.start(&plan.next) {
            Ok(info) => {
                self.apply_ok(&plan.next, info);
                RestartOutcome {
                    replaced: true,
                    rolled_back: false,
                    error: None,
                }
            }
            Err(err) => {
                tracing::warn!(
                    slot = plan.next.slot,
                    id = %plan.next.id,
                    error = %err,
                    "lane replacement failed; restoring the serving identity"
                );
                let restored = self.restore_lane(&plan, &err);
                RestartOutcome {
                    replaced: false,
                    rolled_back: restored,
                    error: Some(if restored {
                        err
                    } else {
                        format!("{err}; restore failed")
                    }),
                }
            }
        };
        self.release_starting(&plan.next.id, plan.next.generation);
        outcome
    }

    fn release_starting(&self, id: &str, generation: u64) {
        let mut inner = lock(&self.inner);
        if matches!(inner.starting.get(id), Some(g) if *g == generation) {
            inner.starting.remove(id);
        }
    }

    /// Roll a lane back onto the identity it was serving with. Returns true
    /// when the old lane answered again. Retries the bind/start after the
    /// replacement's listeners release asynchronously (Go 12 x 3 s).
    fn restore_lane(&self, plan: &RestartPlan, replacement_error: &str) -> bool {
        let (attempts, delay_ms) = {
            let inner = lock(&self.inner);
            (
                inner.options.restore_attempts.max(1),
                inner.options.restore_delay_ms,
            )
        };
        let mut last_error = replacement_error.to_string();
        for attempt in 0..attempts {
            if attempt > 0 && delay_ms > 0 {
                std::thread::sleep(Duration::from_millis(delay_ms));
            }
            let restore = {
                let mut inner = lock(&self.inner);
                let Some(lane) = inner.lanes.get_mut(plan.next.slot) else {
                    return false;
                };
                lane.generation += 1;
                lane.state = LaneState::Starting;
                lane.public_ip = plan.old_public_ip.clone();
                lane.group64 = plan.old_public_ip.as_deref().and_then(crate::lane::group64);
                lane.colo = plan.old_colo.clone();
                lane.country = plan.old_country.clone();
                lane.endpoint = plan.old_endpoint.clone();
                lane.up_at_ms = None;
                lane.cooldown_until_ms = None;
                lane.next_try_ms = None;
                lane.fails = 0;
                lane.account = plan.fallback_account.clone();
                lane.rotations = plan.old_rotations;
                let mut runtime = runtime_of(lane);
                runtime.avoid_account = false;
                runtime
            };
            // Release anything the failed replacement left behind before the
            // retry (the Go stand sleeps for the same reason).
            self.driver.stop(&restore);
            match self.driver.start(&restore) {
                Ok(info) => {
                    self.apply_ok(&restore, info);
                    let mut inner = lock(&self.inner);
                    if let Some(lane) = inner.lanes.get_mut(plan.next.slot) {
                        lane.last_error = Some(format!(
                            "replacement failed ({replacement_error}); restored previous identity"
                        ));
                    }
                    return true;
                }
                Err(err) => last_error = err,
            }
        }
        let now = now_ms();
        let mut inner = lock(&self.inner);
        if let Some(lane) = inner.lanes.get_mut(plan.next.slot) {
            lane.state = LaneState::Dead;
            lane.errors = lane.errors.saturating_add(1);
            lane.fails = lane.fails.saturating_add(1);
            lane.last_error = Some(format!("{replacement_error}; restore failed: {last_error}"));
            lane.next_try_ms = Some(now + 15_000);
        }
        false
    }

    /// Collapse egress groups to at most two lanes: the highest-index excess
    /// lane yields and restarts on another identity. Two tries per lane, then
    /// the duplicate is accepted (endless churn costs more than the shared
    /// quota), matching the Go egress prober.
    fn prune_duplicate_groups(&self) {
        let now = now_ms();
        let mut slots = Vec::new();
        {
            let mut inner = lock(&self.inner);
            let mut groups: HashMap<String, Vec<usize>> = HashMap::new();
            for (idx, lane) in inner.lanes.iter().enumerate() {
                if lane.state != LaneState::Up || !lane.managed || lane.draining || lane.retired {
                    continue;
                }
                if live_lease_count_locked(&inner, &lane.id, now) > 0 {
                    continue;
                }
                if let Some(group) = lane.group64.as_deref().filter(|group| !group.is_empty()) {
                    groups.entry(group.to_string()).or_default().push(idx);
                }
            }
            for members in groups.values() {
                if members.len() <= 2 {
                    continue;
                }
                let Some(&highest) = members.iter().max() else {
                    continue;
                };
                if inner.lanes[highest].dup_tries >= 2 {
                    continue;
                }
                inner.lanes[highest].dup_tries += 1;
                slots.push(highest);
            }
        }
        let plans: Vec<RestartPlan> = slots
            .into_iter()
            .filter_map(|slot| self.prepare_restart(slot, true, false))
            .collect();
        self.run_restarts(plans, 8);
    }

    /// Rotate up to `requested` serving managed lanes onto the freshest
    /// unused account and a new handshake, bumping the epoch. Static lanes
    /// are left untouched. Default 5 (Go `/api/v1/pool/rotate`), bounded to 64
    /// per call so a large `n` cannot occupy the control API for minutes.
    pub fn rotate(&self, requested: usize) -> Result<usize, PoolError> {
        let _guard = self.begin_rotate()?;
        let (targets, stagger) = {
            let mut inner = lock(&self.inner);
            if !inner.enabled {
                return Err(PoolError::disabled());
            }
            let total = inner.lanes.len();
            if total == 0 {
                return Ok(0);
            }
            let wanted = requested.clamp(1, 64);
            let mut targets = Vec::with_capacity(wanted);
            for offset in 0..total {
                let idx = (inner.rotate_cursor + offset) % total;
                let lane = &inner.lanes[idx];
                if lane.managed
                    && lane.state == LaneState::Up
                    && live_lease_count_locked(&inner, &lane.id, now_ms()) == 0
                {
                    targets.push(idx);
                    if targets.len() == wanted {
                        break;
                    }
                }
            }
            inner.rotate_cursor = (inner.rotate_cursor + targets.len().max(1)) % total;
            inner.rotate_total += 1;
            inner.last_rotate_at_ms = Some(now_ms());
            inner.epoch += 1;
            inner.restarts = inner.restarts.saturating_add(targets.len() as u64);
            (targets, inner.options.rotate_stagger_ms)
        };
        let plans: Vec<RestartPlan> = targets
            .into_iter()
            .filter_map(|slot| self.prepare_restart(slot, true, true))
            .collect();
        let ok = AtomicUsize::new(0);
        for chunk in plans.chunks(8) {
            std::thread::scope(|scope| {
                for plan in chunk {
                    let ok = &ok;
                    scope.spawn(move || {
                        if self.apply_restart(plan.clone()).replaced {
                            ok.fetch_add(1, Ordering::Relaxed);
                        }
                    });
                }
            });
            if stagger > 0 {
                std::thread::sleep(Duration::from_millis(stagger));
            }
        }
        let rotated = ok.load(Ordering::Relaxed);
        tracing::info!(requested, rotated, "pool rotated");
        Ok(rotated)
    }

    /// Redraw one lane's handshake while keeping its account. The replacement
    /// is verified by the driver's start probe; if it fails the previous
    /// identity is restored with the Go bind retry instead of losing a
    /// serving lane.
    pub fn redraw(&self, selector: RedrawSelector) -> Result<RedrawResult, PoolError> {
        let now = now_ms();
        let (slot, lease_holders, lane_id) = {
            let mut inner = lock(&self.inner);
            if !inner.enabled {
                return Err(PoolError::disabled());
            }
            if self.rotate_busy.load(Ordering::Acquire) {
                return Err(PoolError::new(
                    PoolErrorKind::Busy,
                    "pool busy: a rotate or pool-wide operation is already running",
                ));
            }
            let slot = match selector.slot {
                Some(slot) => slot,
                None => find_slot_locked(&inner.lanes, selector.port, selector.id.as_deref())
                    .ok_or_else(|| {
                        PoolError::new(
                            PoolErrorKind::NotFound,
                            "slot not found: give slot, port or id",
                        )
                    })?,
            };
            if slot >= inner.lanes.len() {
                return Err(PoolError::new(
                    PoolErrorKind::NotFound,
                    format!("slot {slot} out of range (size {})", inner.lanes.len()),
                ));
            }
            let old = &inner.lanes[slot];
            if !old.managed {
                return Err(PoolError::new(
                    PoolErrorKind::StaticLane,
                    format!(
                        "slot {slot} is a static backend (externally rotated by the fleet; no worker to redraw)"
                    ),
                ));
            }
            if old.retired {
                return Err(PoolError::new(
                    PoolErrorKind::NotFound,
                    format!("slot {slot} is retired; redraw its replacement"),
                ));
            }
            if old.draining {
                return Err(PoolError::new(
                    PoolErrorKind::Busy,
                    format!(
                        "slot {slot} is draining after replacement; redraw the replacement {}",
                        old.replacement_of.clone().unwrap_or_default()
                    ),
                ));
            }
            let lane_id = old.id.clone();
            if inner.redrawing.contains(&lane_id) {
                return Err(PoolError::new(
                    PoolErrorKind::Busy,
                    format!("lane {lane_id} is already redrawing"),
                ));
            }
            if matches!(inner.starting.get(&lane_id), Some(g) if *g == old.generation) {
                return Err(PoolError::new(
                    PoolErrorKind::Busy,
                    format!("lane {lane_id} is already restarting"),
                ));
            }
            let leases = live_lease_count_locked(&inner, &lane_id, now);
            inner.epoch += 1;
            inner.last_rotate_at_ms = Some(now);
            inner.restarts = inner.restarts.saturating_add(1);
            inner.redrawing.insert(lane_id.clone());
            (slot, leases, lane_id)
        };
        let _guard = RedrawGuard {
            manager: self,
            id: lane_id,
        };
        if lease_holders > 0 {
            return self.redraw_with_replacement(slot, now);
        }
        let Some(plan) = self.prepare_restart(slot, false, true) else {
            let inner = lock(&self.inner);
            let restarting = inner
                .lanes
                .get(slot)
                .map(
                    |lane| matches!(inner.starting.get(&lane.id), Some(g) if *g == lane.generation),
                )
                .unwrap_or(false);
            return Err(PoolError::new(
                if restarting {
                    PoolErrorKind::Busy
                } else {
                    PoolErrorKind::NotFound
                },
                if restarting {
                    "lane is already restarting"
                } else {
                    "lane disappeared before redraw"
                },
            ));
        };
        let outcome = self.apply_restart(plan);
        let inner = lock(&self.inner);
        let lane = inner.lanes.get(slot).ok_or_else(|| {
            PoolError::new(PoolErrorKind::NotFound, "lane disappeared after redraw")
        })?;
        let result = RedrawResult {
            slot: lane.slot,
            id: lane.id.clone(),
            replacement: false,
            replaced_id: String::new(),
            http_addr: lane.proxy.trim_start_matches("http://").to_string(),
            state: lane.v1_state().to_string(),
            public_ip: lane.public_ip.clone().unwrap_or_default(),
            rolled_back: outcome.rolled_back,
            error: outcome.error.clone(),
        };
        tracing::info!(
            slot = result.slot,
            state = %result.state,
            ip = %result.public_ip,
            rolled_back = result.rolled_back,
            "pool redraw one"
        );
        Ok(result)
    }

    /// Redraw a lane that still has live v2 leases. The Go recovery keeps the
    /// old lane draining on its port and starts a replacement on a new port
    /// (`ai-router transport_cli.go:3865-3965` pendingRedraw/spawnWideLane), so
    /// serving capacity never drops before the replacement is verified. This
    /// is the managed-lane equivalent: allocate a spare slot+port pair, start
    /// and verify it, and only then mark the old lane draining. A failed
    /// replacement leaves the old lane untouched.
    fn redraw_with_replacement(
        &self,
        old_slot: usize,
        now: i64,
    ) -> Result<RedrawResult, PoolError> {
        let (old_id, old_proxy, new_slot, runtime) = {
            let mut inner = lock(&self.inner);
            let old_id = inner.lanes[old_slot].id.clone();
            let old_proxy = inner.lanes[old_slot].proxy.clone();
            if inner.options.template.is_none() {
                return Err(PoolError::new(
                    PoolErrorKind::Busy,
                    format!(
                        "lane {old_id} has live leases but this pool has no port template for a replacement"
                    ),
                ));
            }
            let draining = inner
                .lanes
                .iter()
                .filter(|lane| lane.draining && !lane.retired)
                .count();
            if draining >= inner.options.replacement_slots.max(1) {
                self.emit_busy_locked(
                    &mut inner,
                    "pool.replacement_refused",
                    now,
                    json!({"reason": "replacement slots exhausted", "lane": old_id}),
                );
                return Err(PoolError::new(
                    PoolErrorKind::Busy,
                    format!(
                        "replacement slots exhausted ({draining}/{}); release a drained lane lease first",
                        inner.options.replacement_slots
                    ),
                ));
            }
            let (slot, seed) = allocate_replacement_locked(&inner, now)?;
            let mut lane = Lane::new(slot, seed);
            lane.generation = 1;
            lane.state = LaneState::Starting;
            // A replacement is not admitted until the shaped gate probe
            // answers 200; normal acquire skips gate_status == 429.
            lane.gate_status = 429;
            lane.replacement_of = Some(old_id.clone());
            let runtime = runtime_of(&lane);
            if slot < inner.lanes.len() {
                if !inner.lanes[slot].retired {
                    return Err(PoolError::new(
                        PoolErrorKind::Busy,
                        format!("replacement slot {slot} is not free"),
                    ));
                }
                inner.lanes[slot] = lane;
            } else {
                // The allocator may skip a port pair that another process
                // holds. Keep the `slot == index` invariant with retired
                // placeholders, then append the real replacement.
                while inner.lanes.len() < slot {
                    let placeholder_slot = inner.lanes.len();
                    let placeholder = template_seed_for_lane(&inner, placeholder_slot);
                    let mut tombstone = Lane::new(placeholder_slot, placeholder);
                    tombstone.state = LaneState::Dead;
                    tombstone.retired = true;
                    tombstone.last_error = Some("reserved replacement slot".to_string());
                    inner.lanes.push(tombstone);
                }
                if slot != inner.lanes.len() {
                    return Err(PoolError::new(
                        PoolErrorKind::Busy,
                        "replacement slot allocator produced a gap",
                    ));
                }
                inner.lanes.push(lane);
            }
            inner
                .starting
                .insert(runtime.id.clone(), runtime.generation);
            let epoch = inner.epoch;
            emit_locked(
                &mut inner,
                "pool.replacement_starting",
                epoch,
                now,
                Some(json!({"slot": slot, "replaces": old_id, "old_slot": old_slot})),
            );
            (old_id, old_proxy, slot, runtime)
        };
        match self.driver.start(&runtime) {
            Ok(info) => {
                self.apply_ok(&runtime, info);
                let now = now_ms();
                let mut inner = lock(&self.inner);
                let new_lane = inner.lanes.get(new_slot).ok_or_else(|| {
                    PoolError::new(PoolErrorKind::NotFound, "replacement lane vanished")
                })?;
                if new_lane.state != LaneState::Up {
                    let err = new_lane
                        .last_error
                        .clone()
                        .unwrap_or_else(|| "replacement did not become serving".to_string());
                    if let Some(candidate) = inner.lanes.get_mut(new_slot) {
                        candidate.draining = false;
                        candidate.retired = true;
                    }
                    self.emit_busy_locked(
                        &mut inner,
                        "pool.replacement_failed",
                        now,
                        json!({"old_id": old_id, "new_slot": new_slot, "error": err}),
                    );
                    return Err(PoolError::new(
                        PoolErrorKind::Busy,
                        format!(
                            "replacement did not become serving: {err}; lane {old_id} is still serving its leases"
                        ),
                    ));
                }
                let result = RedrawResult {
                    slot: new_lane.slot,
                    id: new_lane.id.clone(),
                    replacement: true,
                    replaced_id: old_id.clone(),
                    http_addr: new_lane.proxy.trim_start_matches("http://").to_string(),
                    state: new_lane.v1_state().to_string(),
                    public_ip: new_lane.public_ip.clone().unwrap_or_default(),
                    rolled_back: false,
                    error: None,
                };
                let deadline = now + (inner.options.replacement_drain_s as i64) * 1000;
                if let Some(old) = inner.lanes.get_mut(old_slot) {
                    if old.id == old_id {
                        old.draining = true;
                        old.drain_deadline_ms = Some(deadline);
                        old.last_error = Some(format!(
                            "draining for active leases; replacement {} on port {}",
                            result.id, result.http_addr
                        ));
                    }
                }
                let epoch = inner.epoch;
                emit_locked(
                    &mut inner,
                    "pool.replaced",
                    epoch,
                    now,
                    Some(json!({
                        "old_id": old_id,
                        "old_slot": old_slot,
                        "old_proxy": old_proxy,
                        "new_id": result.id,
                        "new_slot": new_slot,
                        "drain_deadline_ms": deadline,
                    })),
                );
                tracing::info!(
                    old = %old_id,
                    new = %result.id,
                    slot = result.slot,
                    "pool redraw replacement started; old lane draining"
                );
                Ok(result)
            }
            Err(err) => {
                let mut inner = lock(&self.inner);
                if matches!(inner.starting.get(&runtime.id), Some(g) if *g == runtime.generation) {
                    inner.starting.remove(&runtime.id);
                }
                if let Some(candidate) = inner.lanes.get_mut(new_slot) {
                    if candidate.id == runtime.id {
                        candidate.state = LaneState::Dead;
                        candidate.draining = false;
                        candidate.retired = true;
                        candidate.errors = candidate.errors.saturating_add(1);
                        candidate.last_error = Some(format!("replacement start failed: {err}"));
                    }
                }
                self.emit_busy_locked(
                    &mut inner,
                    "pool.replacement_failed",
                    now,
                    json!({"old_id": old_id, "new_slot": new_slot, "error": err}),
                );
                Err(PoolError::new(
                    PoolErrorKind::Busy,
                    format!(
                        "replacement start failed: {err}; lane {old_id} is still serving its leases"
                    ),
                ))
            }
        }
    }

    fn emit_busy_locked(&self, inner: &mut Inner, kind: &str, now: i64, data: Value) {
        emit_locked(inner, kind, inner.epoch, now, Some(data));
    }

    /// Re-handshake every serving managed lane on its current account and
    /// collapse duplicate /64s (two lanes in one group spend one budget).
    /// Each replacement is verified and rolled back on failure.
    pub fn retunnel(&self) -> Result<usize, PoolError> {
        let _guard = self.begin_rotate()?;
        let (targets, stagger) = {
            let mut inner = lock(&self.inner);
            if !inner.enabled {
                return Err(PoolError::disabled());
            }
            inner.epoch += 1;
            inner.last_rotate_at_ms = Some(now_ms());
            let targets: Vec<usize> = inner
                .lanes
                .iter()
                .enumerate()
                .filter(|(_, lane)| lane.managed && lane.state == LaneState::Up)
                .map(|(slot, _)| slot)
                .collect();
            inner.restarts = inner.restarts.saturating_add(targets.len() as u64);
            (targets, inner.options.rotate_stagger_ms)
        };
        let plans: Vec<RestartPlan> = targets
            .into_iter()
            .filter_map(|slot| self.prepare_restart(slot, true, true))
            .collect();
        let ok = AtomicUsize::new(0);
        for chunk in plans.chunks(8) {
            std::thread::scope(|scope| {
                for plan in chunk {
                    let ok = &ok;
                    scope.spawn(move || {
                        if self.apply_restart(plan.clone()).replaced {
                            ok.fetch_add(1, Ordering::Relaxed);
                        }
                    });
                }
            });
            if stagger > 0 {
                std::thread::sleep(Duration::from_millis(stagger));
            }
        }
        // Collapse any /64 collision the fresh draws produced. Two passes,
        // like the Go retunnel; each pass restarts at most the highest-index
        // excess lane of each group.
        for _ in 0..2 {
            self.prune_duplicate_groups();
        }
        let respawned = ok.load(Ordering::Relaxed);
        tracing::info!(lanes = respawned, "pool retunnel redrawn");
        Ok(respawned)
    }

    /// Persist the operator-visible pool settings into the shared state
    /// file. Lanes stay transient. Go writes `pool_enabled`/`pool_size` at
    /// the top level; the nested object is kept for older Rust readers, and
    /// both are updated in one atomic write.
    fn persist_pool_state(&self) {
        let Some(path) = &self.state_path else {
            return;
        };
        let (enabled, size, rotation) = {
            let inner = lock(&self.inner);
            (
                inner.enabled,
                inner.options.size,
                inner.options.rotation.clone(),
            )
        };
        let value = json!({
            "enabled": enabled,
            "size": size,
            "rotation": rotation,
        });
        if let Err(err) = update_state_file(
            path,
            &[
                ("pool_enabled", json!(enabled)),
                ("pool_size", json!(size)),
                (POOL_STATE_KEY, value),
            ],
        ) {
            tracing::warn!(state = %path.display(), error = %err, "persist pool settings");
        }
    }

    /// Run a lane batch on a detached thread so enable/disable and resize
    /// return without waiting for hundreds of handshakes (Go starts the pool
    /// asynchronously for the same reason). Falls back to inline execution
    /// when the manager was not built through an `Arc` constructor.
    fn spawn_lanes(&self, runtimes: Vec<LaneRuntime>, start: bool) {
        if runtimes.is_empty() {
            return;
        }
        let Some(this) = self.self_ref.get().and_then(|weak| weak.upgrade()) else {
            if start {
                self.start_lanes(&runtimes);
            } else {
                for runtime in &runtimes {
                    self.driver.stop(runtime);
                }
            }
            return;
        };
        std::thread::spawn(move || {
            if start {
                this.start_lanes(&runtimes);
            } else {
                for runtime in &runtimes {
                    this.driver.stop(runtime);
                }
            }
        });
    }

    /// Enable/disable the pool. Disabling stops every driver and clears the
    /// lane table (Go `Stop` clears backends); enabling rebuilds the lanes
    /// and starts them on a detached thread, so the API answers immediately
    /// while the fleet is still handshaking.
    pub fn set_enabled(&self, enabled: bool) -> Result<usize, PoolError> {
        let _guard = self.begin_rotate()?;
        if enabled {
            let runtimes = {
                let mut inner = lock(&self.inner);
                if inner.enabled {
                    // Go PoolSet: enabling an already-running pool is a
                    // conflict, not a no-op (resizing uses disable/enable).
                    return Err(PoolError::new(PoolErrorKind::Busy, "pool already enabled"));
                }
                inner.enabled = true;
                inner.started = true;
                inner.epoch += 1;
                inner.started_at_ms = Some(now_ms());
                inner.leases.clear();
                if inner.lanes.is_empty() {
                    let options = inner.options.clone();
                    inner.lanes = build_initial_lanes(&options, &mut inner.accounts, now_ms());
                }
                for lane in &mut inner.lanes {
                    lane.generation += 1;
                    lane.state = LaneState::Starting;
                    lane.fails = 0;
                    lane.consecutive_start_failures = 0;
                    lane.next_try_ms = None;
                }
                let starting: Vec<(String, u64)> = inner
                    .lanes
                    .iter()
                    .map(|lane| (lane.id.clone(), lane.generation))
                    .collect();
                for (id, generation) in starting {
                    inner.starting.insert(id, generation);
                }
                inner.lanes.iter().map(runtime_of).collect::<Vec<_>>()
            };
            self.persist_pool_state();
            self.ensure_child_started();
            let count = runtimes.len();
            self.spawn_lanes(runtimes, true);
            Ok(count)
        } else {
            let runtimes = {
                let mut inner = lock(&self.inner);
                if !inner.enabled {
                    return Ok(0);
                }
                inner.enabled = false;
                inner.started = false;
                inner.epoch += 1;
                inner.leases.clear();
                inner.starting.clear();
                let lanes = std::mem::take(&mut inner.lanes);
                lanes.iter().map(runtime_of).collect::<Vec<_>>()
            };
            self.persist_pool_state();
            self.stop_child();
            self.spawn_lanes(runtimes, false);
            Ok(0)
        }
    }

    /// Resize the active lane set. Static-only pools cannot grow past their
    /// configured entries; templated (mock/child) pools mint new slots. The
    /// requested size is capped to the identities the driver can bind, and
    /// new lanes start in the background.
    pub fn set_size(&self, size: usize) -> Result<usize, PoolError> {
        let _guard = self.begin_rotate()?;
        if size == 0 {
            return Ok(lock(&self.inner).lanes.len());
        }
        if size > 600 {
            return Err(PoolError::bad_request("size must be <= 600"));
        }
        let size = match self.driver.registered_accounts() {
            Some(total) if total > 0 => size.min(total),
            _ => size,
        };
        let mut to_start: Vec<LaneRuntime> = Vec::new();
        let mut to_stop: Vec<LaneRuntime> = Vec::new();
        let was_enabled;
        {
            let mut inner = lock(&self.inner);
            was_enabled = inner.enabled;
            if !inner.enabled {
                inner.options.size = size;
            } else {
                let managed_before = inner
                    .lanes
                    .iter()
                    .filter(|lane| lane.managed && !lane.retired && lane.replacement_of.is_none())
                    .count();
                if size < managed_before {
                    // Remove managed lanes from the tail; static fronts are not
                    // part of `size` and stay untouched.
                    let mut removed = 0usize;
                    let mut i = inner.lanes.len();
                    while i > 0 && removed < managed_before - size {
                        i -= 1;
                        if inner.lanes[i].managed
                            && !inner.lanes[i].retired
                            && inner.lanes[i].replacement_of.is_none()
                        {
                            let lane = inner.lanes.remove(i);
                            inner.starting.remove(&lane.id);
                            to_stop.push(runtime_of(&lane));
                            removed += 1;
                        }
                    }
                } else if size > managed_before {
                    if let Some(template) = inner.options.template.clone() {
                        let now = now_ms();
                        let mut next_slot = inner
                            .lanes
                            .iter()
                            .map(|lane| lane.slot)
                            .max()
                            .unwrap_or(0)
                            .saturating_add(1);
                        for managed_index in managed_before..size {
                            let mut seed = template.seed(managed_index);
                            seed.account = pick_account_locked(&mut inner.accounts, now);
                            let mut lane = Lane::new(next_slot, seed);
                            lane.generation = 1;
                            lane.state = LaneState::Starting;
                            let runtime = runtime_of(&lane);
                            inner
                                .starting
                                .insert(runtime.id.clone(), runtime.generation);
                            inner.lanes.push(lane);
                            to_start.push(runtime);
                            next_slot = next_slot.saturating_add(1);
                        }
                    } else if size > inner.lanes.len() {
                        // Static-only pools have nothing to mint past their
                        // configured fronts. A same-size resize is accepted.
                        return Err(PoolError::bad_request(
                            "size exceeds configured static lanes",
                        ));
                    }
                }
                inner.options.size = size;
            }
        }
        if !was_enabled {
            self.persist_pool_state();
            return Ok(size);
        }
        for runtime in &to_stop {
            self.driver.stop(runtime);
        }
        self.spawn_lanes(to_start, true);
        self.persist_pool_state();
        Ok(lock(&self.inner).lanes.len())
    }

    pub fn events_since(&self, since: u64) -> Vec<PoolEvent> {
        let inner = lock(&self.inner);
        inner
            .event_ring
            .iter()
            .filter(|event| event.seq > since)
            .cloned()
            .collect()
    }

    pub fn events_last_seq(&self) -> u64 {
        lock(&self.inner).event_seq
    }

    /// Edge-triggered event sampling (Go `sampleEvents`): transitions are
    /// derived from state, not instrumented into hot paths.
    pub fn sample_events(&self) {
        let now_s = now_ms() / 1000;
        let mut inner = lock(&self.inner);
        let epoch = epoch_value_locked(&inner);
        let mut changes: Vec<(String, SnapEntry, Option<SnapEntry>)> = Vec::new();
        let mut initial: Vec<(String, SnapEntry)> = Vec::new();
        for lane in &inner.lanes {
            let cur = SnapEntry {
                state: lane.state,
                generation: lane.generation,
                ip: lane.public_ip.clone().unwrap_or_default(),
            };
            let prev = inner.snap.get(&lane.id).cloned();
            let changed = match &prev {
                None => false,
                Some(prev) => prev.state != cur.state || prev.generation != cur.generation,
            };
            if changed {
                changes.push((lane.id.clone(), cur, prev));
            } else if prev.is_none() {
                initial.push((lane.id.clone(), cur));
            }
        }
        for (id, cur) in initial {
            inner.snap.insert(id, cur);
        }
        for (id, cur, prev) in changes {
            let endpoint = inner
                .lanes
                .iter()
                .find(|lane| lane.id == id)
                .and_then(|lane| lane.endpoint.clone());
            let kind = match prev.as_ref() {
                Some(prev) if prev.state == cur.state => "backend.restarted",
                _ if cur.state == LaneState::Up => "backend.up",
                _ if cur.state == LaneState::Starting => "backend.starting",
                _ => "backend.down",
            };
            let mut data = json!({
                "backend": id,
                "from": prev.as_ref().map(|p| state_name(p.state)).unwrap_or(""),
                "to": state_name(cur.state),
                "ip": cur.ip,
            });
            if let Some(endpoint) = endpoint {
                data["endpoint"] = json!(endpoint);
            }
            emit_locked(&mut inner, kind, epoch, now_s, Some(data));
            inner.snap.insert(id, cur);
        }
        // No synthetic `pool.epoch` events: the Go sampler only reports
        // backend transitions and `pool.rotated`, and an epoch frame on every
        // rotate change flooded the v2 ring.
        if inner.rotate_total != inner.last_rotate_event_total {
            inner.last_rotate_event_total = inner.rotate_total;
            let rotate_total = inner.rotate_total;
            emit_locked(
                &mut inner,
                "pool.rotated",
                epoch,
                now_s,
                Some(json!({"rotate_total": rotate_total})),
            );
        }
    }

    fn begin_rotate(&self) -> Result<RotateGuard<'_>, PoolError> {
        if self
            .rotate_busy
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(PoolError::new(
                PoolErrorKind::Busy,
                "pool busy: a rotate or redraw is already running",
            ));
        }
        if !lock(&self.inner).redrawing.is_empty() {
            self.rotate_busy.store(false, Ordering::Release);
            return Err(PoolError::new(
                PoolErrorKind::Busy,
                "pool busy: a lane redraw is already running",
            ));
        }
        Ok(RotateGuard {
            flag: &self.rotate_busy,
        })
    }

    fn apply_start(&self, runtime: &LaneRuntime, res: Result<ProbeInfo, String>) -> bool {
        match res {
            Ok(info) => {
                self.apply_ok(runtime, info);
                true
            }
            Err(err) => {
                let now = now_ms();
                let mut inner = lock(&self.inner);
                if matches!(inner.starting.get(&runtime.id), Some(g) if *g == runtime.generation) {
                    inner.starting.remove(&runtime.id);
                }
                if let Some(lane) = generation_lane_mut(&mut inner, runtime) {
                    lane.state = LaneState::Dead;
                    lane.errors = lane.errors.saturating_add(1);
                    lane.fails = lane.fails.saturating_add(1);
                    lane.consecutive_start_failures =
                        lane.consecutive_start_failures.saturating_add(1);
                    lane.score = (lane.score - 0.2).max(0.0);
                    lane.last_error = Some(format!("start: {err}"));
                    lane.next_try_ms = Some(now + 15_000);
                }
                false
            }
        }
    }

    fn apply_ok(&self, runtime: &LaneRuntime, info: ProbeInfo) {
        let now = now_ms();
        // The driver owns the identity behind the slot; publish what it
        // actually bound instead of the manager's placeholder.
        let bound = if runtime.managed {
            self.driver.bound_account(runtime.slot)
        } else {
            None
        };
        let mut inner = lock(&self.inner);
        if matches!(inner.starting.get(&runtime.id), Some(g) if *g == runtime.generation) {
            inner.starting.remove(&runtime.id);
        }
        let new_ip_key = info
            .public_ip
            .as_deref()
            .map(str::trim)
            .filter(|ip| !ip.is_empty())
            .map(str::to_string);
        // A swap to an IP that is not gate-refused clears the lane's refusal.
        let clear_gate = new_ip_key
            .as_deref()
            .is_some_and(|key| !inner.gate_refused_ips.contains_key(key));
        let Some(lane) = generation_lane_mut(&mut inner, runtime) else {
            return;
        };
        let has_ip = info
            .public_ip
            .as_deref()
            .map(|ip| !ip.is_empty())
            .unwrap_or(false)
            || lane
                .public_ip
                .as_deref()
                .map(|ip| !ip.is_empty())
                .unwrap_or(false);
        if !has_ip {
            lane.fails = lane.fails.saturating_add(1);
            lane.errors = lane.errors.saturating_add(1);
            lane.score = (lane.score - 0.2).max(0.0);
            lane.last_error = Some("probe returned no public_ip".to_string());
            lane.state = LaneState::Dead;
            lane.next_try_ms = Some(now + 15_000);
            return;
        }
        lane.set_ok(info.public_ip, info.colo, info.country, now);
        if clear_gate && lane.gate_status == 429 {
            lane.gate_status = 0;
        }
        lane.last_probe_ms = Some(now);
        lane.consecutive_start_failures = 0;
        if info.endpoint.is_some() {
            lane.endpoint = info.endpoint;
        }
        if let Some(account) = bound {
            lane.account = Some(account);
        }
    }

    fn apply_probe_failure(&self, runtime: &LaneRuntime, err: String) {
        let now = now_ms();
        let mut inner = lock(&self.inner);
        let Some(lane) = generation_lane_mut(&mut inner, runtime) else {
            return;
        };
        lane.fails = lane.fails.saturating_add(1);
        lane.last_probe_ms = Some(now);
        lane.score = (lane.score - 0.2).max(0.0);
        lane.last_error = Some(err);
        // Two consecutive failed egress probes take the lane out, matching
        // the Go stand's ~3 min window at the 90 s probe cadence.
        if lane.fails >= 2 {
            lane.state = LaneState::Dead;
            lane.next_try_ms = Some(now + 15_000);
        }
    }
}

fn build_accounts(options: &PoolOptions) -> Vec<AccountSlot> {
    if !options.accounts.is_empty() {
        return options
            .accounts
            .iter()
            .enumerate()
            .map(|(i, id)| AccountSlot {
                id: id.clone(),
                last_spawn_ms: None,
                created_seq: i as u64,
            })
            .collect();
    }
    // The WARP driver picks real directories from disk; fabricating
    // `acct-NN` here made `/stats` and the lane account field lie.
    if options.accounts_managed_by_driver {
        return Vec::new();
    }
    let count = options.size.clamp(4, 256);
    (0..count)
        .map(|i| AccountSlot {
            id: format!("acct-{:02}", i + 1),
            last_spawn_ms: None,
            created_seq: i as u64,
        })
        .collect()
}

fn build_initial_lanes(options: &PoolOptions, accounts: &mut [AccountSlot], now: i64) -> Vec<Lane> {
    // Static fronts (mihomo listeners, external tunnels) are NOT managed
    // lanes: the pool cannot handshake or redraw them, and they must never
    // consume `pool.size` slots. The Go daemon runs `size` managed WARP lanes
    // PLUS every `pool.static` entry; the live config has 20 + 210. Seeding
    // both from the same vector and truncating to `size` silently dropped the
    // entire static supply (measured 2026-12-11: 2 static + size 1 produced a
    // one-lane pool with no WARP lane).
    let mut managed: Vec<LaneSeed> = options
        .seeds
        .iter()
        .filter(|seed| seed.managed)
        .cloned()
        .collect();
    let mut statics: Vec<LaneSeed> = options
        .seeds
        .iter()
        .filter(|seed| !seed.managed)
        .cloned()
        .collect();
    let seeds = if let Some(template) = &options.template {
        let target = options.size.max(1);
        while managed.len() < target {
            managed.push(template.seed(managed.len()));
        }
        managed.truncate(target);
        managed.append(&mut statics);
        managed
    } else {
        let mut all = managed;
        all.append(&mut statics);
        all
    };
    let mut lanes: Vec<Lane> = seeds
        .into_iter()
        .enumerate()
        .map(|(slot, seed)| Lane::new(slot, seed))
        .collect();
    for lane in &mut lanes {
        match lane.account.clone() {
            Some(account) => {
                if let Some(slot) = accounts.iter().position(|a| a.id == account) {
                    accounts[slot].last_spawn_ms = Some(now);
                }
            }
            None => lane.account = pick_account_locked(accounts, now),
        }
    }
    lanes
}

/// Go `freshestAccountLocked`: never-spawned accounts first (newest
/// registration wins), then the least-recently-spawned one. The pick is
/// stamped so a rotation walks the whole reserve before reusing an identity.
fn pick_account_locked(accounts: &mut [AccountSlot], now: i64) -> Option<String> {
    let mut fresh: Option<usize> = None;
    let mut used: Option<usize> = None;
    for (i, account) in accounts.iter().enumerate() {
        match account.last_spawn_ms {
            None => {
                if fresh
                    .map(|j| account.created_seq >= accounts[j].created_seq)
                    .unwrap_or(true)
                {
                    fresh = Some(i);
                }
            }
            Some(at) => {
                if used
                    .map(|j| at < accounts[j].last_spawn_ms.unwrap_or(i64::MAX))
                    .unwrap_or(true)
                {
                    used = Some(i);
                }
            }
        }
    }
    let idx = fresh.or(used)?;
    accounts[idx].last_spawn_ms = Some(now);
    Some(accounts[idx].id.clone())
}

fn epoch_value_locked(inner: &Inner) -> u64 {
    if inner.epoch == 0 {
        1
    } else {
        inner.epoch
    }
}

fn state_name(state: LaneState) -> &'static str {
    match state {
        LaneState::Starting => "starting",
        LaneState::Up => "up",
        LaneState::Cooldown => "cooldown",
        LaneState::Dead => "down",
    }
}

fn state_locked(inner: &Inner) -> String {
    if !inner.enabled {
        return if inner.started_at_ms.is_none() {
            "off".to_string()
        } else {
            "stopping".to_string()
        };
    }
    let n = inner.lanes.len();
    let up = inner
        .lanes
        .iter()
        .filter(|l| l.state == LaneState::Up)
        .count();
    if n == 0 {
        "starting".to_string()
    } else if up == 0 {
        "degraded".to_string()
    } else if up < n {
        "starting".to_string()
    } else {
        "ready".to_string()
    }
}

/// Go stand startup gate: dial every external front once with a 600 ms
/// budget, 64 wide. Dead listeners are marked down without each paying a
/// full driver probe, and reachable fronts then start in parallel.
fn prefilter_fronts(lanes: &[LaneRuntime]) -> (Vec<LaneRuntime>, Vec<LaneRuntime>) {
    use std::net::ToSocketAddrs;
    let live = Vec::with_capacity(lanes.len());
    let dead = Vec::new();
    if lanes.is_empty() {
        return (live, dead);
    }
    let next = AtomicUsize::new(0);
    let live = Mutex::new(live);
    let dead = Mutex::new(dead);
    let workers = lanes.len().min(64);
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| loop {
                let idx = next.fetch_add(1, Ordering::Relaxed);
                let Some(lane) = lanes.get(idx) else { break };
                let front = strip_front_scheme(if lane.socks.is_empty() {
                    &lane.proxy
                } else {
                    &lane.socks
                });
                let reachable = front
                    .to_socket_addrs()
                    .map(|addrs| {
                        addrs.into_iter().any(|addr| {
                            TcpStream::connect_timeout(&addr, Duration::from_millis(600)).is_ok()
                        })
                    })
                    .unwrap_or(false);
                if reachable {
                    live.lock().unwrap().push(lane.clone());
                } else {
                    dead.lock().unwrap().push(lane.clone());
                }
            });
        }
    });
    let live = live.into_inner().unwrap_or_default();
    let dead = dead.into_inner().unwrap_or_default();
    (live, dead)
}

fn strip_front_scheme(addr: &str) -> &str {
    addr.trim()
        .trim_start_matches("http://")
        .trim_start_matches("https://")
        .trim_start_matches("socks5://")
        .trim_start_matches("socks://")
}

fn status_size_locked(inner: &Inner) -> usize {
    let active = inner.lanes.iter().filter(|lane| !lane.retired).count();
    if active > 0 {
        active
    } else if inner.options.size > 0 {
        inner.options.size
    } else {
        5
    }
}

fn runtime_of(lane: &Lane) -> LaneRuntime {
    LaneRuntime {
        slot: lane.slot,
        id: lane.id.clone(),
        socks: lane.socks.clone(),
        proxy: lane.proxy.clone(),
        account: lane.account.clone(),
        country: lane.country.clone(),
        public_ip: lane.public_ip.clone(),
        colo: lane.colo.clone(),
        endpoint: lane.endpoint.clone(),
        generation: lane.generation,
        managed: lane.managed,
        avoid_account: false,
    }
}

/// Find the lane a stale probe belongs to; a generation mismatch means the
/// slot already respawned and the verdict must be dropped.
fn generation_lane_mut<'a>(inner: &'a mut Inner, runtime: &LaneRuntime) -> Option<&'a mut Lane> {
    let lane = inner.lanes.get_mut(runtime.slot)?;
    if lane.id != runtime.id || lane.generation != runtime.generation {
        return None;
    }
    Some(lane)
}

fn lane_group_key(lane: &Lane) -> String {
    lane_group_ref(lane).to_string()
}

fn lane_group_ref(lane: &Lane) -> &str {
    lane.group64.as_deref().unwrap_or(&lane.id)
}

/// Rank one lane against another: score first, then freshness, then least
/// recently leased, then circular distance from the RR cursor. Returns
/// `Ordering::Less` when `a` should be preferred. Allocation-free: callers
/// scan the lane slice, which keeps acquire O(n) without a sort buffer.
fn lane_rank_cmp(
    ia: usize,
    a: &Lane,
    ib: usize,
    b: &Lane,
    n: usize,
    rr: usize,
) -> std::cmp::Ordering {
    b.score
        .total_cmp(&a.score)
        .then_with(|| {
            b.last_ok_ms
                .unwrap_or(i64::MIN)
                .cmp(&a.last_ok_ms.unwrap_or(i64::MIN))
        })
        .then_with(|| {
            a.last_lease_ms
                .unwrap_or(i64::MIN)
                .cmp(&b.last_lease_ms.unwrap_or(i64::MIN))
        })
        .then_with(|| ((ia + n - rr) % n).cmp(&((ib + n - rr) % n)))
}

/// The best available lane, preferring one whose /64 was not handed out in
/// this cycle. Returns `(index, unique_group)`.
fn best_candidate(
    lanes: &[Lane],
    rr: usize,
    seen: &HashSet<String>,
    allow_gate_refused: bool,
    exclude: &HashSet<usize>,
) -> Option<(usize, bool)> {
    let n = lanes.len();
    if n == 0 {
        return None;
    }
    let rr = rr % n;
    let mut best_unique: Option<usize> = None;
    let mut best_any: Option<usize> = None;
    for offset in 0..n {
        let idx = (rr + offset) % n;
        if exclude.contains(&idx) {
            continue;
        }
        let lane = &lanes[idx];
        if !lane.is_available() || lane.draining || lane.retired {
            continue;
        }
        if !allow_gate_refused && lane.gate_refused() {
            continue;
        }
        if best_any
            .map(|best| {
                lane_rank_cmp(idx, lane, best, &lanes[best], n, rr) == std::cmp::Ordering::Less
            })
            .unwrap_or(true)
        {
            best_any = Some(idx);
        }
        if !seen.contains(lane_group_ref(lane))
            && best_unique
                .map(|best| {
                    lane_rank_cmp(idx, lane, best, &lanes[best], n, rr) == std::cmp::Ordering::Less
                })
                .unwrap_or(true)
        {
            best_unique = Some(idx);
        }
    }
    best_unique
        .map(|idx| (idx, true))
        .or_else(|| best_any.map(|idx| (idx, false)))
}

fn remember_recent_locked(inner: &mut Inner, key: String) {
    inner.recent.push_back(key);
    let cap = inner.lanes.len().max(20);
    while inner.recent.len() > cap {
        inner.recent.pop_front();
    }
}

fn anycast_set_locked(inner: &Inner) -> HashSet<String> {
    let mut counts: HashMap<String, usize> = HashMap::new();
    for lane in &inner.lanes {
        if lane.state == LaneState::Up {
            if let Some(ip) = lane.public_ip.as_deref().filter(|ip| !ip.is_empty()) {
                *counts.entry(ip.to_string()).or_default() += 1;
            }
        }
    }
    counts
        .into_iter()
        .filter(|(_, count)| *count > 1)
        .map(|(ip, _)| ip)
        .collect()
}

fn is_anycast_locked(inner: &Inner, ip: Option<&str>) -> bool {
    let Some(ip) = ip.filter(|ip| !ip.is_empty()) else {
        return false;
    };
    let mut seen = 0usize;
    for lane in &inner.lanes {
        if lane.state == LaneState::Up && lane.public_ip.as_deref() == Some(ip) {
            seen += 1;
            if seen > 1 {
                return true;
            }
        }
    }
    false
}

fn unique_groups_locked(inner: &Inner) -> usize {
    let mut groups = BTreeSet::new();
    for lane in &inner.lanes {
        if lane.state == LaneState::Up && !lane.draining && !lane.retired {
            if let Some(group) = &lane.group64 {
                groups.insert(group.clone());
            }
        }
    }
    groups.len()
}

/// Choose a spare slot for a replacement lane. Retired tombstones are reused
/// first; otherwise a new slot is appended. The candidate's two listener
/// ports must be free. The pool may transiently exceed the configured size by
/// `replacement_slots`, never more.
fn template_seed_for_lane(inner: &Inner, slot: usize) -> LaneSeed {
    inner
        .options
        .template
        .as_ref()
        .map(|template| template.seed(slot))
        .unwrap_or_else(|| LaneSeed::managed(format!("reserved-{slot}"), "", ""))
}

fn allocate_replacement_locked(inner: &Inner, _now: i64) -> Result<(usize, LaneSeed), PoolError> {
    let template = inner.options.template.as_ref().ok_or_else(|| {
        PoolError::new(
            PoolErrorKind::Busy,
            "no lane template: cannot allocate a replacement port pair",
        )
    })?;
    let limit = inner
        .lanes
        .len()
        .saturating_add(inner.options.replacement_slots.max(1).saturating_sub(1));
    let mut candidates: Vec<usize> = inner
        .lanes
        .iter()
        .filter(|lane| lane.retired)
        .map(|lane| lane.slot)
        .collect();
    candidates.extend(inner.lanes.len()..=limit.min(599));
    for slot in candidates {
        if slot >= 600 {
            break;
        }
        let seed = template.seed(slot);
        if listener_pair_free(&seed.socks, &seed.http) {
            return Ok((slot, seed));
        }
    }
    Err(PoolError::new(
        PoolErrorKind::Busy,
        "no free port pair for a replacement lane (replacement_slots bound reached)",
    ))
}

fn listener_pair_free(socks: &str, http: &str) -> bool {
    fn free(addr: &str) -> bool {
        let addr = addr
            .trim()
            .trim_start_matches("http://")
            .trim_start_matches("https://")
            .trim_start_matches("socks5://")
            .trim_start_matches("socks://");
        match addr.parse::<std::net::SocketAddr>() {
            Ok(addr) => std::net::TcpListener::bind(addr).is_ok(),
            Err(_) => false,
        }
    }
    let socks_free = free(socks);
    if !socks_free {
        return false;
    }
    if socks == http {
        return true;
    }
    free(http)
}

fn live_lease_count_locked(inner: &Inner, backend_id: &str, now: i64) -> usize {
    inner
        .leases
        .values()
        .filter(|lease| lease.backend_id == backend_id && now / 1000 < lease.expires_at)
        .count()
}

fn sweep_expired_locked(inner: &mut Inner, now: i64) {
    let dead: Vec<String> = inner
        .leases
        .iter()
        .filter(|(_, lease)| now / 1000 >= lease.expires_at)
        .map(|(id, _)| id.clone())
        .collect();
    for id in dead {
        inner.leases.remove(&id);
    }
}

fn find_slot_locked(lanes: &[Lane], port: Option<u16>, id: Option<&str>) -> Option<usize> {
    for (idx, lane) in lanes.iter().enumerate() {
        if let Some(id) = id {
            if lane.id == id {
                return Some(idx);
            }
        }
        if let Some(port) = port {
            let matches = |addr: &str| {
                addr.rsplit(':').next().and_then(|p| p.parse::<u16>().ok()) == Some(port)
            };
            if matches(&lane.proxy) || matches(&lane.socks) {
                return Some(idx);
            }
        }
    }
    None
}

fn emit_locked(inner: &mut Inner, kind: &str, epoch: u64, at: i64, data: Option<Value>) {
    inner.event_seq += 1;
    let event = PoolEvent {
        seq: inner.event_seq,
        kind: kind.to_string(),
        at,
        epoch,
        data,
    };
    if inner.event_ring.len() >= EVENT_RING_CAP {
        inner.event_ring.pop_front();
    }
    inner.event_ring.push_back(event);
}

/// Build a proxy runtime for a seed without a manager (driver tests/helpers).
pub fn runtime_from_seed(seed: &LaneSeed, slot: usize, generation: u64) -> LaneRuntime {
    LaneRuntime {
        slot,
        id: seed.id.clone(),
        socks: seed.socks.clone(),
        proxy: http_url(&seed.http),
        account: seed.account.clone(),
        country: seed.country.clone(),
        public_ip: seed.public_ip.clone(),
        colo: None,
        endpoint: None,
        generation,
        managed: seed.managed,
        avoid_account: false,
    }
}

/// Helper used by tests and the binary: parse `127.0.0.1:port` back to a port.
pub fn port_of(addr: &str) -> Option<u16> {
    addr.rsplit(':').next().and_then(|p| p.parse().ok())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::driver::{LaneDriver, MockDriver, ProbeInfo};
    use crate::lane::group64;
    use std::time::Instant;

    fn mock_manager(size: usize) -> Arc<PoolManager> {
        let options = PoolOptions {
            enabled: true,
            size,
            rotate_stagger_ms: 0,
            template: Some(LaneTemplate {
                id_prefix: "lane-".into(),
                base_socks: 28000,
                base_http: 28050,
            }),
            ..PoolOptions::default()
        };
        let manager = PoolManager::new(options, Arc::new(MockDriver::new()));
        manager.start();
        manager
    }

    fn pool_options(size: usize) -> PoolOptions {
        PoolOptions {
            enabled: true,
            size,
            rotate_stagger_ms: 0,
            template: Some(LaneTemplate {
                id_prefix: "lane-".into(),
                base_socks: 28000,
                base_http: 28050,
            }),
            ..PoolOptions::default()
        }
    }

    fn test_scratch(label: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = PathBuf::from("D:/OMP_TMP")
            .join(format!("rr-pool-{label}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Network-free driver with a controllable per-lane delay, used to prove
    /// start/health parallelism without touching a real WARP tunnel.
    struct SlowDriver {
        delay: Duration,
        starts: AtomicUsize,
        probes: AtomicUsize,
        running: Mutex<HashSet<usize>>,
    }

    impl SlowDriver {
        fn new(delay: Duration) -> Self {
            Self {
                delay,
                starts: AtomicUsize::new(0),
                probes: AtomicUsize::new(0),
                running: Mutex::new(HashSet::new()),
            }
        }

        fn info(&self, lane: &LaneRuntime) -> ProbeInfo {
            ProbeInfo {
                public_ip: Some(format!("2a09:bac:0:0::{:x}", lane.slot + 1)),
                colo: Some("MOCK".into()),
                country: Some("MD".into()),
                endpoint: Some(format!("slow:{}", lane.slot)),
            }
        }
    }

    impl LaneDriver for SlowDriver {
        fn name(&self) -> &'static str {
            "slow"
        }

        fn start(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
            self.running
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .remove(&lane.slot);
            self.starts.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(self.delay);
            self.running
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .insert(lane.slot);
            Ok(self.info(lane))
        }

        fn probe(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
            self.probes.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(self.delay);
            Ok(self.info(lane))
        }

        fn stop(&self, lane: &LaneRuntime) {
            self.running
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .remove(&lane.slot);
        }

        fn lane_running(&self, slot: usize) -> bool {
            self.running
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .contains(&slot)
        }
    }

    #[test]
    fn start_persists_the_effective_config_defaults() {
        let dir = test_scratch("start-state");
        let path = dir.join("state.json");
        assert!(!path.exists());
        let manager = PoolManager::with_state_path(
            pool_options(2),
            Arc::new(MockDriver::new()),
            Some(path.clone()),
        );
        assert!(manager.enabled());
        manager.start();
        let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved["pool_enabled"], true);
        assert_eq!(saved["pool_size"], 2);
        assert_eq!(saved["pool"]["enabled"], true);
        assert_eq!(saved["pool"]["size"], 2);
        drop(manager);
        let reloaded = PoolManager::with_state_path(
            pool_options(2),
            Arc::new(MockDriver::new()),
            Some(path),
        );
        assert!(reloaded.enabled());
        assert_eq!(reloaded.lane_count(), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn pool_settings_survive_a_restart_equivalent_reload() {
        let dir = test_scratch("state");
        let path = dir.join("state.json");
        // The account registry shares this file; its keys must survive.
        std::fs::write(
            &path,
            r#"{"active_account_id":"acct-9","rotate_mode":"interval","rotate_interval_s":120}"#,
        )
        .unwrap();

        let options = PoolOptions {
            rotation: "sticky_slot".into(),
            ..pool_options(2)
        };
        let manager = PoolManager::with_state_path(
            options.clone(),
            Arc::new(MockDriver::new()),
            Some(path.clone()),
        );
        assert!(manager.enabled());
        assert_eq!(manager.lane_count(), 2);
        manager.set_size(3).unwrap();
        manager.set_enabled(false).unwrap();

        let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved["pool"]["enabled"], false);
        assert_eq!(saved["pool"]["size"], 3);
        assert_eq!(saved["pool"]["rotation"], "sticky_slot");
        // Go reads the top-level keys: both must be written too.
        assert_eq!(saved["pool_enabled"], false);
        assert_eq!(saved["pool_size"], 3);
        assert_eq!(saved["active_account_id"], "acct-9");
        assert_eq!(saved["rotate_mode"], "interval");
        assert_eq!(saved["rotate_interval_s"], 120);
        assert!(
            saved["pool"].get("lanes").is_none(),
            "transient lanes must not be persisted"
        );

        let reloaded = PoolManager::with_state_path(
            PoolOptions {
                rotation: DEFAULT_ROTATION.to_string(),
                ..pool_options(2)
            },
            Arc::new(MockDriver::new()),
            Some(path),
        );
        assert!(!reloaded.enabled(), "disabled pool must stay disabled");
        assert_eq!(reloaded.lane_count(), 0);
        assert_eq!(reloaded.status().size, 3);
        assert_eq!(reloaded.rotation(), "sticky_slot");
        // Enabling rebuilds at the persisted size, not the stale config size.
        reloaded.set_enabled(true).unwrap();
        assert_eq!(reloaded.lane_count(), 3);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn slow_lanes_start_and_probe_in_parallel() {
        let driver = Arc::new(SlowDriver::new(Duration::from_millis(250)));
        let manager = PoolManager::new(pool_options(8), driver.clone());
        let started = Instant::now();
        manager.start();
        let start_elapsed = started.elapsed();
        assert_eq!(manager.health().up, 8);
        assert_eq!(driver.starts.load(Ordering::SeqCst), 8);

        let probed = Instant::now();
        // The Go cadence: a fresh start is a recent verdict, so the first
        // tick must not probe healthy lanes. Age the cached verdict and the
        // same tick probes all of them in parallel.
        manager.health_tick();
        assert_eq!(driver.probes.load(Ordering::SeqCst), 0);
        {
            let mut inner = lock(&manager.inner);
            for lane in &mut inner.lanes {
                lane.last_probe_ms = Some(now_ms() - 91_000);
            }
        }
        manager.health_tick();
        let health_elapsed = probed.elapsed();
        assert_eq!(driver.probes.load(Ordering::SeqCst), 8);

        // Eight lanes x 250 ms serial is 2 s; the bounded parallel waves must
        // stay well below that even on a loaded machine.
        assert!(
            start_elapsed < Duration::from_millis(1400),
            "slow lane serialized pool start: {start_elapsed:?}"
        );
        assert!(
            health_elapsed < Duration::from_millis(1400),
            "slow lane serialized health tick: {health_elapsed:?}"
        );
    }

    #[test]
    fn acquire_returns_distinct_groups() {
        let manager = mock_manager(4);
        let mut groups = HashSet::new();
        for _ in 0..4 {
            let lease = manager.acquire().unwrap();
            assert!(!lease.public_ip.is_empty());
            let group = group64(&lease.public_ip).unwrap();
            groups.insert(group);
        }
        assert_eq!(groups.len(), 4);
        assert_eq!(manager.stats().acquire_ok, 4);
    }

    #[test]
    fn release_unknown_is_an_error() {
        let manager = mock_manager(2);
        assert!(manager.release("lane-0").is_ok());
        let err = manager.release("nope").unwrap_err();
        assert_eq!(err.kind, PoolErrorKind::UnknownLease);
    }

    #[test]
    fn mark_429_cools_down_and_health_brings_back() {
        let manager = mock_manager(3);
        let before = manager.lane("lane-1").unwrap();
        assert_eq!(before.state, LaneState::Up);
        let old_ip = before.public_ip.clone();
        manager.mark_429("lane-1", 0).unwrap();
        let cooled = manager.lane("lane-1").unwrap();
        assert_eq!(cooled.state, LaneState::Cooldown);
        assert!(cooled.score < before.score);
        // No pick may land on the cooled lane while fresh ones exist.
        for _ in 0..6 {
            assert_ne!(manager.acquire().unwrap().id, "lane-1");
        }
        // Force cooldown expiry and let the health pass redraw it.
        {
            let mut inner = lock(&manager.inner);
            inner.lanes[1].cooldown_until_ms = Some(now_ms() - 1);
        }
        manager.health_tick();
        let recovered = manager.lane("lane-1").unwrap();
        assert_eq!(recovered.state, LaneState::Up);
        assert_ne!(recovered.public_ip, old_ip);
    }

    #[test]
    fn gate_refusal_removes_lane_until_a_probe_admits_it() {
        let manager = mock_manager(2);
        manager.mark_gate_refused("lane-0").unwrap();
        let refused = {
            let inner = lock(&manager.inner);
            inner
                .lanes
                .iter()
                .find(|lane| lane.id == "lane-0")
                .cloned()
                .unwrap()
        };
        assert!(refused.gate_refused());
        for _ in 0..6 {
            assert_ne!(
                manager.acquire().unwrap().id,
                "lane-0",
                "a gate-refused lane must never be leased to a user turn"
            );
        }
        manager.mark_gate_ok("lane-0", "").unwrap();
        let admitted = {
            let inner = lock(&manager.inner);
            inner
                .lanes
                .iter()
                .find(|lane| lane.id == "lane-0")
                .cloned()
                .unwrap()
        };
        assert!(!admitted.gate_refused());
        let mut seen = false;
        for _ in 0..6 {
            if manager.acquire().unwrap().id == "lane-0" {
                seen = true;
            }
        }
        assert!(seen, "probe 200 must return the lane to the pick set");
    }

    #[test]
    fn v2_leases_heartbeat_and_release() {
        let manager = mock_manager(4);
        let leases = manager
            .acquire_leases(2, 30, Some("model-x".into()), Some("test".into()))
            .unwrap();
        assert_eq!(leases.len(), 2);
        assert_ne!(leases[0].public_ip, leases[1].public_ip);
        let ids: Vec<String> = leases.iter().map(|l| l.lease_id.clone()).collect();
        let (live, epoch) = manager.live_leases().unwrap();
        assert_eq!(live.len(), 2);
        assert_eq!(epoch, leases[0].epoch);
        let (extended, unknown, _) = manager.heartbeat(&ids, 60).unwrap();
        assert_eq!(extended.len(), 2);
        assert!(unknown.is_empty());
        let (released, unknown) = manager.release_leases(&ids).unwrap();
        assert_eq!(released.len(), 2);
        assert!(unknown.is_empty());
        let (live, _) = manager.live_leases().unwrap();
        assert!(live.is_empty());
        let (_, unknown, _) = manager.heartbeat(&ids, 60).unwrap();
        assert_eq!(unknown.len(), 2);
    }

    #[test]
    fn v2_acquire_never_returns_the_same_lane_twice() {
        // After one full cycle every group is in `recent`, so the fallback
        // branch of best_candidate runs. It must still hand out distinct
        // lanes: the same proxy leased N times overloads one egress and
        // under-reports the pool's capacity (measured live 2026-12-16:
        // acquire(5) after gate_ok returned lane-18 five times).
        let manager = mock_manager(3);
        let first = manager.acquire_leases(3, 60, None, None).unwrap();
        let ids: Vec<String> = first.iter().map(|l| l.lease_id.clone()).collect();
        manager.release_leases(&ids).unwrap();
        let again = manager.acquire_leases(3, 60, None, None).unwrap();
        assert_eq!(again.len(), 3);
        let unique: HashSet<String> = again.iter().map(|l| l.backend_id.clone()).collect();
        assert_eq!(
            unique.len(),
            3,
            "same lane leased twice: {:?}",
            again.iter().map(|l| l.backend_id.clone()).collect::<Vec<_>>()
        );
    }

    #[test]
    fn rotate_epoch_and_fresh_egress() {
        let manager = mock_manager(3);
        let before: HashSet<String> = manager
            .snapshot()
            .lanes
            .iter()
            .filter_map(|l| l.public_ip.clone())
            .collect();
        let epoch_before = manager.epoch();
        let accounts_before: Vec<String> = manager
            .snapshot()
            .lanes
            .iter()
            .map(|l| l.public_ip.clone().unwrap())
            .collect();
        assert_eq!(manager.rotate(3).unwrap(), 3);
        assert!(manager.epoch() > epoch_before);
        let snap = manager.snapshot();
        assert!(snap.lanes.iter().all(|l| l.state == LaneState::Up));
        let after: HashSet<String> = snap
            .lanes
            .iter()
            .filter_map(|l| l.public_ip.clone())
            .collect();
        assert!(after.is_disjoint(&before));
        assert_eq!(accounts_before.len(), snap.lanes.len());
        let groups: HashSet<String> = snap
            .lanes
            .iter()
            .filter_map(|l| l.group64.clone())
            .collect();
        assert_eq!(groups.len(), 3);
    }

    #[test]
    fn redraw_one_only_touches_that_lane() {
        let manager = mock_manager(3);
        let before = manager.snapshot();
        let res = manager
            .redraw(RedrawSelector {
                id: Some("lane-1".into()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(res.slot, 1);
        assert_eq!(res.state, "up");
        let after = manager.snapshot();
        assert_eq!(after.lanes[0].public_ip, before.lanes[0].public_ip);
        assert_eq!(after.lanes[2].public_ip, before.lanes[2].public_ip);
        assert_ne!(after.lanes[1].public_ip, before.lanes[1].public_ip);
        assert!(manager.epoch() > after.epoch - 1);
    }

    #[test]
    fn redraw_of_two_lanes_runs_concurrently() {
        let driver = Arc::new(SlowDriver::new(Duration::from_millis(250)));
        let manager = PoolManager::new(pool_options(2), driver);
        manager.start();
        let a = Arc::clone(&manager);
        let b = Arc::clone(&manager);
        let ta = std::thread::spawn(move || {
            a.redraw(RedrawSelector {
                slot: Some(0),
                ..Default::default()
            })
        });
        let tb = std::thread::spawn(move || {
            b.redraw(RedrawSelector {
                slot: Some(1),
                ..Default::default()
            })
        });
        let ra = ta.join().unwrap();
        let rb = tb.join().unwrap();
        assert!(ra.is_ok(), "lane 0 redraw failed: {ra:?}");
        assert!(rb.is_ok(), "lane 1 redraw failed: {rb:?}");
    }

    #[test]
    fn health_tick_does_not_restart_a_lane_with_a_start_in_flight() {
        let driver = Arc::new(SlowDriver::new(Duration::from_millis(300)));
        let manager = PoolManager::new(pool_options(2), driver.clone());
        manager.start();
        driver.starts.store(0, Ordering::SeqCst);
        let a = Arc::clone(&manager);
        let redraw = std::thread::spawn(move || {
            a.redraw(RedrawSelector {
                slot: Some(0),
                ..Default::default()
            })
        });
        std::thread::sleep(Duration::from_millis(80));
        manager.health_tick();
        let result = redraw.join().unwrap().unwrap();
        assert_eq!(result.state, "up", "{result:?}");
        assert_eq!(
            driver.starts.load(Ordering::SeqCst),
            1,
            "health_tick restarted a lane whose redraw was still handshaking"
        );
        assert!(lock(&manager.inner).starting.is_empty());
        assert_eq!(manager.health().up, 2);
    }

    #[test]
    fn health_tick_does_not_restart_lanes_during_initial_start() {
        let driver = Arc::new(SlowDriver::new(Duration::from_millis(300)));
        let manager = PoolManager::new(pool_options(2), driver.clone());
        let m = Arc::clone(&manager);
        let start = std::thread::spawn(move || m.start());
        std::thread::sleep(Duration::from_millis(80));
        manager.health_tick();
        start.join().unwrap();
        assert_eq!(
            driver.starts.load(Ordering::SeqCst),
            2,
            "health_tick launched extra starts while the pool was starting"
        );
        assert!(lock(&manager.inner).starting.is_empty());
        assert_eq!(manager.health().up, 2);
    }

    #[test]
    fn rotate_swaps_accounts_and_redraw_keeps_account() {
        let manager = mock_manager(3);
        let accounts_before: Vec<Option<String>> = {
            let inner = lock(&manager.inner);
            inner
                .lanes
                .iter()
                .map(|lane| lane.account.clone())
                .collect()
        };
        manager.rotate(5).unwrap();
        let accounts_after: Vec<Option<String>> = {
            let inner = lock(&manager.inner);
            inner
                .lanes
                .iter()
                .map(|lane| lane.account.clone())
                .collect()
        };
        assert_ne!(accounts_before, accounts_after);
        assert!(accounts_after.iter().all(|account| account.is_some()));
        let lane_id = manager.snapshot().lanes[1].id.clone();
        let kept = accounts_after[1].clone();
        manager
            .redraw(RedrawSelector {
                id: Some(lane_id),
                ..Default::default()
            })
            .unwrap();
        let after_redraw = {
            let inner = lock(&manager.inner);
            inner.lanes[1].account.clone()
        };
        assert_eq!(after_redraw, kept);
    }

    #[test]
    fn mixed_pool_keeps_static_fronts_outside_size() {
        let options = PoolOptions {
            enabled: true,
            size: 1,
            seeds: vec![
                LaneSeed::static_lane("m-a", "127.0.0.1:28000", "127.0.0.1:28050", None, None),
                LaneSeed::static_lane("m-b", "127.0.0.1:28001", "127.0.0.1:28051", None, None),
            ],
            template: Some(LaneTemplate {
                id_prefix: "lane-".into(),
                base_socks: 28010,
                base_http: 28060,
            }),
            ..Default::default()
        };
        let mut accounts: Vec<AccountSlot> = Vec::new();
        let lanes = build_initial_lanes(&options, &mut accounts, 0);
        assert_eq!(lanes.len(), 3);
        assert_eq!(lanes.iter().filter(|lane| lane.managed).count(), 1);
        assert_eq!(lanes.iter().filter(|lane| !lane.managed).count(), 2);
        assert_eq!(lanes.iter().find(|lane| lane.managed).unwrap().id, "lane-0");
    }

    #[test]
    fn set_size_grows_and_shrinks_mock_pool() {
        let manager = mock_manager(3);
        assert_eq!(manager.set_size(6).unwrap(), 6);
        // Resize starts new lanes on a detached thread, so the control API
        // answers before the handshakes complete.
        let deadline = Instant::now() + Duration::from_secs(5);
        while manager.health().up < 6 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        let snap = manager.snapshot();
        assert_eq!(snap.lanes.len(), 6);
        assert_eq!(snap.up, 6);
        assert_eq!(manager.set_size(2).unwrap(), 2);
        let snap = manager.snapshot();
        assert_eq!(snap.lanes.len(), 2);
        assert_eq!(snap.up, 2);
    }

    #[test]
    fn events_expose_transitions() {
        let manager = mock_manager(2);
        manager.sample_events();
        let first = manager.events_last_seq();
        manager.mark_429("lane-0", 5).unwrap();
        manager.sample_events();
        let events = manager.events_since(first);
        assert!(events.iter().any(|e| e.kind == "backend.down"));
        let before_rotate = manager.events_last_seq();
        manager.rotate(2).unwrap();
        manager.sample_events();
        let rotated_events = manager.events_since(before_rotate);
        assert!(
            rotated_events.iter().any(|e| e.kind == "pool.rotated"),
            "{rotated_events:?}"
        );
        assert!(
            rotated_events.iter().all(|e| e.kind != "pool.epoch"),
            "no synthetic epoch events: {rotated_events:?}"
        );
        assert!(
            rotated_events.iter().any(|e| matches!(
                e.kind.as_str(),
                "backend.up" | "backend.starting" | "backend.restarted"
            )),
            "lane transitions are reported: {rotated_events:?}"
        );
    }

    #[test]
    fn redraw_of_a_leased_lane_starts_a_replacement_before_the_old_one_drains() {
        let manager = mock_manager(2);
        let leases = manager
            .acquire_leases(1, 60, Some("gate".into()), None)
            .unwrap();
        let old_id = leases[0].backend_id.clone();
        let old_slot = leases[0].lease_id.clone();
        let result = manager
            .redraw(RedrawSelector {
                id: Some(old_id.clone()),
                ..Default::default()
            })
            .unwrap();
        assert!(result.replacement, "{result:?}");
        assert_eq!(result.replaced_id, old_id);
        assert_ne!(result.id, old_id);
        assert_eq!(result.state, "up");
        let replacement = {
            let inner = lock(&manager.inner);
            inner
                .lanes
                .iter()
                .find(|lane| lane.id == result.id)
                .cloned()
                .unwrap()
        };
        assert_eq!(
            replacement.gate_status, 429,
            "a replacement is not admitted until the gate probe says 200"
        );
        {
            let inner = lock(&manager.inner);
            let old = inner.lanes.iter().find(|lane| lane.id == old_id).unwrap();
            assert!(old.draining, "old lane must keep serving its lease");
            assert_eq!(old.state, LaneState::Up);
            let new = inner
                .lanes
                .iter()
                .find(|lane| lane.id == result.id)
                .unwrap();
            assert_eq!(new.replacement_of.as_deref(), Some(old_id.as_str()));
        }
        let stats = manager.stats();
        assert_eq!(stats.serving, 2, "{stats:?}");
        assert_eq!(stats.up, 3, "draining lanes still report their real state");

        // No new lease may land on the draining lane.
        for _ in 0..8 {
            let lease = manager.acquire().unwrap();
            assert_ne!(lease.id, old_id, "draining lane was picked: {lease:?}");
        }

        manager.release_leases(&[old_slot]).unwrap();
        // Expire the drain window without waiting the configured two minutes.
        {
            let mut inner = lock(&manager.inner);
            for lane in &mut inner.lanes {
                if lane.id == old_id {
                    lane.drain_deadline_ms = Some(now_ms() - 1);
                }
            }
        }
        manager.health_tick();
        let stats = manager.stats();
        assert_eq!(stats.serving, 2, "{stats:?}");
        assert_eq!(stats.total, 2, "the drained lane is retired: {stats:?}");
        assert!(
            manager
                .snapshot()
                .lanes
                .iter()
                .all(|lane| lane.id != old_id),
            "retired lane left in the snapshot"
        );
    }

    #[test]
    fn replacement_slots_bound_returns_busy_not_a_silent_noop() {
        let mut options = pool_options(2);
        options.replacement_slots = 1;
        let manager = PoolManager::new(options, Arc::new(MockDriver::new()));
        manager.start();
        let configured: Vec<String> = manager
            .snapshot()
            .lanes
            .iter()
            .map(|lane| lane.id.clone())
            .collect();
        let first = manager.acquire_leases(1, 60, None, None).unwrap();
        let first_id = first[0].backend_id.clone();
        let other_id = configured
            .iter()
            .find(|id| **id != first_id)
            .cloned()
            .unwrap();
        manager
            .redraw(RedrawSelector {
                id: Some(first_id.clone()),
                ..Default::default()
            })
            .unwrap();
        // Lease the other configured lane, then ask for its redraw.
        let mut second_id = String::new();
        for _ in 0..24 {
            let lease = manager.acquire_leases(1, 60, None, None).unwrap();
            if lease[0].backend_id == other_id {
                second_id = lease[0].backend_id.clone();
                break;
            }
        }
        assert!(!second_id.is_empty(), "no second lane acquired");
        let err = manager
            .redraw(RedrawSelector {
                id: Some(second_id.clone()),
                ..Default::default()
            })
            .unwrap_err();
        assert_eq!(err.kind, PoolErrorKind::Busy);
        assert!(err.message.contains("replacement slots exhausted"), "{err}");
        let inner = lock(&manager.inner);
        let lane = inner
            .lanes
            .iter()
            .find(|lane| lane.id == second_id)
            .unwrap();
        assert!(!lane.draining && !lane.retired);
    }

    #[test]
    fn manager_owns_one_supervised_child_and_kills_it_on_stop() {
        let dir = test_scratch("child-supervision");
        let spec = crate::child::ChildSpec {
            name: "mock-child".into(),
            command: if cfg!(windows) { "cmd.exe" } else { "sh" }.into(),
            args: if cfg!(windows) {
                vec!["/Q".into(), "/C".into(), "ping -n 30 127.0.0.1 >nul".into()]
            } else {
                vec!["-c".into(), "sleep 30".into()]
            },
            restart_backoff_ms: 50,
            max_backoff_ms: 100,
            ..Default::default()
        };
        let mut options = pool_options(1);
        options.child = Some(spec);
        let manager = PoolManager::with_state_path(
            options,
            Arc::new(MockDriver::new()),
            Some(dir.join("state.json")),
        );
        manager.start();
        let status = manager.stats().child.expect("child status");
        assert!(status.running, "{status:?}");
        let pid = status.pid.expect("child pid");
        manager.set_enabled(false).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while crate::child::process_alive(pid) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(!crate::child::process_alive(pid), "child {pid} orphaned");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn shared_public_ip_is_anycast() {
        struct SameIpDriver;
        impl LaneDriver for SameIpDriver {
            fn name(&self) -> &'static str {
                "same-ip"
            }
            fn start(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
                Ok(ProbeInfo {
                    public_ip: Some("203.0.113.9".into()),
                    colo: Some("MOCK".into()),
                    country: Some("MD".into()),
                    endpoint: Some(format!("mock:{}", lane.slot)),
                })
            }
            fn probe(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
                self.start(lane)
            }
        }
        let options = PoolOptions {
            seeds: Vec::new(),
            ..pool_options(2)
        };
        let manager = PoolManager::new(options, Arc::new(SameIpDriver));
        manager.start();
        let first = manager.acquire().unwrap();
        assert!(first.anycast);
        assert_eq!(first.public_ip, "203.0.113.9");
        let stats = manager.stats();
        assert_eq!(stats.anycast_egresses, 1);
        assert_eq!(stats.unique_egresses, 1);
    }

    #[test]
    fn status_and_health_shapes() {
        let manager = mock_manager(3);
        let status = manager.status();
        assert_eq!(status.size, 3);
        assert_eq!(status.backends.len(), 3);
        assert_eq!(manager.health().up, 3);
        let stats = manager.stats();
        assert_eq!(stats.up, 3);
        assert_eq!(stats.down, 0);
    }
    /// Driver that logs stop/start order and can fail the next start.
    struct LifecycleDriver {
        events: Mutex<Vec<String>>,
        fail_next_start: AtomicBool,
        seq: AtomicUsize,
        probe_fails: AtomicBool,
    }

    impl LifecycleDriver {
        fn new() -> Self {
            Self {
                events: Mutex::new(Vec::new()),
                fail_next_start: AtomicBool::new(false),
                seq: AtomicUsize::new(0),
                probe_fails: AtomicBool::new(false),
            }
        }
        fn events(&self) -> Vec<String> {
            self.events.lock().unwrap().clone()
        }
        fn info(&self, lane: &LaneRuntime) -> ProbeInfo {
            ProbeInfo {
                public_ip: Some(format!(
                    "2a09:bac:aa:bb::{:x}",
                    self.seq.fetch_add(1, Ordering::SeqCst) + 1
                )),
                colo: Some("MOCK".into()),
                country: Some("MD".into()),
                endpoint: Some(format!("mock:{}", lane.slot)),
            }
        }
    }

    impl LaneDriver for LifecycleDriver {
        fn name(&self) -> &'static str {
            "lifecycle"
        }
        fn start(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
            self.events
                .lock()
                .unwrap()
                .push(format!("start:{}:{:?}", lane.slot, lane.account));
            if self.fail_next_start.swap(false, Ordering::SeqCst) {
                return Err("injected start failure".into());
            }
            Ok(self.info(lane))
        }
        fn probe(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
            if self.probe_fails.load(Ordering::SeqCst) {
                return Err("injected probe failure".into());
            }
            Ok(self.info(lane))
        }
        fn stop(&self, lane: &LaneRuntime) {
            self.events
                .lock()
                .unwrap()
                .push(format!("stop:{}", lane.slot));
        }
    }

    fn lifecycle_manager(size: usize, driver: Arc<LifecycleDriver>) -> Arc<PoolManager> {
        let options = PoolOptions {
            enabled: true,
            size,
            accounts: (0..size).map(|i| format!("acct-{i}")).collect(),
            template: Some(LaneTemplate {
                id_prefix: "lane-".into(),
                base_socks: 28000,
                base_http: 28050,
            }),
            ..PoolOptions::default()
        };
        let manager = PoolManager::new(options, driver);
        manager.start();
        manager
    }

    #[test]
    fn heal_stops_the_old_lane_then_starts_and_advances_after_repeated_failures() {
        let driver = Arc::new(LifecycleDriver::new());
        let manager = lifecycle_manager(2, driver.clone());
        let account_before = manager.lane("lane-0").unwrap().id;
        assert!(account_before.contains("lane-0"));
        let account0 = lock(&manager.inner).lanes[0].account.clone();

        // First heal attempt: dead lane, one failure -> same identity.
        manager.mark_failure("lane-0", "test failure").unwrap();
        {
            let mut inner = lock(&manager.inner);
            inner.lanes[0].next_try_ms = Some(0);
        }
        driver.events.lock().unwrap().clear();
        manager.health_tick();
        let events = driver.events();
        assert_eq!(
            events.first().map(String::as_str),
            Some("stop:0"),
            "{events:?}"
        );
        assert!(
            events.iter().any(|e| e.starts_with("start:0")),
            "{events:?}"
        );
        assert_eq!(manager.lane("lane-0").unwrap().state, LaneState::Up);
        assert_eq!(lock(&manager.inner).lanes[0].account, account0);

        // Repeated failures: the healer must advance to another account.
        {
            let mut inner = lock(&manager.inner);
            let lane = &mut inner.lanes[0];
            lane.state = LaneState::Dead;
            lane.consecutive_start_failures = 2;
            lane.fails = 2;
            lane.next_try_ms = Some(0);
        }
        manager.health_tick();
        let advanced = lock(&manager.inner).lanes[0].account.clone();
        assert_ne!(advanced, account0, "identity did not advance");
        assert_eq!(manager.lane("lane-0").unwrap().state, LaneState::Up);
    }

    #[test]
    fn failed_redraw_rolls_back_to_the_previous_identity_and_does_not_shrink() {
        let driver = Arc::new(LifecycleDriver::new());
        let manager = lifecycle_manager(2, driver.clone());
        let before_account = lock(&manager.inner).lanes[0].account.clone();
        let before_ip = lock(&manager.inner).lanes[0].public_ip.clone();
        driver.fail_next_start.store(true, Ordering::SeqCst);
        let result = manager
            .redraw(RedrawSelector {
                slot: Some(0),
                ..Default::default()
            })
            .unwrap();
        assert!(result.rolled_back, "redraw must report the rollback");
        assert!(result.error.unwrap().contains("injected start failure"));
        let inner = lock(&manager.inner);
        assert_eq!(inner.lanes.len(), 2, "a failed redraw must not shrink");
        assert_eq!(inner.lanes[0].state, LaneState::Up);
        assert_eq!(inner.lanes[0].account, before_account);
        assert!(inner.lanes[0].public_ip.is_some());
        assert_ne!(inner.lanes[0].public_ip, before_ip);
        assert!(
            driver
                .events()
                .iter()
                .filter(|e| e.starts_with("stop:0"))
                .count()
                >= 2
        );
    }

    #[test]
    fn duplicate_64_is_pruned_at_most_twice() {
        struct DupDriver {
            starts: AtomicUsize,
        }
        impl LaneDriver for DupDriver {
            fn name(&self) -> &'static str {
                "dup"
            }
            fn start(&self, _lane: &LaneRuntime) -> Result<ProbeInfo, String> {
                self.starts.fetch_add(1, Ordering::SeqCst);
                Ok(ProbeInfo {
                    public_ip: Some("2a09:bac:12:34::9".into()),
                    colo: Some("MOCK".into()),
                    country: Some("MD".into()),
                    endpoint: None,
                })
            }
            fn probe(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
                self.start(lane)
            }
        }
        let driver = Arc::new(DupDriver {
            starts: AtomicUsize::new(0),
        });
        let options = PoolOptions {
            enabled: true,
            size: 3,
            template: Some(LaneTemplate {
                id_prefix: "lane-".into(),
                base_socks: 28000,
                base_http: 28050,
            }),
            ..PoolOptions::default()
        };
        let manager = PoolManager::new(options, driver.clone());
        manager.start();
        let starts_after_start = driver.starts.load(Ordering::SeqCst);
        manager.health_tick();
        let after_first = driver.starts.load(Ordering::SeqCst);
        assert_eq!(
            after_first,
            starts_after_start + 1,
            "one excess lane per group"
        );
        manager.health_tick();
        let after_second = driver.starts.load(Ordering::SeqCst);
        assert_eq!(after_second, after_first + 1, "second attempt allowed");
        manager.health_tick();
        assert_eq!(
            driver.starts.load(Ordering::SeqCst),
            after_second,
            "third attempt must be refused"
        );
        let inner = lock(&manager.inner);
        assert_eq!(inner.lanes[2].dup_tries, 2);
    }

    #[test]
    fn probe_failures_only_after_the_90s_cadence_and_two_verdicts() {
        let driver = Arc::new(LifecycleDriver::new());
        driver.probe_fails.store(true, Ordering::SeqCst);
        let manager = lifecycle_manager(2, driver.clone());
        {
            let mut inner = lock(&manager.inner);
            for lane in &mut inner.lanes {
                lane.last_probe_ms = Some(now_ms() - 91_000);
            }
        }
        manager.health_tick();
        assert_eq!(lock(&manager.inner).lanes[0].fails, 1);
        assert_eq!(manager.lane("lane-0").unwrap().state, LaneState::Up);
        // The 90 s cadence means the next tick has nothing due.
        manager.health_tick();
        assert_eq!(lock(&manager.inner).lanes[0].fails, 1);
        {
            let mut inner = lock(&manager.inner);
            inner.lanes[0].last_probe_ms = Some(now_ms() - 91_000);
        }
        manager.health_tick();
        assert_eq!(manager.lane("lane-0").unwrap().state, LaneState::Dead);
    }
}
