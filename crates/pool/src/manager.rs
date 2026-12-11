//! Pool state machine: lanes, non-exclusive leases, rotation and telemetry.
//!
//! The port follows the Go `internal/pool` contract, with one deliberate
//! model change: a lane identity (`Lane::id`) is stable and the WARP account
//! is a separate field, so rotating accounts never changes lease IDs. The
//! wire contracts (`/api/v1`, `/api/v2`) keep the Go shapes.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rr_common::LaneState;
use serde::Serialize;
use serde_json::{json, Value};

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

fn lock(inner: &Mutex<Inner>) -> MutexGuard<'_, Inner> {
    inner.lock().unwrap_or_else(|poison| poison.into_inner())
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
    last_event_epoch: u64,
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
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct PoolStats {
    pub enabled: bool,
    pub state: String,
    pub size: usize,
    pub up: usize,
    pub starting: usize,
    pub down: usize,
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
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct PoolHealth {
    pub enabled: bool,
    pub total: usize,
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
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct RedrawResult {
    pub slot: usize,
    pub id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub http_addr: String,
    pub state: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub public_ip: String,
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

/// RAII guard for the single-writer rotate path (Go `rotateMu.TryLock`).
struct RotateGuard<'a> {
    flag: &'a AtomicBool,
}

impl Drop for RotateGuard<'_> {
    fn drop(&mut self) {
        self.flag.store(false, Ordering::Release);
    }
}

pub struct PoolManager {
    inner: Mutex<Inner>,
    driver: Arc<dyn LaneDriver>,
    rotate_busy: AtomicBool,
    /// Shared `<data-root>/state.json` when the daemon runs this pool live.
    /// Tests and library callers leave it `None`, so nothing is written.
    state_path: Option<PathBuf>,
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

impl PoolManager {
    pub fn new(options: PoolOptions, driver: Arc<dyn LaneDriver>) -> Arc<Self> {
        Self::with_state_path(options, driver, None)
    }

    /// Build a manager that loads operator overrides (`enabled`, `size`,
    /// `rotation`) from `state_path` and persists every later change there.
    /// Only these three settings are stored; lanes are transient and are
    /// rebuilt from the template on the next start.
    pub fn with_state_path(
        options: PoolOptions,
        driver: Arc<dyn LaneDriver>,
        state_path: Option<PathBuf>,
    ) -> Arc<Self> {
        let mut options = options;
        if let Some(path) = &state_path {
            if let Some(value) = state_file_value(path, POOL_STATE_KEY) {
                match serde_json::from_value::<PersistedPoolOptions>(value) {
                    Ok(persisted) => {
                        if let Some(enabled) = persisted.enabled {
                            options.enabled = enabled;
                        }
                        if let Some(size) = persisted.size {
                            if (1..=600).contains(&size) {
                                options.size = size;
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
            last_event_epoch: 0,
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
        };
        Arc::new(Self {
            inner: Mutex::new(inner),
            driver,
            rotate_busy: AtomicBool::new(false),
            state_path,
        })
    }

    pub fn driver_name(&self) -> &'static str {
        self.driver.name()
    }

    /// Start every configured lane with bounded parallelism. Idempotent while
    /// the pool is already running (returns the lane count without respawning).
    pub fn start(&self) -> usize {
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
            inner.lanes.iter().map(runtime_of).collect::<Vec<_>>()
        };
        let mut ok = 0usize;
        // Managed WARP lanes are serial (account selection is stateful); the
        // unmanaged external fronts are independent and a serial 200-front
        // probe takes minutes. Sixteen in flight keeps startup bounded.
        let (static_lanes, warp_lanes): (Vec<_>, Vec<_>) =
            runtimes.iter().partition(|lane| !lane.managed);
        let ok_static = AtomicUsize::new(0);
        for chunk in static_lanes.chunks(16) {
            std::thread::scope(|scope| {
                for runtime in chunk {
                    let ok_static = &ok_static;
                    scope.spawn(move || {
                        let res = self.driver.start(runtime);
                        if self.apply_start(runtime, res) {
                            ok_static.fetch_add(1, Ordering::Relaxed);
                        }
                    });
                }
            });
        }
        ok += ok_static.load(Ordering::Relaxed);
        // WARP start is network-bound, not state-bound: the driver owns its
        // account and tunnel registry behind locks. Eight in flight keeps a
        // 200-lane cold start at tens of seconds instead of minutes.
        let ok_warp = AtomicUsize::new(0);
        for chunk in warp_lanes.chunks(8) {
            std::thread::scope(|scope| {
                for runtime in chunk {
                    let ok_warp = &ok_warp;
                    scope.spawn(move || {
                        let res = self.driver.start(runtime);
                        if self.apply_start(runtime, res) {
                            ok_warp.fetch_add(1, Ordering::Relaxed);
                        }
                    });
                }
            });
        }
        ok += ok_warp.load(Ordering::Relaxed);
        tracing::info!(
            driver = self.driver.name(),
            lanes = runtimes.len(),
            up = ok,
            "pool started"
        );
        runtimes.len()
    }

    pub fn enabled(&self) -> bool {
        lock(&self.inner).enabled
    }

    pub fn epoch(&self) -> u64 {
        let inner = lock(&self.inner);
        epoch_value_locked(&inner)
    }

    pub fn lane_count(&self) -> usize {
        lock(&self.inner).lanes.len()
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
            up: inner
                .lanes
                .iter()
                .filter(|l| l.state == LaneState::Up)
                .count(),
            unique_groups: unique_groups_locked(&inner),
            lanes: inner.lanes.iter().map(Lane::to_dto).collect(),
        }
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
        let inner = lock(&self.inner);
        let now = now_ms();
        let mut up = 0usize;
        let mut starting = 0usize;
        let mut down = 0usize;
        let mut uniq = HashSet::new();
        let mut shared_counts: HashMap<String, usize> = HashMap::new();
        for lane in &inner.lanes {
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
        let anycast = shared_counts.values().filter(|&&n| n > 1).count();
        let started_at = inner.started_at_ms.map(|ms| ms / 1000);
        let uptime_s = inner.started_at_ms.map(|ms| ((now - ms).max(0)) / 1000);
        PoolStats {
            enabled: inner.enabled,
            state: state_locked(&inner),
            size: status_size_locked(&inner),
            up,
            starting,
            down,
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
                .map(|lane| BackendStat {
                    id: lane.id.clone(),
                    state: lane.v1_state().to_string(),
                    public_ip: lane.public_ip.clone(),
                    country: lane.country.clone(),
                    socks_addr: lane.socks.clone(),
                    http_addr: lane.proxy.trim_start_matches("http://").to_string(),
                    endpoint: lane.endpoint.clone(),
                    up_at: lane.up_at_ms.map(|ms| ms / 1000),
                    requests: lane.requests,
                    errors: lane.errors,
                    fails: lane.fails,
                })
                .collect(),
            api: inner.options.api_url.clone(),
        }
    }

    pub fn health(&self) -> PoolHealth {
        let inner = lock(&self.inner);
        let up = inner
            .lanes
            .iter()
            .filter(|l| l.state == LaneState::Up)
            .count();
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
            total: inner.lanes.len(),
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
        let chosen = best_candidate(src, inner.rr, &seen);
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
        if inner.lanes.iter().any(|lane| lane.id == lease_id) {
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
        if !inner.enabled {
            return Err(PoolError::disabled());
        }
        if inner.lanes.is_empty() {
            return Err(PoolError::no_healthy());
        }
        let mut seen: HashSet<String> = inner.recent.iter().cloned().collect();
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            let Some((idx, unique)) = best_candidate(&inner.lanes, inner.rr, &seen) else {
                break;
            };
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
        inner.lanes[idx].set_ok(info.public_ip, info.colo, info.country, now);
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

    /// One health pass: expire cooldowns (fresh handshake), re-probe up and
    /// starting lanes, and retry down lanes after their backoff.
    pub fn health_tick(&self) {
        let now = now_ms();
        let mut tasks: Vec<(LaneRuntime, bool)> = Vec::new();
        {
            let mut inner = lock(&self.inner);
            if !inner.enabled {
                return;
            }
            for lane in &mut inner.lanes {
                if lane.state == LaneState::Cooldown
                    && lane.cooldown_until_ms.map(|at| now >= at).unwrap_or(true)
                {
                    // A spent egress is replaced by a fresh handshake, not by
                    // waiting for the old address to become usable.
                    lane.generation += 1;
                    lane.state = LaneState::Starting;
                    lane.public_ip = None;
                    lane.group64 = None;
                    lane.up_at_ms = None;
                    lane.fails = 0;
                    lane.last_error = None;
                    lane.next_try_ms = None;
                }
                if lane.state == LaneState::Dead
                    && lane.next_try_ms.map(|at| now >= at).unwrap_or(false)
                {
                    lane.generation += 1;
                    lane.state = LaneState::Starting;
                    lane.public_ip = None;
                    lane.group64 = None;
                    lane.colo = None;
                    lane.up_at_ms = None;
                    lane.fails = 0;
                    lane.next_try_ms = None;
                    tasks.push((runtime_of(lane), true));
                    continue;
                }
                if matches!(lane.state, LaneState::Starting | LaneState::Up) {
                    tasks.push((runtime_of(lane), false));
                }
            }
        }
        // Probe/restart in bounded parallel waves. A serial pass over the
        // live fleet spends one handshake per lane and makes the monitor lag
        // minutes behind its own 5 s cadence.
        for chunk in tasks.chunks(8) {
            std::thread::scope(|scope| {
                for (runtime, restart) in chunk {
                    let restart = *restart;
                    scope.spawn(move || {
                        let res = if restart {
                            self.driver.start(runtime)
                        } else {
                            self.driver.probe(runtime)
                        };
                        match res {
                            Ok(info) => self.apply_ok(runtime, info),
                            Err(err) => self.apply_probe_failure(runtime, err),
                        }
                    });
                }
            });
        }
    }

    /// Rotate every managed lane onto the freshest unused account and a new
    /// handshake, bumping the epoch. Static lanes are left untouched.
    pub fn rotate(&self) -> Result<usize, PoolError> {
        let _guard = self.begin_rotate()?;
        let (count, stagger) = {
            let mut inner = lock(&self.inner);
            if !inner.enabled {
                return Err(PoolError::disabled());
            }
            inner.rotate_total += 1;
            inner.last_rotate_at_ms = Some(now_ms());
            inner.epoch += 1;
            (inner.lanes.len(), inner.options.rotate_stagger_ms)
        };
        for slot in 0..count {
            let now = now_ms();
            let pair = {
                let mut inner = lock(&self.inner);
                if slot >= inner.lanes.len() || !inner.lanes[slot].managed {
                    None
                } else {
                    let old = runtime_of(&inner.lanes[slot]);
                    let account = pick_account_locked(&mut inner.accounts, now);
                    inner.restarts = inner.restarts.saturating_add(1);
                    let lane = &mut inner.lanes[slot];
                    lane.account = account;
                    lane.generation += 1;
                    lane.state = LaneState::Starting;
                    lane.public_ip = None;
                    lane.group64 = None;
                    lane.colo = None;
                    lane.up_at_ms = None;
                    lane.fails = 0;
                    lane.last_error = None;
                    lane.cooldown_until_ms = None;
                    lane.next_try_ms = None;
                    Some((old, runtime_of(lane)))
                }
            };
            if let Some((old, runtime)) = pair {
                self.driver.stop(&old);
                let res = self.driver.start(&runtime);
                self.apply_start(&runtime, res);
                if stagger > 0 {
                    std::thread::sleep(Duration::from_millis(stagger));
                }
            }
        }
        tracing::info!(lanes = count, "pool rotated");
        Ok(count)
    }

    /// Redraw one lane's handshake while keeping its account.
    pub fn redraw(&self, selector: RedrawSelector) -> Result<RedrawResult, PoolError> {
        let _guard = self.begin_rotate()?;
        let now = now_ms();
        let (runtime, old) = {
            let mut inner = lock(&self.inner);
            if !inner.enabled {
                return Err(PoolError::disabled());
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
            if !inner.lanes[slot].managed {
                return Err(PoolError::new(
                    PoolErrorKind::StaticLane,
                    format!("slot {slot} is a static backend (no worker to redraw)"),
                ));
            }
            inner.epoch += 1;
            inner.last_rotate_at_ms = Some(now);
            let old = runtime_of(&inner.lanes[slot]);
            inner.restarts = inner.restarts.saturating_add(1);
            let lane = &mut inner.lanes[slot];
            lane.generation += 1;
            lane.state = LaneState::Starting;
            lane.public_ip = None;
            lane.group64 = None;
            lane.colo = None;
            lane.up_at_ms = None;
            lane.fails = 0;
            lane.last_error = None;
            lane.cooldown_until_ms = None;
            lane.next_try_ms = None;
            (runtime_of(lane), old)
        };
        self.driver.stop(&old);
        let res = self.driver.start(&runtime);
        self.apply_start(&runtime, res);
        let inner = lock(&self.inner);
        let lane = inner
            .lanes
            .iter()
            .find(|lane| lane.id == runtime.id)
            .or_else(|| inner.lanes.get(runtime.slot));
        let Some(lane) = lane else {
            return Err(PoolError::new(PoolErrorKind::NotFound, "lane disappeared"));
        };
        let result = RedrawResult {
            slot: lane.slot,
            id: lane.id.clone(),
            http_addr: lane.proxy.trim_start_matches("http://").to_string(),
            state: lane.v1_state().to_string(),
            public_ip: lane.public_ip.clone().unwrap_or_default(),
        };
        tracing::info!(
            slot = result.slot,
            state = %result.state,
            ip = %result.public_ip,
            "pool redraw one"
        );
        Ok(result)
    }

    /// Re-handshake every managed lane on its current account and collapse
    /// duplicate /64s (two lanes in one group spend one budget).
    pub fn retunnel(&self) -> Result<usize, PoolError> {
        let _guard = self.begin_rotate()?;
        let (count, stagger) = {
            let mut inner = lock(&self.inner);
            if !inner.enabled {
                return Err(PoolError::disabled());
            }
            inner.epoch += 1;
            inner.last_rotate_at_ms = Some(now_ms());
            (inner.lanes.len(), inner.options.rotate_stagger_ms)
        };
        for slot in 0..count {
            let pair = {
                let mut inner = lock(&self.inner);
                if slot >= inner.lanes.len() || !inner.lanes[slot].managed {
                    None
                } else {
                    let old = runtime_of(&inner.lanes[slot]);
                    inner.restarts = inner.restarts.saturating_add(1);
                    let lane = &mut inner.lanes[slot];
                    lane.generation += 1;
                    lane.state = LaneState::Starting;
                    lane.public_ip = None;
                    lane.group64 = None;
                    lane.colo = None;
                    lane.up_at_ms = None;
                    lane.fails = 0;
                    lane.last_error = None;
                    lane.cooldown_until_ms = None;
                    lane.next_try_ms = None;
                    Some((old, runtime_of(lane)))
                }
            };
            if let Some((old, runtime)) = pair {
                self.driver.stop(&old);
                let res = self.driver.start(&runtime);
                self.apply_start(&runtime, res);
                if stagger > 0 {
                    std::thread::sleep(Duration::from_millis(stagger));
                }
            }
        }
        // Collapse any /64 collision the fresh draws produced. Two passes,
        // like the Go retunnel.
        for _ in 0..2 {
            let dup_slots = {
                let inner = lock(&self.inner);
                duplicate_slots_locked(&inner)
            };
            if dup_slots.is_empty() {
                break;
            }
            for slot in dup_slots {
                let pair = {
                    let mut inner = lock(&self.inner);
                    if slot >= inner.lanes.len() || !inner.lanes[slot].managed {
                        None
                    } else {
                        let old = runtime_of(&inner.lanes[slot]);
                        inner.restarts = inner.restarts.saturating_add(1);
                        let lane = &mut inner.lanes[slot];
                        lane.generation += 1;
                        lane.state = LaneState::Starting;
                        lane.public_ip = None;
                        lane.group64 = None;
                        lane.up_at_ms = None;
                        lane.fails = 0;
                        Some((old, runtime_of(lane)))
                    }
                };
                if let Some((old, runtime)) = pair {
                    self.driver.stop(&old);
                    let res = self.driver.start(&runtime);
                    self.apply_start(&runtime, res);
                }
            }
        }
        tracing::info!(lanes = count, "pool retunnel redrawn");
        Ok(count)
    }

    /// Persist the operator-visible pool settings (`enabled`, `size`,
    /// `rotation`) into the shared state file. Lanes stay transient. A write
    /// failure is logged, not turned into a fake "nothing changed": the
    /// in-memory action already happened.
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
        if let Err(err) = update_state_file(path, &[(POOL_STATE_KEY, value)]) {
            tracing::warn!(state = %path.display(), error = %err, "persist pool settings");
        }
    }

    /// Enable/disable the pool. Disabling stops every driver and clears the
    /// lane table (Go `Stop` clears backends); enabling rebuilds and starts.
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
                    lane.next_try_ms = None;
                }
                inner.lanes.iter().map(runtime_of).collect::<Vec<_>>()
            };
            let mut ok = 0usize;
            for runtime in &runtimes {
                let res = self.driver.start(runtime);
                if self.apply_start(runtime, res) {
                    ok += 1;
                }
            }
            self.persist_pool_state();
            Ok(ok)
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
                let lanes = std::mem::take(&mut inner.lanes);
                lanes.iter().map(runtime_of).collect::<Vec<_>>()
            };
            for runtime in &runtimes {
                self.driver.stop(runtime);
            }
            self.persist_pool_state();
            Ok(0)
        }
    }

    /// Resize the active lane set. Static-only pools cannot grow past their
    /// configured entries; templated (mock/child) pools mint new slots.
    pub fn set_size(&self, size: usize) -> Result<usize, PoolError> {
        let _guard = self.begin_rotate()?;
        if size == 0 {
            return Ok(lock(&self.inner).lanes.len());
        }
        if size > 600 {
            return Err(PoolError::bad_request("size must be <= 600"));
        }
        let mut to_start: Vec<LaneRuntime> = Vec::new();
        let mut to_stop: Vec<LaneRuntime> = Vec::new();
        let was_enabled;
        {
            let mut inner = lock(&self.inner);
            was_enabled = inner.enabled;
            if !inner.enabled {
                inner.options.size = size;
            } else {
                let managed_before = inner.lanes.iter().filter(|lane| lane.managed).count();
                if size < managed_before {
                    // Remove managed lanes from the tail; static fronts are not
                    // part of `size` and stay untouched.
                    let mut removed = 0usize;
                    let mut i = inner.lanes.len();
                    while i > 0 && removed < managed_before - size {
                        i -= 1;
                        if inner.lanes[i].managed {
                            let lane = inner.lanes.remove(i);
                            to_stop.push(runtime_of(&lane));
                            removed += 1;
                        }
                    }
                } else if size > managed_before {
                    let Some(template) = inner.options.template.clone() else {
                        return Err(PoolError::bad_request(
                            "size exceeds configured static lanes",
                        ));
                    };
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
                        inner.lanes.push(lane);
                        to_start.push(runtime);
                        next_slot = next_slot.saturating_add(1);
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
        for runtime in &to_start {
            let res = self.driver.start(runtime);
            self.apply_start(runtime, res);
        }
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
            let kind = match prev.as_ref() {
                Some(prev) if prev.state == cur.state => "backend.restarted",
                _ if cur.state == LaneState::Up => "backend.up",
                _ if cur.state == LaneState::Starting => "backend.starting",
                _ => "backend.down",
            };
            let data = json!({
                "backend": id,
                "from": prev.as_ref().map(|p| state_name(p.state)).unwrap_or(""),
                "to": state_name(cur.state),
                "ip": cur.ip,
            });
            emit_locked(&mut inner, kind, epoch, now_s, Some(data));
            inner.snap.insert(id, cur);
        }
        if epoch != inner.last_event_epoch {
            inner.last_event_epoch = epoch;
            emit_locked(
                &mut inner,
                "pool.epoch",
                epoch,
                now_s,
                Some(json!({"epoch": epoch})),
            );
        }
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
                if let Some(lane) = generation_lane_mut(&mut inner, runtime) {
                    lane.state = LaneState::Dead;
                    lane.errors = lane.errors.saturating_add(1);
                    lane.fails = lane.fails.saturating_add(1);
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
        let mut inner = lock(&self.inner);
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
        if info.endpoint.is_some() {
            lane.endpoint = info.endpoint;
        }
    }

    fn apply_probe_failure(&self, runtime: &LaneRuntime, err: String) {
        let now = now_ms();
        let mut inner = lock(&self.inner);
        let Some(lane) = generation_lane_mut(&mut inner, runtime) else {
            return;
        };
        lane.fails = lane.fails.saturating_add(1);
        lane.score = (lane.score - 0.2).max(0.0);
        lane.last_error = Some(err);
        let limit = if lane.state == LaneState::Starting {
            5
        } else {
            3
        };
        if lane.fails >= limit {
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
    let mut seeds = if let Some(template) = &options.template {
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
    if options.template.is_none() && options.size > 0 && seeds.len() > options.size {
        seeds.truncate(options.size);
    }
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

fn status_size_locked(inner: &Inner) -> usize {
    if !inner.lanes.is_empty() {
        inner.lanes.len()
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
        generation: lane.generation,
        managed: lane.managed,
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
fn best_candidate(lanes: &[Lane], rr: usize, seen: &HashSet<String>) -> Option<(usize, bool)> {
    let n = lanes.len();
    if n == 0 {
        return None;
    }
    let rr = rr % n;
    let mut best_unique: Option<usize> = None;
    let mut best_any: Option<usize> = None;
    for offset in 0..n {
        let idx = (rr + offset) % n;
        let lane = &lanes[idx];
        if !lane.is_available() {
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
        if lane.state == LaneState::Up {
            if let Some(group) = &lane.group64 {
                groups.insert(group.clone());
            }
        }
    }
    groups.len()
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

fn duplicate_slots_locked(inner: &Inner) -> Vec<usize> {
    let mut seen: HashMap<String, usize> = HashMap::new();
    let mut dups = Vec::new();
    for (idx, lane) in inner.lanes.iter().enumerate() {
        if !lane.managed {
            continue;
        }
        let Some(group) = lane.group64.as_deref() else {
            continue;
        };
        if group.is_empty() {
            continue;
        }
        if seen.insert(group.to_string(), idx).is_some() {
            dups.push(idx);
        }
    }
    dups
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
        generation,
        managed: seed.managed,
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
    }

    impl SlowDriver {
        fn new(delay: Duration) -> Self {
            Self {
                delay,
                starts: AtomicUsize::new(0),
                probes: AtomicUsize::new(0),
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
            self.starts.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(self.delay);
            Ok(self.info(lane))
        }

        fn probe(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
            self.probes.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(self.delay);
            Ok(self.info(lane))
        }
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
        assert_eq!(manager.rotate().unwrap(), 3);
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
        manager.rotate().unwrap();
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
    }

    #[test]
    fn shared_public_ip_is_anycast() {
        let options = PoolOptions {
            enabled: true,
            size: 2,
            seeds: vec![
                LaneSeed::static_lane(
                    "a",
                    "127.0.0.1:28000",
                    "127.0.0.1:28050",
                    None,
                    Some("203.0.113.9".into()),
                ),
                LaneSeed::static_lane(
                    "b",
                    "127.0.0.1:28001",
                    "127.0.0.1:28051",
                    None,
                    Some("203.0.113.9".into()),
                ),
            ],
            ..PoolOptions::default()
        };
        let manager = PoolManager::new(options, Arc::new(MockDriver::new()));
        manager.start();
        let first = manager.acquire().unwrap();
        assert!(first.anycast);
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
}
