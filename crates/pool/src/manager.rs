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
/// Upper bound for configured lanes and replacement slots. The old 600 cap
/// made redraw fail once the pool grew past it, so every busy lane stayed
/// refused forever (409 "no free port pair").
pub const MAX_POOL_LANES: usize = 2048;

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn lock<T>(inner: &Mutex<T>) -> MutexGuard<'_, T> {
    inner.lock().unwrap_or_else(|poison| poison.into_inner())
}

/// Normalize an egress key to the quota unit: the IPv6 /64 group (or the
/// exact IPv4 address). Kept for diagnostics; the pool no longer withholds
/// lanes by gate verdict — the gateway owns the main/recovery partition.
fn gate_group_key(raw: &str) -> Option<String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    crate::lane::group64(raw).or_else(|| Some(raw.to_string()))
}

/// Backoff between in-place probes of a non-managed (static) lane in
/// cooldown/starting states where a quick retry is still useful.
const PROBE_RETRY_MS: i64 = 15_000;
/// Base backoff between in-place probes of a dead static lane.
const DEAD_PROBE_RETRY_MS: i64 = 60_000;
/// Cap for repeated failed static-lane probes.
const MAX_DEAD_PROBE_RETRY_MS: i64 = 300_000;
/// Healthy managed-lane probe cadence: two failures span ~3 min.
const MANAGED_PROBE_INTERVAL_MS: i64 = 90_000;
/// Healthy static-front probe cadence. Static fronts cannot be restarted by
/// the pool and the gateway probes them on demand, so a slower idle cadence
/// is enough to notice recovery without burning CPU/sockets.
const STATIC_PROBE_INTERVAL_MS: i64 = 180_000;
/// Re-check a static lane's first probe failure sooner than the healthy
/// cadence, so two consecutive verdicts still take the lane out promptly.
const STATIC_FAILED_PROBE_INTERVAL_MS: i64 = 60_000;

/// Exponential re-probe backoff for dead static lanes: first retry after
/// 60 s, then 120 s, capped at 300 s on sustained failure. Live `fails`
/// drives the step so a freshly failed lane is retried soon while a
/// long-dead listener settles at the cap.
fn dead_static_probe_backoff_ms(fails: u32) -> i64 {
    match fails {
        0..=2 => DEAD_PROBE_RETRY_MS,
        3 => DEAD_PROBE_RETRY_MS * 2,
        _ => MAX_DEAD_PROBE_RETRY_MS,
    }
}
/// Default age after which an in-flight start marker is considered lost
/// (thread died/hung without reporting back). A normal WARP/MASQUE
/// handshake completes well inside this window; only a stuck start is
/// expired so the lane can be retried or probed again.
const START_STALE_DEFAULT_MS: i64 = 90_000;

fn start_stale_ms() -> i64 {
    std::env::var("RR_START_STALE_S")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|seconds| *seconds > 0)
        .map(|seconds| (seconds as i64) * 1000)
        .unwrap_or(START_STALE_DEFAULT_MS)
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
    /// Explicit managed lanes appended after the template-driven lanes (for
    /// example native MASQUE lanes that have their own port block). They
    /// keep `managed = true` so the pool can redraw and replace them.
    pub extra_managed_seeds: Vec<LaneSeed>,
    /// Template for the appended managed lanes: `(first slot, template)`.
    /// Ports of extra seed `i` live at `base + i`, so a replacement in slot
    /// `s` maps to offset `s - start` and keeps the same port block/kind.
    pub extra_template: Option<(usize, LaneTemplate)>,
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
            extra_managed_seeds: Vec::new(),
            extra_template: None,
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
    /// being started and the timestamp the start began (ms). `health_tick`
    /// must never launch a second start for a Starting lane whose handshake
    /// is still in flight: the generation bump would discard the first
    /// start's result and leak its stack. The timestamp lets a lost/hung
    /// start expire instead of wedging the lane in Starting forever.
    starting: HashMap<String, (u64, i64)>,
    /// Replacement starts that reserved a slot but have not marked their old
    /// lane draining yet. Counting only already-draining lanes let concurrent
    /// redraws exceed `replacement_slots`.
    replacement_reservations: usize,
    /// Active non-leased proxy-front tunnels per lane. The front has no lease
    /// table, so immediate drain reaping must wait for these to finish too.
    front_holds: HashMap<String, usize>,
    /// Token -> lane id for every outstanding front hold. Tokens make a drop
    /// after pool disable/re-enable harmless: a stale FrontHold can no longer
    /// decrement a hold that belongs to a new tunnel.
    front_hold_tokens: HashMap<u64, String>,
    front_hold_seq: u64,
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

/// True while a start marker for `generation` is still young enough to be
/// in flight. An expired marker belongs to a start that vanished (panic or
/// killed thread); drop it so the lane can be retried instead of answering
/// 409 forever.
fn start_marker_in_flight(inner: &mut Inner, id: &str, generation: u64, now: i64) -> bool {
    match inner.starting.get(id).copied() {
        Some((g, at)) if g == generation => {
            if now.saturating_sub(at) >= start_stale_ms() {
                inner.starting.remove(id);
                false
            } else {
                true
            }
        }
        _ => false,
    }
}

/// Clears the in-flight start marker even if the driver panics or the task
/// is cancelled; without it a panic left the lane Starting and every redraw
/// answered 409 "already restarting" until the stale timeout.
struct StartingGuard<'a> {
    manager: &'a PoolManager,
    id: String,
    generation: u64,
}

impl Drop for StartingGuard<'_> {
    fn drop(&mut self) {
        self.manager.release_starting(&self.id, self.generation);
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
                                if (1..=MAX_POOL_LANES).contains(&size) {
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
            if let Some(size) = top_size.filter(|size| (1..=MAX_POOL_LANES).contains(size)) {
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
        // Lease ids must not repeat across a daemon restart: the gateway's
        // active-lease map and heartbeat table are keyed by lease id and can
        // outlive a wrouter-only restart. A process-unique starting point
        // keeps old drops from releasing a new lease.
        let lease_seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_micros() as u64)
            .unwrap_or(0)
            .saturating_mul(1000)
            .saturating_add(u64::from(std::process::id()) % 1000);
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
            lz_seq: lease_seed,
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
            replacement_reservations: 0,
            front_holds: HashMap::new(),
            front_hold_tokens: HashMap::new(),
            front_hold_seq: 0,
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
            let now = now_ms();
            inner.started = true;
            inner.started_at_ms = Some(now);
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
                inner.starting.insert(id, (generation, now));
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
        // Start managed WARP lanes and static fronts concurrently: a slow or
        // stuck WARP handshake must never hold the static fleet cold, and a
        // stalled lane must not block the rest of its batch (work-stealing
        // worker pool instead of a barrier per chunk).
        let (warp_ok, static_ok) = std::thread::scope(|scope| {
            let warp = scope.spawn(|| self.start_in_waves(&warp_lanes, 32));
            let statics = scope.spawn(|| self.start_in_waves(&live, 24));
            (warp.join().unwrap_or(0), statics.join().unwrap_or(0))
        });
        ok += warp_ok;
        ok += static_ok;
        ok
    }

    fn start_in_waves(&self, runtimes: &[LaneRuntime], width: usize) -> usize {
        let ok = AtomicUsize::new(0);
        let next = AtomicUsize::new(0);
        let workers = width.max(1).min(runtimes.len());
        std::thread::scope(|scope| {
            for _ in 0..workers {
                let ok = &ok;
                let next = &next;
                scope.spawn(move || loop {
                    let idx = next.fetch_add(1, Ordering::Relaxed);
                    let Some(runtime) = runtimes.get(idx) else {
                        break;
                    };
                    let _starting = StartingGuard {
                        manager: self,
                        id: runtime.id.clone(),
                        generation: runtime.generation,
                    };
                    let res = self.driver.start(runtime);
                    if self.apply_start(runtime, res) {
                        ok.fetch_add(1, Ordering::Relaxed);
                    }
                });
            }
        });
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
        let redrawing: HashSet<usize> = inner
            .lanes
            .iter()
            .enumerate()
            .filter(|(_, lane)| inner.redrawing.contains(&lane.id))
            .map(|(idx, _)| idx)
            .collect();
        let chosen = best_candidate(src, inner.rr, &seen, &redrawing, None);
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
        self.acquire_leases_preferred(n, ttl_s, affinity, owner, &[], &[])
    }

    /// v2 acquire with the gateway's preferred serving set and local
    /// exclusions. `preferred_ids` is a hard filter when non-empty (a cold
    /// turn proves one lane and subsequent turns stay on proven lanes while
    /// recovery refills the book); `excluded_ids` is always skipped.
    pub fn acquire_leases_preferred(
        &self,
        n: usize,
        ttl_s: u64,
        affinity: Option<String>,
        owner: Option<String>,
        preferred_ids: &[String],
        excluded_ids: &[String],
    ) -> Result<Vec<Lease>, PoolError> {
        self.acquire_leases_inner(n, ttl_s, affinity, owner, preferred_ids, excluded_ids)
    }

    /// Probe acquire. With the pool no longer withholding lanes by gate
    /// verdict this is the same lease path as a normal acquire; the gateway
    /// keeps the main/recovery partition and only hands main lanes to clients.
    pub fn acquire_leases_for_probe(
        &self,
        n: usize,
        ttl_s: u64,
        affinity: Option<String>,
        owner: Option<String>,
        preferred_ids: &[String],
        excluded_ids: &[String],
    ) -> Result<Vec<Lease>, PoolError> {
        self.acquire_leases_inner(n, ttl_s, affinity, owner, preferred_ids, excluded_ids)
    }

    fn acquire_leases_inner(
        &self,
        n: usize,
        ttl_s: u64,
        affinity: Option<String>,
        owner: Option<String>,
        preferred_ids: &[String],
        excluded_ids: &[String],
    ) -> Result<Vec<Lease>, PoolError> {
        let n = n.clamp(1, 16);
        let ttl = self.clamp_ttl(ttl_s);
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
        let mut seen: HashSet<String> = inner.recent.iter().cloned().collect();
        let mut picked: HashSet<usize> = inner
            .lanes
            .iter()
            .enumerate()
            .filter(|(_, lane)| {
                excluded_ids.iter().any(|id| id == &lane.id) || inner.redrawing.contains(&lane.id)
            })
            .map(|(idx, _)| idx)
            .collect();
        let only_preferred: Option<HashSet<usize>> = if preferred_ids.is_empty() {
            None
        } else {
            Some(
                inner
                    .lanes
                    .iter()
                    .enumerate()
                    .filter(|(_, lane)| preferred_ids.iter().any(|id| id == &lane.id))
                    .map(|(idx, _)| idx)
                    .collect(),
            )
        };
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            let Some((idx, unique)) = best_candidate(
                &inner.lanes,
                inner.rr,
                &seen,
                &picked,
                only_preferred.as_ref(),
            ) else {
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
            inner.acquire_total += 1;
            inner.acquire_fail += 1;
            inner.last_acquire_at_ms = Some(now);
            inner.last_acquire_err = Some("no healthy pool backend".into());
            return Err(PoolError::no_healthy());
        }
        let granted = out.len() as u64;
        inner.acquire_total += granted;
        inner.acquire_ok += granted;
        inner.last_acquire_at_ms = Some(now);
        inner.last_acquire_err = None;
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
        let (released, unknown) = {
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
            inner.release_total = inner.release_total.saturating_add(released.len() as u64);
            (released, unknown)
        };
        // A replaced lane whose last stream just ended is idle right now.
        // Waiting for the health tick (or the full drain window) kept the
        // eight replacement slots occupied for two minutes, so every later
        // redraw answered 409 "replacement slots exhausted". Retire it on the
        // release path instead.
        if !released.is_empty() {
            self.reap_draining(now_ms());
        }
        Ok((released, unknown))
    }

    /// Register an active proxy-front tunnel on a lane. The front has no
    /// lease, so this keeps `reap_draining` from stopping a lane under it.
    /// Returns a hold token; None when the lane is already draining/retired.
    /// The hold and the retire decision share the manager lock, otherwise a
    /// pick that raced a redraw could pin a lane after reap already stopped it.
    pub fn front_hold(&self, lane_id: &str) -> Option<u64> {
        let mut inner = lock(&self.inner);
        let lane = inner.lanes.iter().find(|lane| lane.id == lane_id)?;
        if lane.draining || lane.retired || lane.state != LaneState::Up {
            return None;
        }
        inner.front_hold_seq = inner.front_hold_seq.saturating_add(1);
        let token = inner.front_hold_seq;
        *inner.front_holds.entry(lane_id.to_string()).or_default() += 1;
        inner.front_hold_tokens.insert(token, lane_id.to_string());
        Some(token)
    }

    /// Drop one proxy-front hold by token. A zero count removes the lane entry.
    pub fn front_unhold(&self, token: u64) {
        let mut inner = lock(&self.inner);
        let Some(lane_id) = inner.front_hold_tokens.remove(&token) else {
            return;
        };
        let Some(count) = inner.front_holds.get_mut(&lane_id) else {
            return;
        };
        *count = count.saturating_sub(1);
        if *count == 0 {
            inner.front_holds.remove(&lane_id);
        }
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
        inner.lanes[idx].gate_status = 0;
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

    /// Compatibility hook: the gateway owns the main/recovery partition now.
    /// A 429 never withholds a lane inside the pool; it is recorded only in
    /// the driver's profile statistics and the gateway immediately moves the
    /// lane to its recovery pool.
    pub fn mark_gate_refused(&self, lane_id: &str) -> Result<(), PoolError> {
        let inner = lock(&self.inner);
        let idx = inner
            .lanes
            .iter()
            .position(|lane| lane.id == lane_id)
            .ok_or_else(|| {
                PoolError::new(PoolErrorKind::NotFound, format!("unknown lane: {lane_id}"))
            })?;
        let runtime = runtime_of(&inner.lanes[idx]);
        drop(inner);
        self.driver.note_gate_refused(&runtime);
        Ok(())
    }

    /// A shaped gate probe (or a swap to a fresh IP) admitted this egress.
    pub fn mark_gate_ok(&self, lane_id: &str, public_ip: &str) -> Result<(), PoolError> {
        let now = now_ms();
        let mut inner = lock(&self.inner);
        let idx = inner
            .lanes
            .iter()
            .position(|lane| lane.id == lane_id)
            .ok_or_else(|| {
                PoolError::new(PoolErrorKind::NotFound, format!("unknown lane: {lane_id}"))
            })?;
        let ip = (!public_ip.trim().is_empty()).then(|| public_ip.to_string());
        inner.lanes[idx].set_ok(ip, None, None, now);
        inner.lanes[idx].gate_status = 0;
        inner.lanes[idx].last_error = None;
        let runtime = runtime_of(&inner.lanes[idx]);
        drop(inner);
        self.driver.note_gate_ok(&runtime);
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
        let retry = if inner.lanes[idx].managed {
            15_000
        } else {
            dead_static_probe_backoff_ms(inner.lanes[idx].fails)
        };
        inner.lanes[idx].next_try_ms = Some(now + retry);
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
        self.health_tick_with_restart_mode(true);
    }

    /// Production health tick: probe synchronously on the dedicated health
    /// thread, but run slow lane restarts on a background thread so a 20s
    /// WARP handshake cannot delay the next probe/duplicate-prune pass.
    pub fn health_tick_background(&self) {
        self.health_tick_with_restart_mode(false);
    }

    fn health_tick_with_restart_mode(&self, wait_restarts: bool) {
        let now = now_ms();
        let stale_ms = start_stale_ms();
        let mut restart_slots: Vec<(usize, bool)> = Vec::new();
        let mut probe_tasks: Vec<LaneRuntime> = Vec::new();
        {
            let mut inner = lock(&self.inner);
            if !inner.enabled {
                return;
            }
            for idx in 0..inner.lanes.len() {
                // A lane with a live lease or proxy-front tunnel may still
                // be streaming an answer. Never stop/restart it here: the
                // stream would be cut.
                let busy = live_lease_count_locked(&inner, &inner.lanes[idx].id, now) > 0
                    || inner
                        .front_holds
                        .get(&inner.lanes[idx].id)
                        .copied()
                        .unwrap_or(0)
                        > 0;
                let (lane_id, generation) = {
                    let current = &inner.lanes[idx];
                    (current.id.clone(), current.generation)
                };
                let start_entry = inner.starting.get(&lane_id).copied();
                let mut start_in_flight = matches!(start_entry, Some((g, _)) if g == generation);
                let mut start_expired = false;
                if start_in_flight {
                    let started_at = start_entry.map(|(_, at)| at).unwrap_or(now);
                    if now.saturating_sub(started_at) >= stale_ms {
                        // The start thread vanished or hung without reporting
                        // back. Drop the marker so the lane is retried instead
                        // of sitting in Starting forever.
                        inner.starting.remove(&lane_id);
                        start_in_flight = false;
                        start_expired = true;
                    }
                }
                let lane = &mut inner.lanes[idx];
                if lane.retired || lane.draining || busy {
                    // A replaced lane serves only its existing leases; it is
                    // never restarted, probed or picked. `reap_draining`
                    // retires it when the last lease is gone.
                    continue;
                }
                match lane.state {
                    LaneState::Cooldown
                        if lane.cooldown_until_ms.map(|at| now >= at).unwrap_or(true)
                            && lane.next_try_ms.map(|at| now >= at).unwrap_or(true) =>
                    {
                        if lane.managed {
                            // A spent egress is replaced by a fresh handshake,
                            // not by waiting for the old address to become
                            // usable.
                            let advance = true;
                            restart_slots.push((idx, advance));
                        } else if lane.next_try_ms.map(|at| now >= at).unwrap_or(true) {
                            // Static fronts cannot be restarted by the pool;
                            // probe the existing listener in place.
                            lane.last_probe_ms = Some(now);
                            lane.next_try_ms = Some(now + PROBE_RETRY_MS);
                            probe_tasks.push(runtime_of(lane));
                        }
                    }
                    LaneState::Dead if lane.next_try_ms.map(|at| now >= at).unwrap_or(false) => {
                        if lane.managed {
                            let advance = lane.consecutive_start_failures >= 2 || lane.fails >= 2;
                            restart_slots.push((idx, advance));
                        } else {
                            // Non-managed (static) lanes have no driver
                            // lifecycle to restart; probe the front in place
                            // with an exponential backoff (60 -> 120 -> 300 s)
                            // so a down listener is re-checked instead of
                            // staying dead forever, without probing hundreds
                            // of dead fronts every 15 s.
                            lane.last_probe_ms = Some(now);
                            lane.next_try_ms = Some(now + dead_static_probe_backoff_ms(lane.fails));
                            probe_tasks.push(runtime_of(lane));
                        }
                    }
                    LaneState::Starting => {
                        // A start that landed leaves the lane Up; a Starting
                        // lane whose driver runtime vanished needs a start,
                        // not a probe (a probe cannot bind a missing lane).
                        // A start already in flight is left alone: launching
                        // a second one bumps the generation and discards the
                        // first result (measured: redraw returned "starting"
                        // and left a duplicate WARP stack behind).
                        if !start_in_flight {
                            if lane.managed {
                                if start_expired || !self.driver.lane_running(lane.slot) {
                                    let advance =
                                        lane.consecutive_start_failures >= 2 || lane.fails >= 2;
                                    restart_slots.push((idx, advance));
                                }
                            } else if lane.next_try_ms.map(|at| now >= at).unwrap_or(true) {
                                lane.last_probe_ms = Some(now);
                                lane.next_try_ms = Some(now + PROBE_RETRY_MS);
                                probe_tasks.push(runtime_of(lane));
                            }
                        }
                    }
                    LaneState::Up => {
                        // A static front has no in-process runtime to check;
                        // its health is the 90 s probe cadence below. Skipping
                        // lane_running keeps a recovered static lane from
                        // being marked dead on the next tick.
                        if lane.managed && !self.driver.lane_running(lane.slot) {
                            lane.fails = lane.fails.saturating_add(1);
                            lane.state = LaneState::Dead;
                            lane.next_try_ms = Some(now);
                            lane.last_error = Some("driver reported the lane runtime dead".into());
                            continue;
                        }
                        // Go prober economy: a healthy managed lane is touched
                        // only when the cached verdict is 90 s old (two
                        // failures therefore span ~3 min before the lane is
                        // marked down, never one 5 s tick). Static fronts use a
                        // slower 180 s cadence, but a static lane that already
                        // failed one probe is re-checked after 60 s so its
                        // second failure still lands promptly.
                        let interval = if lane.managed {
                            MANAGED_PROBE_INTERVAL_MS
                        } else if lane.fails > 0 {
                            STATIC_FAILED_PROBE_INTERVAL_MS
                        } else {
                            STATIC_PROBE_INTERVAL_MS
                        };
                        let due = lane
                            .last_probe_ms
                            .map(|at| now - at >= interval)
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
        // Prepare only as many restarts as run_restarts can start in this
        // tick. Preparing all due lanes first marked hundreds of them
        // Starting (clearing their serving IP) while only eight actually ran;
        // leave the rest Dead/queued for the next tick.
        let mut plans = Vec::with_capacity(8);
        for (slot, advance) in restart_slots {
            if plans.len() >= 8 {
                break;
            }
            if let Some(plan) = self.prepare_restart(slot, advance, false, false) {
                plans.push(plan);
            }
        }
        let restarted_slots: HashSet<usize> = plans.iter().map(|plan| plan.next.slot).collect();
        self.dispatch_restarts(plans, wait_restarts);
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
        self.prune_duplicate_groups(&restarted_slots, wait_restarts);
        self.reap_draining(now);
    }

    fn dispatch_restarts(&self, plans: Vec<RestartPlan>, wait: bool) {
        if plans.is_empty() {
            return;
        }
        if wait {
            self.run_restarts(plans, 8);
            return;
        }
        let Some(this) = self.self_ref.get().and_then(|weak| weak.upgrade()) else {
            self.run_restarts(plans, 8);
            return;
        };
        let spawned = std::thread::Builder::new()
            .name("rr-pool-restarts".into())
            .spawn(move || {
                this.run_restarts(plans, 8);
            });
        if let Err(err) = spawned {
            tracing::error!(error = %err, "pool restart worker spawn failed");
        }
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
                // Never yank a tunnel that still owns a live stream, even
                // past the soft drain deadline. The lease TTL/heartbeat bounds
                // the wait; retiring on the deadline alone cut long SSE turns.
                if live_lease_count_locked(&inner, &lane.id, now) > 0
                    || inner.front_holds.get(&lane.id).copied().unwrap_or(0) > 0
                {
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
                // The retired lane can never serve another request. Drop its
                // remaining lease rows so they stop counting as live and can
                // never pin a future drain or replacement slot.
                inner.leases.retain(|_, lease| lease.backend_id != id);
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
        ignore_redrawing: bool,
    ) -> Option<RestartPlan> {
        let now = now_ms();
        let mut inner = lock(&self.inner);
        if slot >= inner.lanes.len() || !inner.lanes[slot].managed {
            return None;
        }
        let (lane_id, generation) = {
            let lane = &inner.lanes[slot];
            if lane.retired || lane.draining {
                return None;
            }
            (lane.id.clone(), lane.generation)
        };
        if !ignore_redrawing && inner.redrawing.contains(&lane_id) {
            return None;
        }
        if start_marker_in_flight(&mut inner, &lane_id, generation, now) {
            return None;
        }
        let front_busy = inner.front_holds.get(&lane_id).copied().unwrap_or(0) > 0;
        if front_busy || (!ignore_redrawing && live_lease_count_locked(&inner, &lane_id, now) > 0) {
            return None;
        }
        let old = runtime_of(&inner.lanes[slot]);
        let chosen = if advance_account {
            pick_account_avoiding_locked(&mut inner.accounts, now, old.account.as_deref())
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
        inner
            .starting
            .insert(next.id.clone(), (next.generation, now));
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
        let _starting = StartingGuard {
            manager: self,
            id: plan.next.id.clone(),
            generation: plan.next.generation,
        };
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
        if matches!(inner.starting.get(id), Some((g, _)) if *g == generation) {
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
                let lane_id = lane.id.clone();
                let generation = lane.generation;
                let mut runtime = runtime_of(lane);
                runtime.avoid_account = false;
                // Reinstall the in-flight start token for the restore
                // generation. Without it health_tick/prune could launch a
                // second start/stop on this slot while the restore runs.
                inner.starting.insert(lane_id, (generation, now_ms()));
                runtime
            };
            let _starting = StartingGuard {
                manager: self,
                id: restore.id.clone(),
                generation: restore.generation,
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
                Err(err) => {
                    self.release_starting(&restore.id, restore.generation);
                    last_error = err;
                }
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

    /// Collapse egress groups to one lane: the most recently started member
    /// yields and restarts on another identity. Choosing by slot index always
    /// victimised MASQUE lanes because they are appended after direct WARP
    /// lanes, even when a direct lane was the newer duplicate. Two tries per
    /// lane, then the duplicate is accepted (endless churn costs more than the
    /// shared quota), matching the Go egress prober.
    fn prune_duplicate_groups(&self, skip_slots: &HashSet<usize>, wait_restarts: bool) {
        let now = now_ms();
        let mut slots = Vec::new();
        {
            let inner = lock(&self.inner);
            let mut groups: HashMap<String, Vec<usize>> = HashMap::new();
            for (idx, lane) in inner.lanes.iter().enumerate() {
                if lane.state != LaneState::Up || !lane.managed || lane.draining || lane.retired {
                    continue;
                }
                if live_lease_count_locked(&inner, &lane.id, now) > 0
                    || inner.front_holds.get(&lane.id).copied().unwrap_or(0) > 0
                {
                    continue;
                }
                if inner.redrawing.contains(&lane.id) {
                    continue;
                }
                if let Some(group) = lane.group64.as_deref().filter(|group| !group.is_empty()) {
                    groups.entry(group.to_string()).or_default().push(idx);
                }
            }
            for members in groups.values() {
                // One serving lane per /64: the gate's budget is per group,
                // so extra lanes on the same prefix only repeat the same
                // refusal. Only the newest-started excess lane yields, once
                // per health tick and at most twice: restarting every excess
                // lane at once churned WARP handshakes and starved streams.
                if members.len() <= 1 {
                    continue;
                }
                let Some(slot) = members
                    .iter()
                    .copied()
                    .filter(|idx| !skip_slots.contains(idx))
                    .max_by_key(|&idx| {
                        let lane = &inner.lanes[idx];
                        (lane.up_at_ms.unwrap_or(0), lane.generation, idx)
                    })
                else {
                    continue;
                };
                if inner.lanes[slot].dup_tries >= 2 {
                    continue;
                }
                slots.push(slot);
            }
        }
        // A duplicate try only counts once prepare_restart actually claimed
        // the lane (it can refuse while a redraw or start is in flight). A
        // failed claim must not burn one of the two allowed attempts.
        let mut plans = Vec::new();
        for slot in slots {
            let Some(plan) = self.prepare_restart(slot, true, false, false) else {
                continue;
            };
            {
                let mut inner = lock(&self.inner);
                if let Some(lane) = inner.lanes.get_mut(slot) {
                    if lane.id == plan.next.id && lane.generation == plan.next.generation {
                        lane.dup_tries = lane.dup_tries.saturating_add(1);
                    }
                }
            }
            plans.push(plan);
        }
        self.dispatch_restarts(plans, wait_restarts);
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
                    && !lane.draining
                    && !lane.retired
                    && live_lease_count_locked(&inner, &lane.id, now_ms()) == 0
                    && inner.front_holds.get(&lane.id).copied().unwrap_or(0) == 0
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
            .filter_map(|slot| self.prepare_restart(slot, true, true, false))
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
            let generation = old.generation;
            if inner.redrawing.contains(&lane_id) {
                return Err(PoolError::new(
                    PoolErrorKind::Busy,
                    format!("lane {lane_id} is already redrawing"),
                ));
            }
            if start_marker_in_flight(&mut inner, &lane_id, generation, now) {
                return Err(PoolError::new(
                    PoolErrorKind::Busy,
                    format!("lane {lane_id} is already restarting"),
                ));
            }
            let leases = live_lease_count_locked(&inner, &lane_id, now)
                + inner.front_holds.get(&lane_id).copied().unwrap_or(0);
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
        // A redraw is a capacity repair: move the identity and the SS path,
        // not just the handshake. Keeping either axis pinned hands back the
        // same colo and usually the same burned /64.
        let Some(plan) = self.prepare_restart(slot, true, true, true) else {
            let mut inner = lock(&self.inner);
            let restarting = match inner.lanes.get(slot) {
                Some(lane) => {
                    let id = lane.id.clone();
                    let generation = lane.generation;
                    start_marker_in_flight(&mut inner, &id, generation, now)
                }
                None => false,
            };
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
            if template_for_lane(&inner.options, &old_id).is_none() {
                return Err(PoolError::new(
                    PoolErrorKind::Busy,
                    format!(
                        "lane {old_id} has live leases but this pool has no port template for a replacement"
                    ),
                ));
            }
            let reserved = inner.replacement_reservations;
            let draining = inner
                .lanes
                .iter()
                .filter(|lane| lane.draining && !lane.retired)
                .count();
            let in_flight = draining.saturating_add(reserved);
            if in_flight >= inner.options.replacement_slots.max(1) {
                self.emit_busy_locked(
                    &mut inner,
                    "pool.replacement_refused",
                    now,
                    json!({"reason": "replacement slots exhausted", "lane": old_id}),
                );
                return Err(PoolError::new(
                    PoolErrorKind::Busy,
                    format!(
                        "replacement slots exhausted ({in_flight}/{}); release a drained lane lease first",
                        inner.options.replacement_slots
                    ),
                ));
            }
            let (slot, seed) = allocate_replacement_locked(&inner, &old_id)?;
            let mut lane = Lane::new(slot, seed);
            lane.generation = 1;
            lane.state = LaneState::Starting;
            // A replacement is not admitted until the shaped gate probe
            // answers 200; normal acquire skips gate_status == 429.
            lane.gate_status = 429;
            lane.replacement_of = Some(old_id.clone());
            // A replacement is a capacity repair: take a free WARP identity
            // and rotate the SS path so it lands on a different /64.
            let mut runtime = runtime_of(&lane);
            runtime.avoid_account = true;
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
                    let placeholder =
                        replacement_seed_for_placeholder(&inner, placeholder_slot, &old_id);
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
                .insert(runtime.id.clone(), (runtime.generation, now));
            inner.replacement_reservations = inner.replacement_reservations.saturating_add(1);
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
        let _starting = StartingGuard {
            manager: self,
            id: runtime.id.clone(),
            generation: runtime.generation,
        };
        match self.driver.start(&runtime) {
            Ok(info) => {
                self.apply_ok(&runtime, info);
                let now = now_ms();
                let mut inner = lock(&self.inner);
                inner.replacement_reservations = inner.replacement_reservations.saturating_sub(1);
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
                inner.replacement_reservations = inner.replacement_reservations.saturating_sub(1);
                if matches!(inner.starting.get(&runtime.id), Some((g, _)) if *g == runtime.generation)
                {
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
                .filter(|(_, lane)| {
                    lane.managed
                        && lane.state == LaneState::Up
                        && !lane.draining
                        && !lane.retired
                        && inner.front_holds.get(&lane.id).copied().unwrap_or(0) == 0
                })
                .map(|(slot, _)| slot)
                .collect();
            inner.restarts = inner.restarts.saturating_add(targets.len() as u64);
            (targets, inner.options.rotate_stagger_ms)
        };
        let plans: Vec<RestartPlan> = targets
            .into_iter()
            .filter_map(|slot| self.prepare_restart(slot, true, true, false))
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
        let skip_slots = HashSet::new();
        for _ in 0..2 {
            self.prune_duplicate_groups(&skip_slots, true);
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
                let now = now_ms();
                inner.started = true;
                inner.epoch += 1;
                inner.started_at_ms = Some(now);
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
                    inner.starting.insert(id, (generation, now));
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
                inner.front_holds.clear();
                inner.front_hold_tokens.clear();
                inner.replacement_reservations = 0;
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
        self.set_size_inner(size, true)
    }

    /// Temporary capacity repair used by the gateway while a refused lane is
    /// draining a live stream. It never persists to state.json, so a crash or
    /// restart during recovery cannot poison the operator's pool size.
    pub fn set_size_temporary(&self, size: usize) -> Result<usize, PoolError> {
        self.set_size_inner(size, false)
    }

    fn set_size_inner(&self, size: usize, persist: bool) -> Result<usize, PoolError> {
        let _guard = self.begin_resize()?;
        if size == 0 {
            return Ok(managed_size_locked(&lock(&self.inner)));
        }
        if size > MAX_POOL_LANES {
            return Err(PoolError::bad_request(format!(
                "size must be <= {MAX_POOL_LANES}"
            )));
        }
        let size = match self.driver.registered_accounts() {
            Some(total) if total > 0 => size.min(total),
            _ => size,
        };
        let mut to_start: Vec<LaneRuntime> = Vec::new();
        let mut to_stop: Vec<LaneRuntime> = Vec::new();
        let mut applied_size = size;
        let was_enabled;
        {
            let mut inner = lock(&self.inner);
            was_enabled = inner.enabled;
            if !inner.enabled {
                if persist {
                    inner.options.size = size;
                }
            } else {
                let now = now_ms();
                let managed_before = managed_size_locked(&inner);
                if size < managed_before {
                    // Retire managed lanes from the tail without removing
                    // vector entries: slot == index and static fronts keep
                    // their positions. Never stop a lane with a live lease,
                    // an in-flight start or redraw: those are skipped; a
                    // blocked base lane stops the shrink instead of punching a
                    // hole that later growth could collide with.
                    let mut removed = 0usize;
                    let mut i = inner.lanes.len();
                    while i > 0 && removed < managed_before - size {
                        i -= 1;
                        let skip = {
                            let lane = &inner.lanes[i];
                            !lane.managed
                                || lane.retired
                                || lane.replacement_of.is_some()
                                || is_extra_managed_lane(&inner.options, lane)
                        };
                        if skip {
                            continue;
                        }
                        let blocked = {
                            let lane = &inner.lanes[i];
                            lane.draining
                                || live_lease_count_locked(&inner, &lane.id, now) > 0
                                || inner.front_holds.get(&lane.id).copied().unwrap_or(0) > 0
                                || inner.redrawing.contains(&lane.id)
                                || matches!(inner.starting.get(&lane.id), Some((g, _)) if *g == lane.generation)
                        };
                        if blocked {
                            break;
                        }
                        let runtime = runtime_of(&inner.lanes[i]);
                        {
                            let lane = &mut inner.lanes[i];
                            lane.retired = true;
                            lane.draining = false;
                            lane.state = LaneState::Dead;
                            lane.last_error = Some("resized out".to_string());
                        }
                        inner.starting.remove(&runtime.id);
                        to_stop.push(runtime);
                        removed += 1;
                    }
                    applied_size = managed_before.saturating_sub(removed);
                } else if size > managed_before {
                    if let Some(template) = inner.options.template.clone() {
                        // Allocate template offsets monotonically above every
                        // existing id (including retired lanes). Deriving the
                        // offset from the active count reused a live lane id and
                        // port after a shrink that skipped a busy tail lane.
                        let prefix = template.id_prefix.as_str();
                        let mut next_offset = inner
                            .lanes
                            .iter()
                            .filter_map(|lane| lane.id.strip_prefix(prefix))
                            .filter_map(|suffix| suffix.parse::<usize>().ok())
                            .max()
                            .map(|value| value.saturating_add(1))
                            .unwrap_or(0);
                        let mut next_slot = inner
                            .lanes
                            .iter()
                            .map(|lane| lane.slot)
                            .max()
                            .unwrap_or(0)
                            .saturating_add(1);
                        for _ in managed_before..size {
                            let mut seed = template.seed(next_offset);
                            seed.account = pick_account_locked(&mut inner.accounts, now);
                            let mut lane = Lane::new(next_slot, seed);
                            lane.generation = 1;
                            lane.state = LaneState::Starting;
                            let runtime = runtime_of(&lane);
                            inner
                                .starting
                                .insert(runtime.id.clone(), (runtime.generation, now));
                            inner.lanes.push(lane);
                            to_start.push(runtime);
                            next_slot = next_slot.saturating_add(1);
                            next_offset = next_offset.saturating_add(1);
                        }
                    } else if size > inner.lanes.len() {
                        // Static-only pools have nothing to mint past their
                        // configured fronts. A same-size resize is accepted.
                        return Err(PoolError::bad_request(
                            "size exceeds configured static lanes",
                        ));
                    }
                }
                if persist {
                    inner.options.size = applied_size;
                }
            }
        }
        if !was_enabled {
            if persist {
                self.persist_pool_state();
            }
            return Ok(size);
        }
        for runtime in &to_stop {
            self.driver.stop(runtime);
        }
        self.spawn_lanes(to_start, true);
        if persist {
            self.persist_pool_state();
        }
        Ok(managed_size_locked(&lock(&self.inner)))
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

    /// Resize only needs mutual exclusion with other rotates/resizes. An
    /// in-flight per-lane redraw is independent: growth appends new slots and
    /// shrink skips lanes that are redrawing or starting, so rejecting every
    /// resize with 409 while recovery runs only prevents replacement capacity.
    fn begin_resize(&self) -> Result<RotateGuard<'_>, PoolError> {
        if self
            .rotate_busy
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(PoolError::new(
                PoolErrorKind::Busy,
                "pool busy: a rotate or resize is already running",
            ));
        }
        Ok(RotateGuard {
            flag: &self.rotate_busy,
        })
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
                if matches!(inner.starting.get(&runtime.id), Some((g, _)) if *g == runtime.generation)
                {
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
        if matches!(inner.starting.get(&runtime.id), Some((g, _)) if *g == runtime.generation) {
            inner.starting.remove(&runtime.id);
        }
        let new_ip_key = info
            .public_ip
            .as_deref()
            .map(str::trim)
            .filter(|ip| !ip.is_empty())
            .map(str::to_string);
        // Refusals are keyed by the quota unit (/64), never the full /128:
        // a fresh address inside a burned group is still burned. A redraw
        // never admits itself: gate_status stays 429 until a probe 200 calls
        // mark_gate_ok.
        let _new_group_key = new_ip_key.as_deref().and_then(gate_group_key);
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
            lane.next_try_ms = Some(
                now + if lane.managed {
                    15_000
                } else {
                    dead_static_probe_backoff_ms(lane.fails)
                },
            );
            return;
        }
        lane.set_ok(info.public_ip, info.colo, info.country, now);
        lane.last_probe_ms = Some(now);
        lane.consecutive_start_failures = 0;
        if info.endpoint.is_some() {
            lane.endpoint = info.endpoint;
        }
        if let Some(account) = bound {
            lane.account = Some(account);
        }
        // Landing on a /64 that no other serving lane shares clears the
        // duplicate-redraw budget: the lane found its own group again.
        let lane_id = lane.id.clone();
        let group = lane.group64.clone().filter(|group| !group.is_empty());
        let shared = group.as_deref().is_some_and(|group| {
            inner.lanes.iter().any(|other| {
                other.id != lane_id
                    && other.state == LaneState::Up
                    && !other.draining
                    && !other.retired
                    && other.group64.as_deref() == Some(group)
            })
        });
        if !shared {
            if let Some(lane) = inner.lanes.get_mut(runtime.slot) {
                if lane.id == lane_id {
                    lane.dup_tries = 0;
                }
            }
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
        // the Go stand's ~3 min window at the 90 s probe cadence. Managed
        // lanes keep the short retry; dead static fronts back off
        // exponentially (60 -> 120 -> 300 s).
        if lane.fails >= 2 {
            lane.state = LaneState::Dead;
            lane.next_try_ms = Some(
                now + if lane.managed {
                    15_000
                } else {
                    dead_static_probe_backoff_ms(lane.fails)
                },
            );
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
    let mut seeds = if let Some(template) = &options.template {
        let target = options.size.max(1);
        while managed.len() < target {
            managed.push(template.seed(managed.len()));
        }
        managed.truncate(target);
        managed
    } else {
        managed
    };
    seeds.extend(options.extra_managed_seeds.iter().cloned());
    seeds.append(&mut statics);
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
    pick_account_avoiding_locked(accounts, now, None)
}

fn pick_account_index_locked(accounts: &[AccountSlot], skip: Option<&str>) -> Option<usize> {
    let mut fresh: Option<usize> = None;
    let mut used: Option<usize> = None;
    for (i, account) in accounts.iter().enumerate() {
        if skip == Some(account.id.as_str()) {
            continue;
        }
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
    fresh.or(used)
}

/// Pick the freshest unused account, but never the account the lane is
/// already on when another identity exists: a redraw/heal must change the
/// WARP account (and with the new SS path the /64), not reuse the burned one.
fn pick_account_avoiding_locked(
    accounts: &mut [AccountSlot],
    now: i64,
    avoid: Option<&str>,
) -> Option<String> {
    let idx = pick_account_index_locked(accounts, avoid)
        .or_else(|| pick_account_index_locked(accounts, None))?;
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
    let active: Vec<&Lane> = inner
        .lanes
        .iter()
        .filter(|lane| !lane.retired && !lane.draining)
        .collect();
    let up = active
        .iter()
        .filter(|lane| lane.state == LaneState::Up)
        .count();
    if active.is_empty() {
        "starting".to_string()
    } else if up == 0 {
        "degraded".to_string()
    } else if up < active.len() {
        // Transient Starting lanes (redraw spares) or dead external fronts
        // must not flip an already-serving pool back to `starting`.
        "degraded".to_string()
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

/// True for managed lanes appended from `extra_managed_seeds` (native MASQUE
/// lanes with their own port block). They stay `managed` so the pool can
/// redraw them, but they are NOT part of `pool.size` and must never be
/// retired by a shrink or counted as WARP slots.
fn is_extra_managed_lane(options: &PoolOptions, lane: &Lane) -> bool {
    if !lane.managed {
        return false;
    }
    if let Some((_, template)) = &options.extra_template {
        let primary_same_prefix = options
            .template
            .as_ref()
            .is_some_and(|primary| primary.id_prefix == template.id_prefix);
        if !primary_same_prefix && lane.id.starts_with(&template.id_prefix) {
            return true;
        }
    }
    options
        .extra_managed_seeds
        .iter()
        .any(|seed| seed.id == lane.id)
}

fn managed_size_locked(inner: &Inner) -> usize {
    inner
        .lanes
        .iter()
        .filter(|lane| {
            lane.managed
                && !lane.retired
                && lane.replacement_of.is_none()
                && !is_extra_managed_lane(&inner.options, lane)
        })
        .count()
}

fn status_size_locked(inner: &Inner) -> usize {
    if inner.lanes.iter().any(|lane| lane.managed) {
        managed_size_locked(inner)
    } else if inner.options.size > 0 {
        inner.options.size
    } else {
        0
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

/// Rank one lane against another: score first, then least recently leased,
/// then lowest request count, then circular distance from the RR cursor.
/// Probe recency (`last_ok_ms`) is deliberately not a ranking key: health
/// probes refresh it in slot order and it pinned traffic to whichever lane
/// was probed last. Returns `Ordering::Less` when `a` should be preferred.
/// Allocation-free: callers scan the lane slice, which keeps acquire O(n)
/// without a sort buffer.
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
            a.last_lease_ms
                .unwrap_or(i64::MIN)
                .cmp(&b.last_lease_ms.unwrap_or(i64::MIN))
        })
        .then_with(|| a.requests.cmp(&b.requests))
        .then_with(|| ((ia + n - rr) % n).cmp(&((ib + n - rr) % n)))
}

/// The best available lane, preferring one whose /64 was not handed out in
/// this cycle. Returns `(index, unique_group)`.
fn best_candidate(
    lanes: &[Lane],
    rr: usize,
    seen: &HashSet<String>,
    exclude: &HashSet<usize>,
    only: Option<&HashSet<usize>>,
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
        if only.is_some_and(|allowed| !allowed.contains(&idx)) {
            continue;
        }
        let lane = &lanes[idx];
        if !lane.is_available() || lane.draining || lane.retired {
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
fn template_for_lane<'a>(
    options: &'a PoolOptions,
    lane_id: &str,
) -> Option<(&'a LaneTemplate, usize)> {
    if let Some((start, template)) = &options.extra_template {
        if lane_id.starts_with(&template.id_prefix) {
            return Some((template, *start));
        }
    }
    options.template.as_ref().map(|template| (template, 0))
}

fn replacement_seed_at(inner: &Inner, lane_id: &str, slot: usize) -> Option<LaneSeed> {
    let (template, start) = template_for_lane(&inner.options, lane_id)?;
    let offset = slot.checked_sub(start)?;
    Some(template.seed(offset))
}

fn replacement_seed_for_placeholder(inner: &Inner, slot: usize, old_id: &str) -> LaneSeed {
    replacement_seed_at(inner, old_id, slot)
        .or_else(|| {
            inner
                .options
                .template
                .as_ref()
                .map(|template| template.seed(slot))
        })
        .unwrap_or_else(|| LaneSeed::managed(format!("reserved-{slot}"), "", ""))
}

fn allocate_replacement_locked(
    inner: &Inner,
    old_lane_id: &str,
) -> Result<(usize, LaneSeed), PoolError> {
    let (template, start) = template_for_lane(&inner.options, old_lane_id).ok_or_else(|| {
        PoolError::new(
            PoolErrorKind::Busy,
            "no lane template: cannot allocate a replacement port pair",
        )
    })?;
    let port_cap = 65_535usize
        .saturating_sub(template.base_socks as usize)
        .min(65_535usize.saturating_sub(template.base_http as usize))
        .saturating_add(1);
    let slot_cap = MAX_POOL_LANES.min(start.saturating_add(port_cap));
    let want = inner
        .lanes
        .len()
        .saturating_add(inner.options.replacement_slots.max(1));
    let limit_exclusive = want.min(slot_cap);
    let mut candidates: Vec<usize> = inner
        .lanes
        .iter()
        .filter(|lane| {
            lane.slot >= start && lane.retired && lane.id.starts_with(&template.id_prefix)
        })
        .map(|lane| lane.slot)
        .collect();
    if inner.lanes.len() < limit_exclusive {
        candidates.extend(inner.lanes.len()..limit_exclusive);
    }
    // Ports come from a unique template offset, not the vector slot: with
    // 193 managed lanes the first replacement slot is after 349 statics, and
    // slot-derived offsets collided with the initial HTTP port block.
    let prefix = template.id_prefix.as_str();
    let mut next_offset = inner
        .lanes
        .iter()
        .filter_map(|lane| lane.id.strip_prefix(prefix))
        .filter_map(|suffix| suffix.parse::<usize>().ok())
        .max()
        .map(|value| value.saturating_add(1))
        .unwrap_or(0);
    for slot in candidates {
        if slot >= slot_cap || slot < start {
            continue;
        }
        let seed = template.seed(next_offset);
        next_offset = next_offset.saturating_add(1);
        if listener_pair_free(&seed.socks, &seed.http) {
            return Ok((slot, seed));
        }
    }
    Err(PoolError::new(
        PoolErrorKind::Busy,
        format!(
            "no free port pair for a replacement lane (slots used {}/{slot_cap})",
            inner.lanes.len()
        ),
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
        let dir =
            std::env::temp_dir().join(format!("rr-pool-{label}-{}-{nanos}", std::process::id()));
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
        let reloaded =
            PoolManager::with_state_path(pool_options(2), Arc::new(MockDriver::new()), Some(path));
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
    fn preferred_acquire_spreads_across_the_whole_proven_set() {
        let manager = mock_manager(12);
        let preferred: Vec<String> = (0..12).map(|i| format!("lane-{i}")).collect();
        let mut groups = HashSet::new();
        let mut ids = HashSet::new();
        for _ in 0..12 {
            let lease = manager
                .acquire_leases_preferred(1, 60, None, None, &preferred, &[])
                .unwrap()
                .remove(0);
            assert!(
                preferred.contains(&lease.backend_id),
                "lease escaped the proven set: {lease:?}"
            );
            ids.insert(lease.backend_id.clone());
            groups.insert(group64(&lease.public_ip).unwrap());
        }
        assert_eq!(
            ids.len(),
            12,
            "preferred acquire must not pin traffic to a few lanes: {ids:?}"
        );
        assert_eq!(groups.len(), 12);
    }

    #[test]
    fn probe_recency_does_not_pin_traffic_to_one_lane() {
        let manager = mock_manager(3);
        {
            let mut inner = lock(&manager.inner);
            let base = now_ms();
            for lane in &mut inner.lanes {
                lane.score = 1.0;
                lane.last_lease_ms = None;
                lane.requests = 0;
            }
            // Lane 0 was probed most recently; the others are progressively
            // older. Probe order must not decide who serves the next turns.
            inner.lanes[0].last_ok_ms = Some(base);
            inner.lanes[1].last_ok_ms = Some(base - 60_000);
            inner.lanes[2].last_ok_ms = Some(base - 120_000);
        }
        let mut picks: HashMap<String, usize> = HashMap::new();
        for _ in 0..9 {
            let lease = manager.acquire().unwrap();
            *picks.entry(lease.id).or_default() += 1;
        }
        for id in ["lane-0", "lane-1", "lane-2"] {
            let count = picks.get(id).copied().unwrap_or(0);
            assert!(
                count >= 2,
                "lane {id} starved despite being available: {picks:?}"
            );
        }
    }

    #[test]
    fn release_unknown_is_an_error() {
        let manager = mock_manager(2);
        assert!(manager.release("lane-0").is_ok());
        let err = manager.release("nope").unwrap_err();
        assert_eq!(err.kind, PoolErrorKind::UnknownLease);
    }

    #[test]
    fn acquire_skips_a_lane_that_is_being_redrawn() {
        let manager = mock_manager(2);
        lock(&manager.inner).redrawing.insert("lane-0".into());
        for _ in 0..6 {
            assert_eq!(manager.acquire().unwrap().id, "lane-1");
        }
        let batch = manager.acquire_leases(2, 30, None, None).unwrap();
        assert!(batch.iter().all(|lease| lease.backend_id != "lane-0"));
    }

    #[test]
    fn restart_is_refused_while_a_lane_has_a_live_lease_or_redraw() {
        let manager = mock_manager(2);
        let leases = manager.acquire_leases(1, 30, None, None).unwrap();
        let lease = &leases[0];
        let slot = {
            let inner = lock(&manager.inner);
            inner
                .lanes
                .iter()
                .position(|lane| lane.id == lease.backend_id)
                .expect("leased lane must exist")
        };
        assert!(
            manager.prepare_restart(slot, false, false, false).is_none(),
            "a lane with a live lease must not be restarted"
        );
        manager
            .release_leases(std::slice::from_ref(&lease.lease_id))
            .unwrap();
        lock(&manager.inner)
            .redrawing
            .insert(lease.backend_id.clone());
        assert!(
            manager.prepare_restart(slot, false, false, false).is_none(),
            "a lane already redrawing must not be restarted twice"
        );
        lock(&manager.inner).redrawing.remove(&lease.backend_id);
        assert!(
            manager.prepare_restart(slot, false, false, false).is_some(),
            "an idle lane may be restarted"
        );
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
    fn gate_refusal_is_not_a_pool_withholding_verdict() {
        let manager = mock_manager(2);
        manager.mark_gate_refused("lane-0").unwrap();
        let lane = manager.lane("lane-0").unwrap();
        assert_eq!(lane.gate_status, 0, "pool must not hold a gate refusal");
        manager.mark_gate_ok("lane-0", "").unwrap();
        assert_eq!(manager.lane("lane-0").unwrap().gate_status, 0);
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
            again
                .iter()
                .map(|l| l.backend_id.clone())
                .collect::<Vec<_>>()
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
    fn background_health_tick_returns_before_slow_restart_finishes() {
        let driver = Arc::new(SlowDriver::new(Duration::from_millis(400)));
        let manager = PoolManager::new(pool_options(1), driver);
        manager.start();
        {
            let mut inner = lock(&manager.inner);
            let lane = &mut inner.lanes[0];
            lane.state = LaneState::Dead;
            lane.fails = 1;
            lane.next_try_ms = Some(0);
        }
        let started = Instant::now();
        manager.health_tick_background();
        assert!(
            started.elapsed() < Duration::from_millis(250),
            "health_tick_background waited {:?} for the slow restart",
            started.elapsed()
        );
        let deadline = Instant::now() + Duration::from_secs(3);
        while manager.health().up != 1 {
            assert!(
                Instant::now() < deadline,
                "background restart did not bring the lane up"
            );
            std::thread::sleep(Duration::from_millis(25));
        }
        assert_eq!(manager.lane("lane-0").unwrap().state, LaneState::Up);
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
        assert_ne!(
            after_redraw, kept,
            "a redraw must move to a fresh identity /64, not keep the burned account"
        );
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
    fn concurrent_replacements_reserve_replacement_slots_before_start() {
        let mut options = pool_options(2);
        options.replacement_slots = 1;
        let driver = Arc::new(SlowDriver::new(Duration::from_millis(300)));
        let manager = PoolManager::new(options, driver);
        manager.start();
        let leases: Vec<Lease> = (0..2)
            .map(|_| manager.acquire_leases(1, 60, None, None).unwrap().remove(0))
            .collect();
        assert_ne!(
            leases[0].backend_id, leases[1].backend_id,
            "two acquires must land on different lanes"
        );
        let a = Arc::clone(&manager);
        let b = Arc::clone(&manager);
        let id_a = leases[0].backend_id.clone();
        let id_b = leases[1].backend_id.clone();
        let ta = std::thread::spawn(move || {
            a.redraw(RedrawSelector {
                id: Some(id_a),
                ..Default::default()
            })
        });
        let tb = std::thread::spawn(move || {
            b.redraw(RedrawSelector {
                id: Some(id_b),
                ..Default::default()
            })
        });
        let ra = ta.join().unwrap();
        let rb = tb.join().unwrap();
        let outcomes = [ra, rb];
        assert_eq!(
            outcomes.iter().filter(|r| r.is_ok()).count(),
            1,
            "exactly one replacement must fit the reserved slot: {outcomes:?}"
        );
        let busy = outcomes
            .iter()
            .find_map(|r| r.as_ref().err())
            .expect("second redraw must be refused");
        assert_eq!(busy.kind, PoolErrorKind::Busy, "{busy}");
        assert!(
            busy.message.contains("replacement slots exhausted"),
            "{busy}"
        );
        let inner = lock(&manager.inner);
        assert_eq!(
            inner.replacement_reservations, 0,
            "finished replacement must release its reservation"
        );
    }

    #[test]
    fn draining_and_retired_lanes_never_participate_in_rotation_or_front_holds() {
        let manager = mock_manager(2);
        let lease = manager.acquire_leases(1, 60, None, None).unwrap().remove(0);
        let old_id = lease.backend_id.clone();
        let old_hold = manager
            .front_hold(&old_id)
            .expect("a serving lane must accept a proxy-front hold");
        let result = manager
            .redraw(RedrawSelector {
                id: Some(old_id.clone()),
                ..Default::default()
            })
            .unwrap();
        assert!(result.replacement);
        assert!(
            manager.front_hold(&old_id).is_none(),
            "a draining lane must refuse a new proxy-front hold"
        );
        let replacement_hold = manager
            .front_hold(&result.id)
            .expect("the replacement serving lane must accept a proxy-front hold");
        manager.rotate(2).unwrap();
        {
            let inner = lock(&manager.inner);
            let old = inner.lanes.iter().find(|lane| lane.id == old_id).unwrap();
            assert!(old.draining, "rotate must not restart a draining lane");
            assert!(!old.retired);
        }
        // A late mark_ok on the replaced lane must not clear its draining flag.
        manager
            .mark_ok(
                &old_id,
                ProbeInfo {
                    public_ip: Some("2a09:bac:dead::1".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        {
            let inner = lock(&manager.inner);
            let old = inner.lanes.iter().find(|lane| lane.id == old_id).unwrap();
            assert!(old.draining, "late 200 resurrected the draining lane");
            assert_eq!(old.state, LaneState::Up);
        }
        // While the replacement front hold exists, releasing the old lease
        // must not stop the old lane's runtime.
        manager
            .release_leases(std::slice::from_ref(&lease.lease_id))
            .unwrap();
        {
            let mut inner = lock(&manager.inner);
            for lane in &mut inner.lanes {
                if lane.id == old_id {
                    lane.drain_deadline_ms = Some(now_ms() - 1);
                }
            }
        }
        manager.health_tick();
        {
            let inner = lock(&manager.inner);
            let old = inner.lanes.iter().find(|lane| lane.id == old_id).unwrap();
            assert!(
                !old.retired,
                "a lane with an active front hold must not be retired"
            );
        }
        manager.front_unhold(old_hold);
        manager.front_unhold(replacement_hold);
        manager.health_tick();
        assert!(
            manager
                .snapshot()
                .lanes
                .iter()
                .all(|lane| lane.id != old_id),
            "old lane retires once the front hold is gone"
        );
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

    #[test]
    fn mark_ok_resets_gate_status_after_any_mark() {
        let manager = mock_manager(1);
        manager.mark_gate_ok("lane-0", "").unwrap();
        assert_eq!(manager.lane("lane-0").unwrap().gate_status, 0);
    }

    #[test]
    fn static_dead_lane_is_probed_in_place_without_a_managed_runtime() {
        struct StaticProbeDriver {
            calls: AtomicUsize,
            fail: AtomicBool,
        }
        impl LaneDriver for StaticProbeDriver {
            fn name(&self) -> &'static str {
                "static-probe"
            }
            fn start(&self, _lane: &LaneRuntime) -> Result<ProbeInfo, String> {
                Err("start should not be used for static recovery".into())
            }
            fn probe(&self, _lane: &LaneRuntime) -> Result<ProbeInfo, String> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                if self.fail.load(Ordering::SeqCst) {
                    return Err("front down".into());
                }
                Ok(ProbeInfo {
                    public_ip: Some("2a09:bac:aa:bb::1".into()),
                    colo: Some("MOCK".into()),
                    country: None,
                    endpoint: None,
                })
            }
            fn lane_running(&self, _slot: usize) -> bool {
                false
            }
        }
        let driver = Arc::new(StaticProbeDriver {
            calls: AtomicUsize::new(0),
            fail: AtomicBool::new(false),
        });
        let options = PoolOptions {
            enabled: true,
            size: 1,
            rotate_stagger_ms: 0,
            seeds: vec![LaneSeed::static_lane(
                "static-0",
                "127.0.0.1:1",
                "127.0.0.1:1",
                None,
                None,
            )],
            ..PoolOptions::default()
        };
        let manager = PoolManager::new(options, driver.clone());
        manager.start();
        assert_eq!(manager.lane("static-0").unwrap().state, LaneState::Dead);
        assert_eq!(driver.calls.load(Ordering::SeqCst), 0);

        {
            let mut inner = lock(&manager.inner);
            inner.lanes[0].next_try_ms = Some(0);
        }
        manager.health_tick();
        assert_eq!(driver.calls.load(Ordering::SeqCst), 1);
        assert_eq!(manager.lane("static-0").unwrap().state, LaneState::Up);

        // The recovered static lane must stay Up even though the driver has
        // no in-process runtime for its slot.
        manager.health_tick();
        assert_eq!(manager.lane("static-0").unwrap().state, LaneState::Up);
        assert_eq!(driver.calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn redraw_expires_a_stale_starting_marker_instead_of_returning_409() {
        let driver = Arc::new(LifecycleDriver::new());
        let manager = lifecycle_manager(1, driver.clone());
        {
            let mut inner = lock(&manager.inner);
            inner.lanes[0].state = LaneState::Starting;
            inner.lanes[0].generation = 7;
            inner
                .starting
                .insert("lane-0".into(), (7, now_ms() - 120_000));
        }
        let res = manager
            .redraw(RedrawSelector {
                slot: Some(0),
                ..Default::default()
            })
            .expect("stale start marker must be expired so redraw can proceed");
        assert_eq!(res.state, "up");
        assert!(lock(&manager.inner).starting.is_empty());
    }

    #[test]
    fn stale_starting_marker_expires_and_the_lane_is_retried() {
        let driver = Arc::new(LifecycleDriver::new());
        let manager = lifecycle_manager(1, driver.clone());
        {
            let mut inner = lock(&manager.inner);
            inner.lanes[0].state = LaneState::Starting;
            inner.lanes[0].generation = 5;
            inner
                .starting
                .insert("lane-0".into(), (5, now_ms() - 120_000));
        }
        driver.events.lock().unwrap().clear();
        manager.health_tick();
        assert_eq!(manager.lane("lane-0").unwrap().state, LaneState::Up);
        assert!(lock(&manager.inner).starting.is_empty());
        assert!(driver
            .events()
            .iter()
            .any(|event| event.starts_with("start:0")));
    }

    #[test]
    fn duplicate_prune_skips_redrawing_and_does_not_burn_an_unclaimed_try() {
        struct SameGroupDriver {
            starts: AtomicUsize,
        }
        impl LaneDriver for SameGroupDriver {
            fn name(&self) -> &'static str {
                "same-group"
            }
            fn start(&self, _lane: &LaneRuntime) -> Result<ProbeInfo, String> {
                self.starts.fetch_add(1, Ordering::SeqCst);
                Ok(ProbeInfo {
                    public_ip: Some("2a09:bac:12:34::9".into()),
                    colo: Some("MOCK".into()),
                    country: None,
                    endpoint: None,
                })
            }
            fn probe(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
                self.start(lane)
            }
        }
        let driver = Arc::new(SameGroupDriver {
            starts: AtomicUsize::new(0),
        });
        let options = PoolOptions {
            enabled: true,
            size: 2,
            template: Some(LaneTemplate {
                id_prefix: "lane-".into(),
                base_socks: 28000,
                base_http: 28050,
            }),
            ..PoolOptions::default()
        };
        let manager = PoolManager::new(options, driver.clone());
        manager.start();
        let initial = driver.starts.load(Ordering::SeqCst);
        lock(&manager.inner).redrawing.insert("lane-1".into());
        manager.health_tick();
        assert_eq!(
            driver.starts.load(Ordering::SeqCst),
            initial,
            "a lane with a redraw in flight was restarted by duplicate pruning"
        );
        let inner = lock(&manager.inner);
        assert_eq!(inner.lanes[1].dup_tries, 0);
        assert_eq!(inner.lanes[1].state, LaneState::Up);
        drop(inner);

        lock(&manager.inner).redrawing.remove("lane-1");
        manager.health_tick();
        assert_eq!(driver.starts.load(Ordering::SeqCst), initial + 1);
        assert_eq!(lock(&manager.inner).lanes[1].dup_tries, 1);
    }

    #[test]
    fn apply_ok_resets_dup_tries_once_the_lane_has_a_unique_group() {
        // MockDriver mints a fresh /64 per start, so the restarted lane lands
        // on a group no other lane shares.
        let manager = mock_manager(2);
        {
            let mut inner = lock(&manager.inner);
            let lane = &mut inner.lanes[0];
            lane.state = LaneState::Dead;
            lane.fails = 2;
            lane.next_try_ms = Some(0);
            lane.dup_tries = 2;
        }
        manager.health_tick();
        assert_eq!(manager.lane("lane-0").unwrap().state, LaneState::Up);
        assert_eq!(lock(&manager.inner).lanes[0].dup_tries, 0);
    }

    #[test]
    fn resize_counts_only_primary_template_lanes_and_preserves_masque_extras() {
        let dir = test_scratch("masque-resize");
        let state_path = dir.join("state.json");
        let options = PoolOptions {
            enabled: true,
            size: 3,
            rotate_stagger_ms: 0,
            accounts: (0..8).map(|i| format!("acct-{i}")).collect(),
            template: Some(LaneTemplate {
                id_prefix: "lane-".into(),
                base_socks: 28000,
                base_http: 28050,
            }),
            extra_managed_seeds: vec![
                LaneSeed::managed("masque-0", "127.0.0.1:29100", "127.0.0.1:29150"),
                LaneSeed::managed("masque-1", "127.0.0.1:29101", "127.0.0.1:29151"),
            ],
            extra_template: Some((
                3,
                LaneTemplate {
                    id_prefix: "masque-".into(),
                    base_socks: 29100,
                    base_http: 29150,
                },
            )),
            ..PoolOptions::default()
        };
        let manager = PoolManager::with_state_path(
            options,
            Arc::new(MockDriver::new()),
            Some(state_path.clone()),
        );
        manager.start();
        assert_eq!(manager.status().size, 3);
        assert_eq!(manager.stats().total, 5);
        let snapshot_ids = || -> HashSet<String> {
            manager
                .snapshot()
                .lanes
                .iter()
                .map(|lane| lane.id.clone())
                .collect()
        };
        assert!(snapshot_ids().contains("masque-0"));
        assert!(snapshot_ids().contains("masque-1"));

        assert_eq!(manager.set_size(5).unwrap(), 5);
        let deadline = Instant::now() + Duration::from_secs(5);
        while manager.stats().up < 7 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(manager.stats().up, 7);
        assert_eq!(manager.status().size, 5);
        assert_eq!(manager.stats().total, 7);
        let ids = snapshot_ids();
        assert!(ids.contains("lane-3") && ids.contains("lane-4"));
        assert!(ids.contains("masque-0") && ids.contains("masque-1"));
        let saved: Value = serde_json::from_slice(&std::fs::read(&state_path).unwrap()).unwrap();
        assert_eq!(saved["pool_size"], 5);
        assert_eq!(saved["pool"]["size"], 5);

        assert_eq!(manager.set_size(2).unwrap(), 2);
        assert_eq!(manager.status().size, 2);
        assert_eq!(manager.stats().total, 4);
        let ids = snapshot_ids();
        assert_eq!(
            ids,
            ["lane-0", "lane-1", "masque-0", "masque-1"]
                .into_iter()
                .map(String::from)
                .collect::<HashSet<_>>()
        );
        let saved: Value = serde_json::from_slice(&std::fs::read(&state_path).unwrap()).unwrap();
        assert_eq!(saved["pool_size"], 2);
        assert_eq!(saved["pool"]["size"], 2);

        assert_eq!(manager.set_size(1).unwrap(), 1);
        let ids = snapshot_ids();
        assert_eq!(ids.len(), 3);
        assert!(ids.contains("masque-0") && ids.contains("masque-1"));
        let _ = std::fs::remove_dir_all(dir);
    }
}
