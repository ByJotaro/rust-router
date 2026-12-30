//! In-process MASQUE lane driver.
//!
//! One wrouter process carries both the WARP lanes (`WarpPoolDriver`) and
//! these native MASQUE lanes. Each MASQUE lane terminates Cloudflare's
//! CONNECT-IP tunnel through a mihomo-style Shadowsocks/Trojan/VLESS upstream
//! path, so no mihomo process or per-line listeners are needed.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use rr_pool::driver::{LaneDriver, LaneRuntime, ProbeInfo};
use rr_warp::fleet::{parse_mihomo_fleet, FleetLane};
use rr_warp::masque_accounts::MasqueAccount;
use rr_warp::masque_lane::{MasqueLane, MasqueLaneConfig, MasqueProbe};

struct Entry {
    lane: Arc<Mutex<MasqueLane>>,
    /// Lock-free probe handle: a 15 s network probe never holds `lane`, so
    /// stop/redraw take the mutex immediately.
    probe: MasqueProbe,
    profile: String,
    /// Binding token compared by in-flight probes before they touch the book.
    generation: u64,
}

/// Profiles reserved/bound to lanes and the egress /64 group each bound
/// slot landed on. One mutex makes "is this profile free" plus the group
/// check/insert atomic: previously two concurrent starts could pick the
/// same profile, or both pass the duplicate-group check before either
/// recorded its group.
#[derive(Default)]
struct ProfileBook {
    /// Profile names currently reserved by a starting lane or bound to a
    /// live lane, so two pool slots never share one WARP identity.
    in_use: HashSet<String>,
    /// Egress /64 group per live slot. Two lanes on one group spend one
    /// quota unit; a start that lands on an already-bound group is retried
    /// on the next spare profile.
    groups: HashMap<usize, String>,
    /// Current binding generation per slot. A probe captures it together
    /// with the lane and may only refresh `groups` while it still matches.
    active: HashMap<usize, u64>,
    /// Last profile bound to each slot, kept across stop/redraw so an
    /// `avoid_account` replacement does not hand back the old profile when
    /// it is the only free candidate.
    last: HashMap<usize, String>,
}

impl ProfileBook {
    fn bind(&mut self, slot: usize, profile: &str, generation: u64, group: Option<&str>) {
        self.in_use.insert(profile.to_string());
        self.last.insert(slot, profile.to_string());
        self.active.insert(slot, generation);
        if let Some(group) = group.filter(|group| !group.is_empty()) {
            self.groups.insert(slot, group.to_string());
        }
    }

    fn release_bound(&mut self, slot: usize, profile: &str, generation: u64) {
        if self.active.get(&slot).copied() != Some(generation) {
            return;
        }
        self.active.remove(&slot);
        self.groups.remove(&slot);
        self.in_use.remove(profile);
    }

    fn record_probe_group(&mut self, slot: usize, generation: u64, group: &str) {
        if self.active.get(&slot).copied() == Some(generation) && !group.is_empty() {
            self.groups.insert(slot, group.to_string());
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

/// Per-profile outcome history. Persisted so a restart cannot hand back the
/// same dead upstream or the same 429-heavy egress while fresh profiles exist.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct ProfileStat {
    uses: u64,
    ok: u64,
    gate_429: u64,
    dead: u64,
    consecutive_fail: u32,
    dead_until_ms: u64,
    last_used_ms: u64,
    /// Last egress /64 this profile produced. Used to skip a profile whose
    /// group is already bound by another lane before paying a handshake.
    #[serde(default)]
    last_group: String,
}

pub struct MasqueDriver {
    rt: tokio::runtime::Runtime,
    fleet: RwLock<Vec<FleetLane>>,
    /// Existing MASQUE accounts cycled on every start attempt. Empty keeps
    /// the single identity embedded in the fleet YAML.
    accounts: Vec<MasqueAccount>,
    /// Index of the next account in the cyclic list.
    account_cursor: AtomicUsize,
    /// Optional parser output (`mihomo-masque-fleet.candidates.yaml`) hot-loaded
    /// as extra spare profiles without restarting wrouter.
    refresh_path: RwLock<Option<PathBuf>>,
    refresh_mtime: Mutex<Option<SystemTime>>,
    last_refresh_check_ms: AtomicU64,
    stats: Mutex<HashMap<String, ProfileStat>>,
    stats_path: Mutex<Option<PathBuf>>,
    stats_last_save_ms: AtomicU64,
    stats_save_lock: Mutex<()>,
    lanes: Mutex<HashMap<usize, Entry>>,
    book: Mutex<ProfileBook>,
    next_generation: AtomicU64,
    /// Next profile index to try on a redraw/rotate.
    cursor: Mutex<HashMap<usize, usize>>,
    mtu: usize,
    tcp_buffer: usize,
    max_connections: usize,
    handshake_timeout: Duration,
    dial_timeout: Duration,
    probe_timeout: Duration,
    require_ipv6: bool,
    bind_attempts: u32,
    bind_retry_delay: Duration,
}

impl MasqueDriver {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        fleet: Vec<FleetLane>,
        mtu: usize,
        tcp_buffer: usize,
        max_connections: usize,
        handshake_timeout: Duration,
        dial_timeout: Duration,
        probe_timeout: Duration,
        require_ipv6: bool,
        bind_attempts: u32,
        bind_retry_delay: Duration,
    ) -> Result<Self, String> {
        if fleet.is_empty() {
            return Err("masque driver: fleet has no supported lanes".into());
        }
        let worker_threads = std::env::var("RR_MASQUE_WORKER_THREADS")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|value| *value > 0)
            .unwrap_or_else(|| {
                std::thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(4)
                    .clamp(4, 8)
            });
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(worker_threads)
            .enable_all()
            .build()
            .map_err(|e| format!("masque runtime: {e}"))?;
        Ok(Self {
            rt,
            fleet: RwLock::new(fleet),
            accounts: Vec::new(),
            account_cursor: AtomicUsize::new(0),
            refresh_path: RwLock::new(None),
            refresh_mtime: Mutex::new(None),
            last_refresh_check_ms: AtomicU64::new(0),
            stats: Mutex::new(HashMap::new()),
            stats_path: Mutex::new(None),
            stats_last_save_ms: AtomicU64::new(0),
            stats_save_lock: Mutex::new(()),
            lanes: Mutex::new(HashMap::new()),
            book: Mutex::new(ProfileBook::default()),
            next_generation: AtomicU64::new(1),
            cursor: Mutex::new(HashMap::new()),
            mtu,
            tcp_buffer,
            max_connections,
            handshake_timeout,
            dial_timeout,
            probe_timeout,
            require_ipv6,
            bind_attempts,
            bind_retry_delay,
        })
    }

    fn lane_key(lane: &LaneRuntime) -> usize {
        lane.slot
    }

    pub fn set_refresh_file(&mut self, path: PathBuf) {
        if let Ok(mut slot) = self.refresh_path.write() {
            *slot = Some(path);
        }
    }

    /// Use existing account identities in cyclic order. No account is
    /// registered, modified, or excluded; each start attempt advances one
    /// slot in the loaded list and wraps around at the end.
    pub fn set_accounts(&mut self, accounts: Vec<MasqueAccount>) {
        self.accounts = accounts;
        self.account_cursor.store(0, Ordering::Relaxed);
    }

    /// Overlay the next existing account onto a profile config. Returns the
    /// account name for logs, or `None` when the YAML identity stays in use.
    fn next_account(&self, masque: &mut rr_warp::masque::MasqueConfig) -> Option<String> {
        let len = self.accounts.len();
        if len == 0 {
            return None;
        }
        let index = self.account_cursor.fetch_add(1, Ordering::Relaxed) % len;
        let account = &self.accounts[index];
        account.apply_to(masque);
        Some(account.name.clone())
    }

    pub fn set_stats_path(&mut self, path: PathBuf) {
        if let Ok(raw) = fs::read(&path) {
            if let Ok(mut loaded) = serde_json::from_slice::<HashMap<String, ProfileStat>>(&raw) {
                let revive_at = now_ms().saturating_add(30 * 60_000);
                for stat in loaded.values_mut() {
                    // Older builds persisted transient failures as u64::MAX,
                    // permanently excluding healthy profiles. Give them one
                    // finite retry window instead of carrying the poison
                    // forward across restarts.
                    if stat.dead_until_ms == u64::MAX {
                        stat.dead_until_ms = revive_at;
                    }
                }
                tracing::info!(
                    path = %path.display(),
                    profiles = loaded.len(),
                    "masque profile stats loaded"
                );
                *self.stats.lock().unwrap_or_else(|p| p.into_inner()) = loaded;
            }
        }
        *self.stats_path.lock().unwrap_or_else(|p| p.into_inner()) = Some(path);
    }

    /// Persist profile stats at most once per second. Every start used to
    /// clone and rewrite the whole 700-profile map (~94 KB); under a redraw
    /// storm that wrote gigabytes and interleaved truncate/write from several
    /// worker threads. A temp file plus rename keeps readers on a whole file.
    fn save_stats(&self) {
        let Some(path) = self
            .stats_path
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        else {
            return;
        };
        let now = now_ms();
        if now.saturating_sub(self.stats_last_save_ms.load(Ordering::Relaxed)) < 1_000 {
            return;
        }
        let _guard = self
            .stats_save_lock
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let now = now_ms();
        if now.saturating_sub(self.stats_last_save_ms.load(Ordering::Relaxed)) < 1_000 {
            return;
        }
        self.stats_last_save_ms.store(now, Ordering::Relaxed);
        let snapshot = self.stats.lock().unwrap_or_else(|p| p.into_inner()).clone();
        if let Ok(json) = serde_json::to_vec(&snapshot) {
            if let Some(parent) = path.parent() {
                let _ = fs::create_dir_all(parent);
            }
            let tmp = path.with_extension(format!("json.tmp.{}", std::process::id()));
            if let Err(err) = fs::write(&tmp, json) {
                tracing::warn!(path = %tmp.display(), error = %err, "masque stats write failed");
                return;
            }
            if let Err(err) = fs::rename(&tmp, &path) {
                tracing::warn!(path = %path.display(), error = %err, "masque stats rename failed");
                let _ = fs::remove_file(&tmp);
            }
        }
    }

    fn record_start_attempt(&self, profile: &str) {
        let mut stats = self.stats.lock().unwrap_or_else(|p| p.into_inner());
        let entry = stats.entry(profile.to_string()).or_default();
        entry.uses = entry.uses.saturating_add(1);
        entry.last_used_ms = now_ms();
    }

    fn record_start_ok(&self, profile: &str, group: &str) {
        {
            let mut stats = self.stats.lock().unwrap_or_else(|p| p.into_inner());
            let entry = stats.entry(profile.to_string()).or_default();
            entry.ok = entry.ok.saturating_add(1);
            entry.consecutive_fail = 0;
            entry.dead_until_ms = 0;
            if !group.is_empty() {
                entry.last_group = group.to_string();
            }
        }
        self.save_stats();
    }

    fn record_known_group(&self, profile: &str, group: &str) {
        if group.is_empty() {
            return;
        }
        {
            let mut stats = self.stats.lock().unwrap_or_else(|p| p.into_inner());
            stats.entry(profile.to_string()).or_default().last_group = group.to_string();
        }
        self.save_stats();
    }

    fn record_start_failed(&self, profile: &str) {
        {
            let mut stats = self.stats.lock().unwrap_or_else(|p| p.into_inner());
            let entry = stats.entry(profile.to_string()).or_default();
            entry.dead = entry.dead.saturating_add(1);
            entry.consecutive_fail = entry.consecutive_fail.saturating_add(1);
            let now = now_ms();
            if entry.consecutive_fail >= 3 {
                // A stretch of failed starts is usually upstream contention or
                // an exhausted shared budget, not a permanently dead profile.
                // Keep it out of rotation for 30 minutes, then allow a retry.
                entry.dead_until_ms = now.saturating_add(30 * 60_000);
            } else {
                let exp = entry.consecutive_fail.min(6) as u64;
                let backoff_ms = 30_000u64.saturating_mul(1u64 << exp.saturating_sub(1));
                entry.dead_until_ms = now.saturating_add(backoff_ms.min(30 * 60_000));
            }
        }
        self.save_stats();
    }

    /// Reload parser candidates when the candidate file changes. Called on
    /// lane selection with a small (3 s) mtime-check debounce, never on the
    /// request hot path itself.
    fn refresh_fleet_if_due(&self) {
        let now = now_ms();
        let last = self.last_refresh_check_ms.load(Ordering::Relaxed);
        if now.saturating_sub(last) < 3_000 {
            return;
        }
        self.last_refresh_check_ms.store(now, Ordering::Relaxed);
        let path = match self
            .refresh_path
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        {
            Some(path) => path,
            None => return,
        };
        let mtime = match fs::metadata(&path).and_then(|meta| meta.modified()) {
            Ok(mtime) => mtime,
            Err(_) => return,
        };
        {
            let cached = self.refresh_mtime.lock().unwrap_or_else(|p| p.into_inner());
            if *cached == Some(mtime) {
                return;
            }
        }
        let body = match fs::read_to_string(&path) {
            Ok(body) => body,
            Err(err) => {
                tracing::warn!(path = %path.display(), error = %err, "masque refresh file read failed");
                return;
            }
        };
        let parsed = match parse_mihomo_fleet(&body) {
            Ok(parsed) => parsed,
            Err(err) => {
                tracing::warn!(path = %path.display(), error = %err, "masque refresh file parse failed");
                return;
            }
        };
        let mut known: HashSet<String> = self
            .fleet
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .map(|lane| lane.name.clone())
            .collect();
        let mut fleet = self.fleet.write().unwrap_or_else(|p| p.into_inner());
        let mut added = 0usize;
        for lane in parsed.lanes {
            if known.insert(lane.name.clone()) {
                fleet.push(lane);
                added += 1;
            }
        }
        *self.refresh_mtime.lock().unwrap_or_else(|p| p.into_inner()) = Some(mtime);
        if added > 0 {
            tracing::info!(
                path = %path.display(),
                added,
                total = fleet.len(),
                "masque refresh candidates loaded"
            );
        }
    }

    /// Pick and reserve the fleet profile for this slot under the book lock.
    /// Fresh profiles are preferred, then profiles with the lowest usage and
    /// lowest share of 429/dead outcomes. Profiles in failure cooldown are
    /// skipped; an avoid-account redraw never hands back the old profile.
    /// The reservation is released by [`Self::release_profile`] on start
    /// failure or by stop/redraw bookkeeping.
    fn pick_profile(&self, lane: &LaneRuntime, rejected: &HashSet<usize>) -> Option<usize> {
        self.refresh_fleet_if_due();
        let mut book = self
            .book
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let fleet = self.fleet.read().unwrap_or_else(|p| p.into_inner());
        let len = fleet.len();
        if len == 0 {
            return None;
        }
        let natural = lane
            .id
            .strip_prefix("masque-")
            .and_then(|raw| raw.parse::<usize>().ok())
            .filter(|idx| *idx < len)
            .unwrap_or(lane.slot % len);
        let start = if lane.avoid_account {
            self.cursor
                .lock()
                .ok()
                .map(|mut cursor| {
                    let next = cursor
                        .get(&lane.slot)
                        .copied()
                        .unwrap_or_else(|| natural.saturating_add(1));
                    let idx = next % len;
                    cursor.insert(lane.slot, idx.saturating_add(1));
                    idx
                })
                .unwrap_or_else(|| natural.saturating_add(1) % len)
        } else {
            natural
        };
        let avoid_profile = if lane.avoid_account {
            book.last.get(&Self::lane_key(lane)).cloned()
        } else {
            None
        };
        let bound_groups: HashSet<String> = book
            .groups
            .values()
            .filter(|group| !group.is_empty())
            .cloned()
            .collect();
        let stats = self.stats.lock().unwrap_or_else(|p| p.into_inner());
        let now = now_ms();
        let mut best_live: Option<(usize, f64)> = None;
        for offset in 0..len {
            let idx = (start + offset) % len;
            let name = &fleet[idx].name;
            if book.in_use.contains(name)
                || rejected.contains(&idx)
                || avoid_profile.as_deref() == Some(name.as_str())
            {
                continue;
            }
            let stat = stats.get(name).cloned().unwrap_or_default();
            if stat.dead_until_ms > now {
                continue;
            }
            if !stat.last_group.is_empty() && bound_groups.contains(&stat.last_group) {
                continue;
            }
            let score = if stat.uses == 0 {
                0.0
            } else {
                let bad_rate = (stat.gate_429 + stat.dead) as f64 / stat.uses as f64;
                stat.uses as f64 + bad_rate * 40.0
            };
            if best_live
                .as_ref()
                .is_none_or(|(_, best_score)| score + 1e-9 < *best_score)
            {
                best_live = Some((idx, score));
            }
        }
        let picked = best_live.map(|(idx, _)| idx);
        if let Some(idx) = picked {
            let name = fleet[idx].name.clone();
            book.in_use.insert(name);
            if lane.avoid_account {
                if let Ok(mut cursor) = self.cursor.lock() {
                    cursor.insert(lane.slot, (idx + 1) % len);
                }
            }
            Some(idx)
        } else {
            None
        }
    }

    fn release_profile(&self, name: &str) {
        self.book
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .in_use
            .remove(name);
    }

    fn block_on<F: Future>(&self, fut: F) -> F::Output {
        if tokio::runtime::Handle::try_current().is_ok() {
            // Pool callbacks run on the wrouter Tokio workers; entering a
            // second runtime from inside one panics without block_in_place.
            tokio::task::block_in_place(|| self.rt.block_on(fut))
        } else {
            self.rt.block_on(fut)
        }
    }

    fn parse_addr(value: &str, what: &str) -> Result<SocketAddr, String> {
        value
            .trim()
            .parse()
            .map_err(|err| format!("{what} address {value:?}: {err}"))
    }

    fn start_inner(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
        let socks = Self::parse_addr(&lane.socks, "lane SOCKS")?;
        let http = Self::parse_addr(
            lane.proxy.strip_prefix("http://").unwrap_or(&lane.proxy),
            "lane HTTP",
        )?;
        // A redraw replaces the lane on the same local ports: stop the old
        // runtime first or the new bind collides with it. Take the lanes
        // guard in its own statement so it is dropped before locking the
        // lane/book (lane -> book is the fixed lock order).
        let old = self
            .lanes
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .remove(&Self::lane_key(lane));
        if let Some(old) = old {
            old.lane
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .stop();
            let mut book = self
                .book
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let slot = Self::lane_key(lane);
            book.release_bound(slot, &old.profile, old.generation);
        }
        let mut rejected: HashSet<usize> = HashSet::new();
        let mut last_error = String::from("no free MASQUE profile");
        // Dead upstreams and duplicate /64 groups are common in the free
        // fleet; walk a bounded set of spare profiles instead of failing the
        // lane on the first candidate. A wall-clock budget caps the whole
        // call so a health tick cannot block for minutes while every
        // candidate times out. Dead profiles are recorded with backoff so
        // subsequent starts skip them and try a fresh candidate.
        let attempts = self
            .fleet
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .len()
            .min(
                std::env::var("RR_MASQUE_START_ATTEMPTS")
                    .ok()
                    .and_then(|value| value.trim().parse::<usize>().ok())
                    .unwrap_or(5)
                    .clamp(1, 32),
            );
        let budget_s = std::env::var("RR_MASQUE_START_BUDGET_S")
            .ok()
            .and_then(|value| value.trim().parse::<u64>().ok())
            .unwrap_or(40)
            .clamp(5, 120);
        let budget = Duration::from_secs(budget_s);
        let deadline = Instant::now() + budget;
        let slot_key = Self::lane_key(lane);
        for _ in 0..attempts {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining < Duration::from_millis(500) {
                break;
            }
            let Some(profile_idx) = self.pick_profile(lane, &rejected) else {
                break;
            };
            rejected.insert(profile_idx);
            let Some(profile) = self
                .fleet
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .get(profile_idx)
                .cloned()
            else {
                last_error = format!("profile index {profile_idx} vanished");
                break;
            };
            self.record_start_attempt(&profile.name);
            let mut masque = profile.masque.clone();
            let account = self.next_account(&mut masque);
            let account_label = account.as_deref().unwrap_or("-");
            let attempt = format!("profile {} account {account_label}", profile.name);
            let cfg = MasqueLaneConfig {
                lane_name: lane.id.clone(),
                upstream_name: profile.upstream_name.clone(),
                account: account_label.to_string(),
                masque,
                upstream: profile.upstream.clone(),
                socks_addr: socks,
                http_addr: http,
                mtu: if profile.mtu != 0 {
                    profile.mtu
                } else {
                    self.mtu
                },
                tcp_buffer: self.tcp_buffer,
                max_connections: self.max_connections,
                handshake_timeout: self.handshake_timeout,
                dial_timeout: self.dial_timeout,
                probe_timeout: self.probe_timeout,
                require_ipv6: self.require_ipv6,
                bind_attempts: self.bind_attempts,
                bind_retry_delay: self.bind_retry_delay,
            };
            let mut lane_handle = match self
                .block_on(async { tokio::time::timeout(remaining, MasqueLane::start(cfg)).await })
            {
                Ok(Ok(handle)) => handle,
                Ok(Err(err)) => {
                    self.release_profile(&profile.name);
                    self.record_start_failed(&profile.name);
                    last_error = format!("{attempt}: {err}");
                    continue;
                }
                Err(_) => {
                    self.release_profile(&profile.name);
                    if Instant::now() >= deadline {
                        last_error = format!("{attempt}: start budget exhausted");
                        break;
                    }
                    self.record_start_failed(&profile.name);
                    last_error = format!("{attempt}: start timeout");
                    continue;
                }
            };
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                self.release_profile(&profile.name);
                lane_handle.stop();
                last_error = format!("{attempt}: start budget exhausted");
                break;
            }
            let egress = match self
                .block_on(async { tokio::time::timeout(remaining, lane_handle.probe()).await })
            {
                Ok(Ok(egress)) => egress,
                Ok(Err(err)) => {
                    self.release_profile(&profile.name);
                    self.record_start_failed(&profile.name);
                    last_error = format!("{attempt} probe: {err}");
                    lane_handle.stop();
                    continue;
                }
                Err(_) => {
                    self.release_profile(&profile.name);
                    lane_handle.stop();
                    if Instant::now() >= deadline {
                        last_error = format!("{attempt} probe: budget exhausted");
                        break;
                    }
                    self.record_start_failed(&profile.name);
                    last_error = format!("{attempt} probe: timeout");
                    continue;
                }
            };
            let group = egress.group64.clone().unwrap_or_default();
            let generation = {
                let mut book = self
                    .book
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner());
                if !group.is_empty()
                    && book
                        .groups
                        .iter()
                        .any(|(slot, existing)| *slot != slot_key && *existing == group)
                {
                    book.in_use.remove(&profile.name);
                    drop(book);
                    self.record_known_group(&profile.name, &group);
                    last_error = format!("{attempt} egress {group} already bound");
                    lane_handle.stop();
                    continue;
                }
                let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
                book.bind(
                    slot_key,
                    &profile.name,
                    generation,
                    (!group.is_empty()).then_some(group.as_str()),
                );
                generation
            };
            self.record_start_ok(&profile.name, &group);
            let probe = match lane_handle.probe_handle() {
                Some(probe) => probe,
                None => {
                    lane_handle.stop();
                    self.release_profile(&profile.name);
                    last_error = format!("{attempt}: probe handle missing");
                    continue;
                }
            };
            self.lanes
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .insert(
                    slot_key,
                    Entry {
                        lane: Arc::new(Mutex::new(lane_handle)),
                        probe,
                        profile: profile.name.clone(),
                        generation,
                    },
                );
            return Ok(ProbeInfo {
                public_ip: egress.public_ip,
                colo: egress.colo,
                country: egress.country,
                endpoint: egress.endpoint,
            });
        }
        Err(format!("masque lane {} start: {last_error}", lane.slot))
    }
}

impl LaneDriver for MasqueDriver {
    fn name(&self) -> &'static str {
        "masque"
    }

    fn start(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
        self.start_inner(lane)
    }

    fn probe(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
        let key = Self::lane_key(lane);
        let (lane_probe, generation) = {
            let lanes = self
                .lanes
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            match lanes.get(&key) {
                Some(entry) => (entry.probe.clone(), entry.generation),
                None => return Err(format!("masque lane {} has no runtime", lane.slot)),
            }
        };
        let egress = self
            .block_on(lane_probe.probe())
            .map_err(|e| format!("masque lane {} probe: {e}", lane.slot))?;
        if let Some(group) = &egress.group64 {
            if !group.is_empty() {
                self.book
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .record_probe_group(key, generation, group);
            }
        }
        Ok(ProbeInfo {
            public_ip: egress.public_ip,
            colo: egress.colo,
            country: egress.country,
            endpoint: egress.endpoint,
        })
    }

    fn note_gate_refused(&self, lane: &LaneRuntime) {
        let profile = {
            let book = self.book.lock().unwrap_or_else(|p| p.into_inner());
            book.last.get(&Self::lane_key(lane)).cloned()
        };
        if let Some(profile) = profile {
            {
                let mut stats = self.stats.lock().unwrap_or_else(|p| p.into_inner());
                let entry = stats.entry(profile).or_default();
                entry.gate_429 = entry.gate_429.saturating_add(1);
            }
            self.save_stats();
        }
    }

    fn note_gate_ok(&self, lane: &LaneRuntime) {
        let profile = {
            let book = self.book.lock().unwrap_or_else(|p| p.into_inner());
            book.last.get(&Self::lane_key(lane)).cloned()
        };
        if let Some(profile) = profile {
            let mut stats = self.stats.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(entry) = stats.get_mut(&profile) {
                entry.consecutive_fail = 0;
                entry.dead_until_ms = 0;
            }
        }
    }

    fn stop(&self, lane: &LaneRuntime) {
        let entry = self
            .lanes
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .remove(&Self::lane_key(lane));
        if let Some(entry) = entry {
            entry
                .lane
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .stop();
            let mut book = self
                .book
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            book.release_bound(Self::lane_key(lane), &entry.profile, entry.generation);
        }
    }

    fn lane_running(&self, slot: usize) -> bool {
        self.lanes
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .get(&slot)
            .map(|entry| entry.probe.is_alive())
            .unwrap_or(false)
    }
}

impl Drop for MasqueDriver {
    fn drop(&mut self) {
        let entries: Vec<_> = self
            .lanes
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .drain()
            .map(|(_, entry)| entry)
            .collect();
        for entry in entries {
            entry
                .lane
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .stop();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rr_warp::upstream::UpstreamSpec;

    fn fleet_lane(name: &str) -> FleetLane {
        FleetLane {
            name: name.into(),
            upstream_name: format!("up-{name}"),
            masque: rr_warp::masque::MasqueConfig {
                server_host: "127.0.0.1".into(),
                server_port: 443,
                private_key_der: Vec::new(),
                server_pubkey_spki: Vec::new(),
                sni: "example.com".into(),
                ipv4: "192.0.2.1".parse().unwrap(),
                ipv6: "2001:db8::1".parse().unwrap(),
            },
            upstream: UpstreamSpec::Direct,
            mtu: 1280,
            original_http_port: None,
            original_socks_port: None,
        }
    }

    fn lane_runtime(slot: usize) -> LaneRuntime {
        LaneRuntime {
            slot,
            id: format!("masque-{slot}"),
            socks: "127.0.0.1:1080".into(),
            proxy: "http://127.0.0.1:8080".into(),
            account: None,
            country: None,
            public_ip: None,
            colo: None,
            endpoint: None,
            generation: 0,
            managed: true,
            avoid_account: false,
        }
    }

    #[test]
    fn pick_profile_reserves_and_releases_profiles() {
        let driver = MasqueDriver::new(
            vec![fleet_lane("a"), fleet_lane("b")],
            1280,
            64 * 1024,
            256,
            Duration::from_millis(100),
            Duration::from_millis(100),
            Duration::from_millis(100),
            false,
            1,
            Duration::from_millis(1),
        )
        .unwrap();
        let lane = lane_runtime(0);
        let rejected = HashSet::new();
        let first = driver
            .pick_profile(&lane, &rejected)
            .expect("first profile");
        let second = driver
            .pick_profile(&lane, &rejected)
            .expect("reserved profile must not be picked twice");
        assert_ne!(first, second);
        assert!(driver.pick_profile(&lane, &rejected).is_none());
        let first_name = driver.fleet.read().unwrap()[first].name.clone();
        driver.release_profile(&first_name);
        assert_eq!(driver.pick_profile(&lane, &rejected), Some(first));
    }

    #[test]
    fn avoid_account_redraw_skips_last_profile_when_it_is_the_only_spare() {
        let driver = MasqueDriver::new(
            vec![fleet_lane("a"), fleet_lane("b")],
            1280,
            64 * 1024,
            256,
            Duration::from_millis(100),
            Duration::from_millis(100),
            Duration::from_millis(100),
            false,
            1,
            Duration::from_millis(1),
        )
        .unwrap();
        {
            let fleet = driver.fleet.read().unwrap();
            let mut book = driver.book.lock().unwrap();
            book.bind(0, &fleet[0].name, 1, Some("2001:db8::/64"));
            book.bind(1, &fleet[1].name, 2, Some("2001:db8:1::/64"));
        }
        let mut redraw = lane_runtime(0);
        redraw.avoid_account = true;
        // Redraw stops/releases the old binding before picking.
        let old_name = driver.fleet.read().unwrap()[0].name.clone();
        {
            let mut book = driver.book.lock().unwrap();
            book.release_bound(0, &old_name, 1);
        }
        // Profile "a" is now the only free one, but the redraw must not take
        // back the profile this lane was just bound to.
        assert_eq!(driver.pick_profile(&redraw, &HashSet::new()), None);
        redraw.avoid_account = false;
        assert_eq!(driver.pick_profile(&redraw, &HashSet::new()), Some(0));
    }

    #[test]
    fn pick_prefers_fresh_and_skips_dead_profiles() {
        let driver = MasqueDriver::new(
            vec![fleet_lane("a"), fleet_lane("b"), fleet_lane("c")],
            1280,
            64 * 1024,
            256,
            Duration::from_millis(100),
            Duration::from_millis(100),
            Duration::from_millis(100),
            false,
            1,
            Duration::from_millis(1),
        )
        .unwrap();
        {
            let mut stats = driver.stats.lock().unwrap();
            stats.insert(
                "a".into(),
                ProfileStat {
                    uses: 4,
                    gate_429: 2,
                    ..Default::default()
                },
            );
            stats.insert(
                "b".into(),
                ProfileStat {
                    dead_until_ms: now_ms().saturating_add(60_000),
                    ..Default::default()
                },
            );
        }
        let lane = lane_runtime(0);
        let idx = driver
            .pick_profile(&lane, &HashSet::new())
            .expect("fresh candidate");
        assert_eq!(driver.fleet.read().unwrap()[idx].name, "c");
        let name = driver.fleet.read().unwrap()[idx].name.clone();
        driver.release_profile(&name);
        {
            let mut stats = driver.stats.lock().unwrap();
            stats.insert(
                "c".into(),
                ProfileStat {
                    uses: 3,
                    gate_429: 0,
                    ..Default::default()
                },
            );
        }
        // a has 50% 429, c has 0% 429 with similar use: c must win again over a.
        let idx = driver
            .pick_profile(&lane, &HashSet::new())
            .expect("least-bad candidate");
        assert_eq!(driver.fleet.read().unwrap()[idx].name, "c");
    }

    #[test]
    fn pick_profile_skips_a_bound_last_group() {
        let driver = MasqueDriver::new(
            vec![fleet_lane("a"), fleet_lane("b")],
            1280,
            64 * 1024,
            256,
            Duration::from_millis(100),
            Duration::from_millis(100),
            Duration::from_millis(100),
            false,
            1,
            Duration::from_millis(1),
        )
        .unwrap();
        {
            let mut stats = driver.stats.lock().unwrap();
            stats.insert(
                "a".into(),
                ProfileStat {
                    last_group: "2001:db8::/64".into(),
                    ..Default::default()
                },
            );
            let mut book = driver.book.lock().unwrap();
            book.bind(0, "occupied", 1, Some("2001:db8::/64"));
        }
        let idx = driver
            .pick_profile(&lane_runtime(1), &HashSet::new())
            .expect("second profile");
        assert_eq!(driver.fleet.read().unwrap()[idx].name, "b");
    }

    #[test]
    fn transient_profile_failures_stay_finite() {
        let driver = MasqueDriver::new(
            vec![fleet_lane("a")],
            1280,
            64 * 1024,
            256,
            Duration::from_millis(100),
            Duration::from_millis(100),
            Duration::from_millis(100),
            false,
            1,
            Duration::from_millis(1),
        )
        .unwrap();
        for _ in 0..3 {
            driver.record_start_failed("a");
        }
        let stat = driver.stats.lock().unwrap().get("a").cloned().unwrap();
        assert_ne!(stat.dead_until_ms, u64::MAX);
        assert!(stat.dead_until_ms > now_ms());
        assert!(stat.dead_until_ms <= now_ms().saturating_add(31 * 60_000));
        // 30s, 60s, then 30m: records are finite and escalating.
        assert!(stat.dead_until_ms > now_ms().saturating_add(29 * 60_000));
        assert_eq!(stat.consecutive_fail, 3);
    }

    #[test]
    fn persisted_permanent_dead_profiles_get_a_finite_revive_window() {
        let path = std::env::temp_dir().join(format!(
            "masque-stats-revive-{}-{}.json",
            std::process::id(),
            now_ms()
        ));
        let raw = format!(
            r#"{{"a":{{"uses":1,"ok":1,"gate_429":0,"dead":0,"consecutive_fail":3,"dead_until_ms":{},"last_used_ms":0}}}}"#,
            u64::MAX
        );
        fs::write(&path, raw).unwrap();
        let mut driver = MasqueDriver::new(
            vec![fleet_lane("a")],
            1280,
            64 * 1024,
            256,
            Duration::from_millis(100),
            Duration::from_millis(100),
            Duration::from_millis(100),
            false,
            1,
            Duration::from_millis(1),
        )
        .unwrap();
        driver.set_stats_path(path.clone());
        let stat = driver.stats.lock().unwrap().get("a").cloned().unwrap();
        assert_ne!(stat.dead_until_ms, u64::MAX);
        assert!(stat.dead_until_ms > now_ms());
        let _ = fs::remove_file(path);
    }

    #[test]
    fn stale_probe_generation_does_not_overwrite_groups() {
        let mut book = ProfileBook::default();
        book.bind(0, "a", 1, Some("group-a"));
        book.record_probe_group(0, 2, "stale");
        assert_eq!(book.groups.get(&0).map(String::as_str), Some("group-a"));
        book.record_probe_group(0, 1, "group-new");
        assert_eq!(book.groups.get(&0).map(String::as_str), Some("group-new"));
        book.release_bound(0, "a", 1);
        book.bind(0, "b", 3, Some("group-b"));
        book.record_probe_group(0, 1, "stale-again");
        assert_eq!(book.groups.get(&0).map(String::as_str), Some("group-b"));
    }

    fn test_account(name: &str, index: u8) -> MasqueAccount {
        MasqueAccount {
            name: name.to_string(),
            private_key_der: vec![index],
            server_pubkey_spki: vec![0xAA, index],
            ipv4: format!("192.0.2.{index}").parse().unwrap(),
            ipv6: format!("2001:db8::{index}").parse().unwrap(),
        }
    }

    #[test]
    fn existing_accounts_cycle_in_order_on_every_start_attempt() {
        let mut driver = MasqueDriver::new(
            vec![fleet_lane("a")],
            1280,
            64 * 1024,
            256,
            Duration::from_millis(100),
            Duration::from_millis(100),
            Duration::from_millis(100),
            false,
            1,
            Duration::from_millis(1),
        )
        .unwrap();
        let mut untouched = fleet_lane("x").masque;
        assert!(driver.next_account(&mut untouched).is_none());
        assert_eq!(untouched.ipv4.to_string(), "192.0.2.1");

        driver.set_accounts(vec![
            test_account("acct-a", 1),
            test_account("acct-b", 2),
            test_account("acct-c", 3),
        ]);
        let expected = [
            ("acct-a", 1u8),
            ("acct-b", 2),
            ("acct-c", 3),
            ("acct-a", 1),
            ("acct-b", 2),
            ("acct-c", 3),
            ("acct-a", 1),
        ];
        for (name, index) in expected {
            let mut config = fleet_lane("x").masque;
            assert_eq!(driver.next_account(&mut config).as_deref(), Some(name));
            assert_eq!(config.private_key_der, vec![index]);
            assert_eq!(config.server_pubkey_spki, vec![0xAA, index]);
            assert_eq!(config.ipv4.to_string(), format!("192.0.2.{index}"));
            assert_eq!(config.ipv6.to_string(), format!("2001:db8::{index}"));
        }
    }
}
