//! Synchronous driver surface for `rr-pool`.
//!
//! The pool manager's `LaneDriver` callbacks are synchronous, while a WARP
//! lane is inherently async. `WarpDriver` owns a small tokio runtime and a
//! map of live lanes keyed by pool slot; every lane is still one in-process
//! stack, never a child process.
//!
//! Async callers (tests, a future async pool loop) should use [`WarpLane`]
//! directly.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize};

use crate::account::list_accounts;
use crate::lane::{EgressInfo, LaneConfig, WarpLane, WarpProbe};
use crate::path::{PathPolicy, PathSelector, TransportPath};

#[derive(Clone, Debug)]
pub struct WarpDriverConfig {
    pub accounts_dir: PathBuf,
    /// Pinned endpoint; when set it is authoritative for every lane.
    pub endpoint: Option<String>,
    /// Candidate endpoints used round-robin per slot when `endpoint` is
    /// unset, then passed as fallbacks in order.
    pub endpoints: Vec<String>,
    pub mtu: usize,
    pub tcp_buffer: usize,
    pub max_connections: usize,
    pub handshake_timeout: Duration,
    pub dial_timeout: Duration,
    pub probe_timeout: Duration,
    pub require_ipv6: bool,
    pub bind_attempts: u32,
    pub bind_retry_delay: Duration,
    pub worker_threads: usize,
    /// Third-party UDP paths (SS/SOCKS5) shared by every lane. Empty keeps the
    /// direct-WARP dataplane.
    pub paths: Vec<TransportPath>,
    /// Direct fallback after consecutive path failures.
    pub path_policy: PathPolicy,
}

impl Default for WarpDriverConfig {
    fn default() -> Self {
        Self {
            accounts_dir: PathBuf::new(),
            endpoint: None,
            endpoints: Vec::new(),
            mtu: 1280,
            tcp_buffer: 64 * 1024,
            max_connections: 256,
            handshake_timeout: Duration::from_secs(12),
            dial_timeout: Duration::from_secs(20),
            probe_timeout: Duration::from_secs(10),
            require_ipv6: true,
            bind_attempts: 12,
            bind_retry_delay: Duration::from_secs(3),
            worker_threads: 2,
            paths: Vec::new(),
            path_policy: PathPolicy::default(),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct DriverLaneStatus {
    pub slot: usize,
    pub account: String,
    pub socks_addr: String,
    pub http_addr: String,
    pub alive: bool,
    /// Path label without credentials; `direct` for the plain dataplane.
    pub path: String,
    pub direct: bool,
    pub path_fails: u32,
    pub last_egress: Option<EgressInfo>,
}

#[derive(Clone)]
struct Entry {
    lane: Arc<Mutex<WarpLane>>,
    /// Lock-free network-probe handle cloned from the lane at start/rotate.
    /// Probing through it never holds `lane`, so stop/redraw/rotate take the
    /// mutex immediately instead of waiting out a 15 s probe.
    probe: WarpProbe,
    account: PathBuf,
    /// Cheap liveness flag for the health loop; reading it never waits behind
    /// a network probe holding the per-lane mutex.
    alive: Arc<AtomicBool>,
}

pub struct WarpDriver {
    cfg: WarpDriverConfig,
    rt: tokio::runtime::Runtime,
    lanes: Mutex<HashMap<usize, Entry>>,
    /// Accounts reserved by a start that has not inserted its lane entry
    /// yet. Without it two parallel starts both pass the "free" check and
    /// bind the same identity, and every later redraw of one slot fails with
    /// "already bound to another lane" (measured on the 8-lane stand).
    binding: Mutex<HashSet<String>>,
    /// Per-slot start counter. Every respawn advances the endpoint selection
    /// instead of pinning the one that just failed (Go `nextEndpoint`).
    starts: Mutex<HashMap<usize, usize>>,
    /// One least-used allocator shared by every lane, so a pool of N lanes
    /// spreads over the configured SS/SOCKS5 paths instead of each lane
    /// picking the same first path.
    path_selector: Option<Arc<PathSelector>>,
    /// `endpoints.json` written by the scanner. Reloaded before every
    /// start/rotate, like Go `poolEndpoints(s.scn.List(), size)`.
    endpoints_cache: PathBuf,
    /// Live addresses from the last cache read, in pool-spread order, plus
    /// the mtime they were parsed from. One lock keeps the pair consistent
    /// and removes the old endpoints/mtime lock-order inversion.
    endpoints: Mutex<EndpointCache>,
    /// Account directories are expensive to enumerate (each identity reads
    /// reg/conf/meta JSON). Every lane start used to rescan all accounts under
    /// the binding mutex, serializing a 193-lane startup behind filesystem IO.
    /// Cache the canonical identity list for a short window.
    accounts_cache: Mutex<Option<(std::time::Instant, Vec<PathBuf>)>>,
}

#[derive(Default)]
struct EndpointCache {
    list: Vec<String>,
    mtime: Option<SystemTime>,
}

#[derive(Clone, Debug, Deserialize)]
struct CacheEndpoint {
    addr: String,
    #[serde(default)]
    rtt_ms: i64,
    #[serde(default)]
    dead: bool,
    #[serde(default)]
    colo: Option<String>,
}

impl WarpDriver {
    pub fn new(mut cfg: WarpDriverConfig) -> Result<Self, String> {
        if cfg.accounts_dir.as_os_str().is_empty() {
            return Err("WarpDriverConfig.accounts_dir is empty".into());
        }
        if cfg.worker_threads == 0 {
            cfg.worker_threads = 2;
        }
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(cfg.worker_threads)
            .enable_all()
            .thread_name("rr-warp")
            .build()
            .map_err(|e| format!("tokio runtime: {e}"))?;
        let path_selector = (!cfg.paths.is_empty()).then(|| {
            Arc::new(PathSelector::new(
                cfg.paths.clone(),
                cfg.path_policy.clone(),
            ))
        });
        let endpoints_cache = cfg
            .accounts_dir
            .parent()
            .map(|dir| dir.join("endpoints.json"))
            .unwrap_or_else(|| cfg.accounts_dir.join("endpoints.json"));
        Ok(Self {
            cfg,
            rt,
            lanes: Mutex::new(HashMap::new()),
            binding: Mutex::new(HashSet::new()),
            starts: Mutex::new(HashMap::new()),
            path_selector,
            endpoints_cache,
            endpoints: Mutex::new(EndpointCache::default()),
            accounts_cache: Mutex::new(None),
        })
    }

    pub fn config(&self) -> &WarpDriverConfig {
        &self.cfg
    }

    /// Addresses currently used for new handshakes (cache order).
    pub fn current_endpoints(&self) -> Vec<String> {
        self.endpoints
            .lock()
            .map(|cache| cache.list.clone())
            .unwrap_or_default()
    }

    /// Reload the scanner cache when its mtime changed. Returns the live
    /// endpoint list: dead rows are dropped and the survivors are spread
    /// across serving colos (Go `poolEndpoints` round-robins colo queues),
    /// so a redraw does not hammer one anycast cluster. An unreadable or
    /// empty cache leaves the previous list (or the configured endpoints)
    /// intact instead of silently removing all candidates.
    pub fn refresh_endpoints(&self) -> Vec<String> {
        let mtime = std::fs::metadata(&self.endpoints_cache)
            .and_then(|meta| meta.modified())
            .ok();
        if mtime.is_some() {
            let cache = self
                .endpoints
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            if cache.mtime == mtime {
                return cache.list.clone();
            }
        }
        let rows = std::fs::read(&self.endpoints_cache)
            .ok()
            .and_then(|raw| serde_json::from_slice::<Vec<CacheEndpoint>>(&raw).ok());
        if let Some(rows) = rows {
            let mut alive: Vec<CacheEndpoint> = rows
                .into_iter()
                .filter(|row| !row.dead && !row.addr.trim().is_empty())
                .collect();
            if !alive.is_empty() {
                let spread = spread_endpoints(&mut alive);
                let mut cache = self
                    .endpoints
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner());
                // A concurrent refresh may have installed a newer snapshot
                // while this thread was reading the file: never regress to a
                // stale mtime/list pair.
                if cache.mtime == mtime
                    || matches!((cache.mtime, mtime), (Some(last), Some(mine)) if mine < last)
                {
                    return cache.list.clone();
                }
                cache.list = spread.clone();
                cache.mtime = mtime;
                return spread;
            }
        }
        let current = self.current_endpoints();
        if current.is_empty() {
            self.cfg.endpoints.clone()
        } else {
            current
        }
    }

    /// Start a lane on the given slot and bind its SOCKS5/HTTP listeners to
    /// the requested addresses (port 0 picks an ephemeral port). Picks the
    /// first account directory that no other live lane uses and probes the
    /// resulting egress before reporting success.
    pub fn start(
        &self,
        slot: usize,
        socks: SocketAddr,
        http: SocketAddr,
    ) -> Result<EgressInfo, String> {
        self.start_avoiding(slot, socks, http, None)
    }

    /// Start a lane, preferring an account other than `avoid`. The pool uses
    /// this on redraw: stop+start must not immediately re-bind the account
    /// (and therefore the `/64`) that just received the refusal. When the
    /// account set is fully occupied, the caller falls back to any free
    /// account; `WarpLane::start` still performs a fresh handshake, which
    /// usually yields a new `/64` even on the same identity.
    pub fn start_avoiding(
        &self,
        slot: usize,
        socks: SocketAddr,
        http: SocketAddr,
        avoid: Option<&Path>,
    ) -> Result<EgressInfo, String> {
        self.start_inner(slot, socks, http, None, avoid.map(PathBuf::from))
    }

    /// Same as [`WarpDriver::start`] with an explicit account directory.
    /// When that identity is already bound to another live (or starting)
    /// lane, the start falls back to a free account instead of failing: a
    /// pinned redraw/restore must never leave the lane down because an old
    /// duplicate binding exists. The pool publishes the account the driver
    /// actually bound, so its book stays truthful.
    pub fn start_with_account(
        &self,
        slot: usize,
        socks: SocketAddr,
        http: SocketAddr,
        account_dir: impl AsRef<Path>,
    ) -> Result<EgressInfo, String> {
        self.start_inner(
            slot,
            socks,
            http,
            Some(account_dir.as_ref().to_path_buf()),
            None,
        )
    }

    /// Keep the WARP identity but move the lane to another SS/SOCKS5 path.
    /// A redraw on the same path lands on the same colo and the same /64.
    pub fn start_with_account_rotating_path(
        &self,
        slot: usize,
        socks: SocketAddr,
        http: SocketAddr,
        account_dir: impl AsRef<Path>,
    ) -> Result<EgressInfo, String> {
        if let Some(selector) = &self.path_selector {
            selector.rotate_away(&format!("slot-{slot}"));
        }
        self.start_inner(
            slot,
            socks,
            http,
            Some(account_dir.as_ref().to_path_buf()),
            None,
        )
    }

    /// Start a lane on a free WARP identity (never `avoid`) and on the next
    /// SS/SOCKS5 path. A redraw that kept the account and/or path landed on
    /// the same burned /64 almost every time; both axes move here so a fresh
    /// identity reaches a different colo and a fresh /64.
    pub fn start_avoiding_rotating_path(
        &self,
        slot: usize,
        socks: SocketAddr,
        http: SocketAddr,
        avoid: Option<&Path>,
    ) -> Result<EgressInfo, String> {
        if let Some(selector) = &self.path_selector {
            selector.rotate_away(&format!("slot-{slot}"));
        }
        self.start_avoiding(slot, socks, http, avoid)
    }

    fn start_inner(
        &self,
        slot: usize,
        socks: SocketAddr,
        http: SocketAddr,
        requested: Option<PathBuf>,
        avoid: Option<PathBuf>,
    ) -> Result<EgressInfo, String> {
        // Stop-before-start: a healer may call start on a slot whose previous
        // stack is still registered. Releasing it here removes the pool's
        // dependency on a perfectly ordered caller and matches Go respawn
        // (old worker stopped, then the replacement binds).
        let previous = self
            .lanes
            .lock()
            .map_err(|_| "driver lock poisoned")?
            .remove(&slot);
        if let Some(entry) = previous {
            if let Ok(mut lane) = entry.lane.lock() {
                self.rt.block_on(lane.stop());
            }
        }
        // Pick up endpoints measured by a scan since the last start. Redraw
        // and retunnel both funnel through here, so the fresh cache is used
        // by recovery without a daemon restart.
        let candidates = self.refresh_endpoints();
        // Reserve an identity atomically against live lanes AND other
        // starts in flight. A pinned account that lost the race (a legacy
        // duplicate binding, or two lanes asked for the same identity) is
        // replaced by a free one rather than failing the start.
        let account_dir = self.reserve_account(requested.as_deref(), avoid.as_deref())?;
        let outcome: Result<EgressInfo, String> = (|| {
            // Advance the endpoint on every (re)start of this slot, so a lane
            // that failed on one anycast endpoint does not retry the same one.
            let start_seq = {
                let mut starts = self.starts.lock().map_err(|_| "driver lock poisoned")?;
                let counter = starts.entry(slot).or_insert(0);
                let seq = *counter;
                *counter = counter.saturating_add(1);
                seq
            };
            let lane = self.rt.block_on(async {
                let mut cfg = LaneConfig::new(&account_dir, socks, http);
                // An operator pin stays authoritative. Without one, the pool
                // chooses a preferred endpoint for this start but keeps every
                // scanned endpoint as a fallback instead of hard-pinning one.
                cfg.endpoint = self.cfg.endpoint.clone();
                cfg.preferred_endpoint = if self.cfg.endpoint.is_none() && !candidates.is_empty() {
                    Some(candidates[(slot + start_seq) % candidates.len()].clone())
                } else {
                    None
                };
                cfg.endpoints = candidates.clone();
                cfg.mtu = self.cfg.mtu;
                cfg.tcp_buffer = self.cfg.tcp_buffer;
                cfg.max_connections = self.cfg.max_connections;
                cfg.handshake_timeout = self.cfg.handshake_timeout;
                cfg.dial_timeout = self.cfg.dial_timeout;
                cfg.probe_timeout = self.cfg.probe_timeout;
                cfg.require_ipv6 = self.cfg.require_ipv6;
                cfg.bind_attempts = self.cfg.bind_attempts;
                cfg.bind_retry_delay = self.cfg.bind_retry_delay;
                cfg.paths = self.cfg.paths.clone();
                cfg.path_policy = self.cfg.path_policy.clone();
                cfg.path_selector = self.path_selector.clone();
                cfg.path_lane_id = format!("slot-{slot}");
                match tokio::time::timeout(Duration::from_secs(25), WarpLane::start(cfg)).await
                {
                    Ok(Ok(lane)) => Ok(lane),
                    Ok(Err(e)) => Err(e.to_string()),
                    Err(_) => Err("lane start timed out after 25s".to_string()),
                }
            })?;
            let probe = self.rt.block_on(async {
                tokio::time::timeout(Duration::from_secs(15), lane.probe()).await
            });
            let egress = match probe {
                Ok(Ok(egress)) => egress,
                Ok(Err(e)) => {
                    let mut lane = lane;
                    self.rt.block_on(lane.stop());
                    return Err(format!("lane start probe: {e}"));
                }
                Err(_) => {
                    let mut lane = lane;
                    self.rt.block_on(lane.stop());
                    return Err("lane start probe timed out after 15s".to_string());
                }
            };
            let Some(probe) = lane.probe_handle() else {
                return Err("lane started without a runtime probe handle".into());
            };
            let mut lanes = self.lanes.lock().map_err(|_| "driver lock poisoned")?;
            lanes.insert(
                slot,
                Entry {
                    lane: Arc::new(Mutex::new(lane)),
                    probe,
                    account: account_dir.clone(),
                    alive: Arc::new(AtomicBool::new(true)),
                },
            );
            drop(lanes);
            Ok(egress)
        })();
        self.release_reservation(&account_dir);
        outcome
    }

    /// Re-check an existing lane. Does not change the egress.
    pub fn probe(&self, slot: usize) -> Result<EgressInfo, String> {
        let entry = self
            .lanes
            .lock()
            .map_err(|_| "driver lock poisoned")?
            .get(&slot)
            .cloned()
            .ok_or_else(|| format!("lane slot {slot} is not running"))?;
        // Probe through the cloned handle: no lane mutex is held for the
        // network round-trip, so stop/redraw/rotate never wait behind it.
        let outcome = match self.rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(15), entry.probe.probe()).await
        }) {
            Ok(Ok(egress)) => Ok(egress),
            Ok(Err(e)) => Err(e.to_string()),
            Err(_) => Err("lane probe timed out after 15s".to_string()),
        };
        // A failed HTTP probe is a health verdict, not proof the local runtime
        // vanished. Keep liveness tied to the stack so health_tick's 2-failure
        // probe economy is not bypassed by one transient timeout.
        entry.alive.store(entry.probe.is_alive(), Ordering::Release);
        outcome
    }

    /// Rotate onto a spare account when one is free, otherwise re-handshake
    /// on the current account. This matches the Go stand's `rotate` (spare
    /// account + next transport path) as closely as the direct-UDP dataplane
    /// allows; the account is never marked spent.
    pub fn rotate(&self, slot: usize) -> Result<EgressInfo, String> {
        self.rotate_inner(slot, true)
    }

    /// Retunnel/redraw: keep the account, rebuild the WireGuard handshake and
    /// rebind both fronts. The WARP `/64` is normally fresh even though the
    /// identity is unchanged (measured: yes on 2026-12-11).
    pub fn retunnel(&self, slot: usize) -> Result<EgressInfo, String> {
        self.rotate_inner(slot, false)
    }

    /// Alias for the v1 `/api/v1/pool/redraw` operation (same account).
    pub fn redraw(&self, slot: usize) -> Result<EgressInfo, String> {
        self.retunnel(slot)
    }

    fn rotate_inner(&self, slot: usize, use_spare: bool) -> Result<EgressInfo, String> {
        let entry = {
            let mut lanes = self.lanes.lock().map_err(|_| "driver lock poisoned")?;
            lanes
                .remove(&slot)
                .ok_or_else(|| format!("lane slot {slot} is not running"))?
        };
        // The slot left the live table but its stack still holds the
        // identity: reserve it so a parallel start cannot bind the same
        // account while the handshake is rebuilt.
        let old_reservation = self.reserve_account(Some(&entry.account), None).ok();
        let candidates = self.refresh_endpoints();
        let lane_arc = entry.lane.clone();
        let mut lane = match lane_arc.lock() {
            Ok(lane) => lane,
            Err(_) => {
                if let Some(account) = &old_reservation {
                    self.release_reservation(account);
                }
                return Err("lane lock poisoned".into());
            }
        };
        let mut new_reservation: Option<PathBuf> = None;
        if use_spare {
            let used = self.used_accounts();
            let avoid_key = path_key(&entry.account);
            if let Some(candidate) = self.pick_account(&used, Some(avoid_key.as_str())) {
                // reserve_account re-checks atomically and falls back to a
                // free identity if a concurrent rotate won the candidate.
                if let Ok(reserved) = self.reserve_account(Some(&candidate), Some(&entry.account)) {
                    new_reservation = Some(reserved.clone());
                    if let Err(e) = lane.set_account_dir(&reserved) {
                        drop(lane);
                        let mut lanes = self.lanes.lock().map_err(|_| "driver lock poisoned")?;
                        lanes.insert(
                            slot,
                            Entry {
                                lane: lane_arc,
                                probe: entry.probe.clone(),
                                account: entry.account,
                                alive: entry.alive,
                            },
                        );
                        if let Some(account) = &new_reservation {
                            self.release_reservation(account);
                        }
                        if let Some(account) = &old_reservation {
                            self.release_reservation(account);
                        }
                        return Err(e.to_string());
                    }
                }
            }
        }
        if !candidates.is_empty() {
            let seq = {
                let mut starts = match self.starts.lock() {
                    Ok(starts) => starts,
                    Err(poison) => poison.into_inner(),
                };
                let counter = starts.entry(slot).or_insert(0);
                let seq = *counter;
                *counter = counter.saturating_add(1);
                seq
            };
            let primary = candidates[(slot + seq) % candidates.len()].clone();
            let preferred = if self.cfg.endpoint.is_none() {
                Some(primary)
            } else {
                None
            };
            lane.set_endpoint_candidates(preferred, candidates.clone());
        }
        let result = self.rt.block_on(lane.rotate());
        let probe_after = lane.probe_handle();
        let alive_after = lane.is_alive();
        let account = lane.account_dir().to_path_buf();
        drop(lane);
        let outcome = match result {
            Ok(egress) => {
                let Some(probe) = probe_after else {
                    entry.alive.store(false, Ordering::Release);
                    return Err("lane rotate succeeded without a runtime".into());
                };
                let mut lanes = self.lanes.lock().map_err(|_| "driver lock poisoned")?;
                lanes.insert(
                    slot,
                    Entry {
                        lane: lane_arc,
                        probe,
                        account,
                        alive: Arc::new(AtomicBool::new(true)),
                    },
                );
                Ok(egress)
            }
            Err(e) => {
                // Put the failed lane back only if it is still alive; a dead
                // lane is better removed so the pool starts a fresh one.
                // Liveness and the probe handle were captured before taking
                // `lanes`; the map lock never inverts against the lane lock.
                entry.alive.store(alive_after, Ordering::Release);
                if alive_after {
                    if let Some(probe) = probe_after {
                        let mut lanes = self.lanes.lock().map_err(|_| "driver lock poisoned")?;
                        lanes.insert(
                            slot,
                            Entry {
                                lane: lane_arc,
                                probe,
                                account,
                                alive: entry.alive,
                            },
                        );
                    }
                }
                Err(e.to_string())
            }
        };
        if let Some(account) = &new_reservation {
            self.release_reservation(account);
        }
        if let Some(account) = &old_reservation {
            self.release_reservation(account);
        }
        outcome
    }

    pub fn stop(&self, slot: usize) {
        // Unregister under the map lock, then stop the lane outside it:
        // holding `lanes` while blocking on a per-lane mutex inverts the
        // order used by rotate/start (`lane` -> `lanes`) and deadlocks.
        let entry = match self.lanes.lock() {
            Ok(mut lanes) => lanes.remove(&slot),
            Err(_) => None,
        };
        if let Some(entry) = entry {
            entry.alive.store(false, Ordering::Release);
            if let Ok(mut lane) = entry.lane.lock() {
                self.rt.block_on(lane.stop());
            }
        }
    }

    pub fn stop_all(&self) {
        let entries: Vec<_> = match self.lanes.lock() {
            Ok(mut lanes) => lanes.drain().map(|(_, entry)| entry).collect(),
            Err(_) => Vec::new(),
        };
        for entry in entries {
            entry.alive.store(false, Ordering::Release);
            if let Ok(mut lane) = entry.lane.lock() {
                self.rt.block_on(lane.stop());
            }
        }
    }

    pub fn status(&self, slot: usize) -> Option<DriverLaneStatus> {
        let entry = self.lanes.lock().ok()?.get(&slot).cloned()?;
        let lane = entry.lane.lock().ok()?;
        let state = lane.status();
        Some(DriverLaneStatus {
            slot,
            account: entry.account.display().to_string(),
            socks_addr: state.socks_addr,
            http_addr: state.http_addr,
            alive: state.alive,
            path: state.path,
            direct: state.direct,
            path_fails: state.path_fails,
            last_egress: state.last_egress,
        })
    }

    pub fn statuses(&self) -> Vec<DriverLaneStatus> {
        let slots: Vec<usize> = match self.lanes.lock() {
            Ok(lanes) => {
                let mut slots: Vec<_> = lanes.keys().copied().collect();
                slots.sort_unstable();
                slots
            }
            Err(_) => Vec::new(),
        };
        slots
            .into_iter()
            .filter_map(|slot| self.status(slot))
            .collect()
    }

    /// The account directory the driver actually bound to `slot`.
    pub fn bound_account(&self, slot: usize) -> Option<PathBuf> {
        self.lanes
            .lock()
            .ok()?
            .get(&slot)
            .map(|entry| entry.account.clone())
    }

    /// Whether a live runtime for `slot` exists (listeners + stack).
    /// Read the stack's live alive flag through the lock-free probe handle;
    /// the cached Entry.alive is only refreshed by probes and would report a
    /// dead stack alive for up to the whole 90 s probe cadence.
    pub fn lane_alive(&self, slot: usize) -> bool {
        self.lanes
            .lock()
            .ok()
            .and_then(|lanes| lanes.get(&slot).map(|entry| entry.probe.is_alive()))
            .unwrap_or(false)
    }

    /// Total registered identities on disk (`reg.json` present).
    pub fn registered_accounts(&self) -> usize {
        self.account_paths().len()
    }

    fn account_paths(&self) -> Vec<PathBuf> {
        // Single-flight: hold the cache mutex through the refresh so 32
        // parallel lane starts do not each re-scan and canonicalize ~1000
        // account directories (that thundering herd stalled startup for
        // minutes; a serialized refresh completes in ~1 s).
        let mut cache = self
            .accounts_cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some((at, paths)) = cache.as_ref() {
            if at.elapsed() < std::time::Duration::from_secs(30) {
                return paths.clone();
            }
        }
        let paths: Vec<PathBuf> = list_accounts(&self.cfg.accounts_dir)
            .unwrap_or_default()
            .into_iter()
            .map(|account| account.path)
            .collect();
        *cache = Some((std::time::Instant::now(), paths.clone()));
        paths
    }

    /// Identities still free to bind: registered minus every live slot.
    pub fn spare_accounts(&self) -> usize {
        let total = self.registered_accounts();
        let used = self.used_accounts().len();
        total.saturating_sub(used)
    }

    fn lane_for(&self, slot: usize) -> Result<Arc<Mutex<WarpLane>>, String> {
        self.lanes
            .lock()
            .map_err(|_| "driver lock poisoned")?
            .get(&slot)
            .map(|entry| entry.lane.clone())
            .ok_or_else(|| format!("lane slot {slot} is not running"))
    }

    fn used_accounts(&self) -> HashSet<String> {
        let mut used: HashSet<String> = self
            .lanes
            .lock()
            .map(|lanes| {
                lanes
                    .values()
                    .map(|entry| path_key(&entry.account))
                    .collect()
            })
            .unwrap_or_default();
        if let Ok(binding) = self.binding.lock() {
            used.extend(binding.iter().cloned());
        }
        used
    }

    /// Atomically choose and reserve an identity for a start. The requested
    /// account wins only while it is free; otherwise a different registered
    /// identity is reserved so a pinned redraw/restore cannot strand the
    /// lane on a duplicate binding.
    fn reserve_account(
        &self,
        requested: Option<&Path>,
        avoid: Option<&Path>,
    ) -> Result<PathBuf, String> {
        let mut binding = self.binding.lock().map_err(|_| "driver lock poisoned")?;
        let lanes = self.lanes.lock().map_err(|_| "driver lock poisoned")?;
        let mut used: HashSet<String> = lanes
            .values()
            .map(|entry| path_key(&entry.account))
            .collect();
        used.extend(binding.iter().cloned());
        if let Some(requested) = requested {
            let key = path_key(requested);
            if !used.contains(&key) {
                binding.insert(key);
                return Ok(requested.to_path_buf());
            }
        }
        let avoid_key = avoid.map(path_key);
        let chosen = self
            .pick_account(&used, avoid_key.as_deref())
            .or_else(|| self.pick_account(&used, None))
            .ok_or_else(|| "no free WARP account".to_string())?;
        binding.insert(path_key(&chosen));
        Ok(chosen)
    }

    fn release_reservation(&self, account: &Path) {
        if let Ok(mut binding) = self.binding.lock() {
            binding.remove(&path_key(account));
        }
    }

    fn pick_account(&self, used: &HashSet<String>, avoid: Option<&str>) -> Option<PathBuf> {
        for path in self.account_paths() {
            let key = path_key(&path);
            if used.contains(&key) {
                continue;
            }
            if avoid == Some(key.as_str()) {
                continue;
            }
            return Some(path);
        }
        None
    }
}

fn canonical(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// Case-insensitive path key for duplicate-account checks without touching
/// the filesystem. Windows canonicalize() opens a handle per path; doing that
/// for ~1000 accounts inside lane startup stalled parallel starts for minutes.
fn path_key(path: &Path) -> String {
    let raw = path.to_string_lossy().replace('\\', "/");
    let raw = raw.strip_prefix("//?/").unwrap_or(&raw);
    raw.to_ascii_lowercase()
}

/// Convenience: parse `127.0.0.1:port` for driver callers.
pub fn loopback(port: u16) -> SocketAddr {
    SocketAddr::new(IpAddr::from([127, 0, 0, 1]), port)
}

/// Spread live cache rows across colos (Go `poolEndpoints` round-robins the
/// per-colo queues) and sort each queue by RTT.
fn spread_endpoints(rows: &mut [CacheEndpoint]) -> Vec<String> {
    rows.sort_by(|a, b| {
        a.colo
            .as_deref()
            .unwrap_or("")
            .cmp(b.colo.as_deref().unwrap_or(""))
            .then(a.rtt_ms.cmp(&b.rtt_ms))
            .then(a.addr.cmp(&b.addr))
    });
    let mut colo_order: Vec<String> = Vec::new();
    let mut queues: HashMap<String, Vec<String>> = HashMap::new();
    for row in rows.iter() {
        let key = row.colo.clone().unwrap_or_default();
        if !queues.contains_key(&key) {
            colo_order.push(key.clone());
        }
        queues
            .entry(key)
            .or_default()
            .push(row.addr.trim().to_string());
    }
    let total = rows.len();
    let mut out = Vec::with_capacity(total);
    loop {
        let mut pushed = false;
        for key in &colo_order {
            if let Some(queue) = queues.get_mut(key) {
                if !queue.is_empty() {
                    out.push(queue.remove(0));
                    pushed = true;
                }
            }
        }
        if !pushed || out.len() >= total {
            break;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_accounts_dir_is_rejected() {
        assert!(WarpDriver::new(WarpDriverConfig::default()).is_err());
    }

    #[test]
    fn scanner_cache_reload_spreads_live_colos_and_skips_dead_rows() {
        let root = std::env::temp_dir().join(format!(
            "rr-warp-cache-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let accounts = root.join("accounts");
        std::fs::create_dir_all(&accounts).unwrap();
        let cache = root.join("endpoints.json");
        std::fs::write(
            &cache,
            r#"[
              {"addr":"198.51.100.9:2408","rtt_ms":90,"dead":true,"colo":"AAA"},
              {"addr":"198.51.100.2:908","rtt_ms":30,"colo":"BBB"},
              {"addr":"198.51.100.3:2408","rtt_ms":100,"colo":"AAA"},
              {"addr":"198.51.100.1:443","rtt_ms":10,"colo":"AAA"}
            ]"#,
        )
        .unwrap();
        let driver = WarpDriver::new(WarpDriverConfig {
            accounts_dir: accounts,
            endpoints: vec!["203.0.113.1:2408".into()],
            ..WarpDriverConfig::default()
        })
        .unwrap();
        assert_eq!(
            driver.refresh_endpoints(),
            vec![
                "198.51.100.1:443".to_string(),
                "198.51.100.2:908".to_string(),
                "198.51.100.3:2408".to_string()
            ]
        );
        std::thread::sleep(Duration::from_millis(20));
        std::fs::write(
            &cache,
            r#"[{"addr":"198.51.100.7:2408","rtt_ms":5,"colo":"CCC"}]"#,
        )
        .unwrap();
        assert_eq!(driver.refresh_endpoints(), vec!["198.51.100.7:2408"]);
        // An empty/unreadable cache must not wipe the last good list.
        std::fs::write(&cache, "[]").unwrap();
        std::thread::sleep(Duration::from_millis(20));
        assert_eq!(driver.refresh_endpoints(), vec!["198.51.100.7:2408"]);
        let _ = std::fs::remove_dir_all(root);
    }

    /// Regression for the startup deadlock: parallel refresh_endpoints calls
    /// used to take endpoints_mtime and endpoints in opposite orders, wedging
    /// every lane start. Many concurrent refreshes must finish quickly and
    /// converge on the same list.
    #[test]
    fn concurrent_refresh_endpoints_does_not_deadlock_and_caches_mtime() {
        let root = std::env::temp_dir().join(format!(
            "rr-warp-refresh-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let accounts = root.join("accounts");
        std::fs::create_dir_all(&accounts).unwrap();
        let cache = root.join("endpoints.json");
        std::fs::write(
            &cache,
            r#"[{"addr":"198.51.100.4:2408","rtt_ms":5,"colo":"CCC"}]"#,
        )
        .unwrap();
        let driver = Arc::new(
            WarpDriver::new(WarpDriverConfig {
                accounts_dir: accounts,
                ..WarpDriverConfig::default()
            })
            .unwrap(),
        );
        let barrier = Arc::new(std::sync::Barrier::new(32));
        let handles: Vec<_> = (0..32)
            .map(|_| {
                let driver = driver.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    driver.refresh_endpoints()
                })
            })
            .collect();
        for handle in handles {
            assert_eq!(handle.join().unwrap(), vec!["198.51.100.4:2408"]);
        }
        assert_eq!(driver.current_endpoints(), vec!["198.51.100.4:2408"]);
        // The cached mtime matches the file, so a second call serves the
        // cached list without re-parsing.
        let cached = driver
            .endpoints
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .mtime;
        assert_eq!(
            cached,
            std::fs::metadata(&cache).unwrap().modified().ok()
        );
        assert_eq!(driver.refresh_endpoints(), vec!["198.51.100.4:2408"]);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn configured_endpoints_are_kept_for_lane_start() {
        let dir = std::env::temp_dir().join(format!("rr-warp-endpoints-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let cfg = WarpDriverConfig {
            accounts_dir: dir.clone(),
            endpoints: vec!["198.51.100.1:2408".into(), "198.51.100.2:908".into()],
            ..WarpDriverConfig::default()
        };
        let driver = WarpDriver::new(cfg).unwrap();
        assert_eq!(driver.config().endpoints.len(), 2);
        assert_eq!(driver.config().endpoints[0], "198.51.100.1:2408");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Regression for the 8-lane stand: two parallel starts that pin the
    /// same identity both passed the "free" check, bound it, and every
    /// later redraw of one of the slots failed with "account ... is already
    /// bound to another lane". The reservation makes the second start fall
    /// back to a free identity instead of double-binding.
    #[test]
    fn parallel_pinned_starts_never_bind_the_same_account() {
        let root = std::env::temp_dir().join(format!(
            "rr-warp-reserve-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        for name in ["acct-a", "acct-b"] {
            let dir = root.join(name);
            std::fs::create_dir_all(&dir).unwrap();
            // list_accounts validates the X25519 key and requires a peer.
            std::fs::write(
                dir.join("reg.json"),
                r#"{"registration_id":"reg","token":"tok","private_key":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}"#,
            )
            .unwrap();
            std::fs::write(
                dir.join("conf.json"),
                r#"{"account":{},"config":{"peers":[{"public_key":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}],"interface":{"addresses":{}}}}"#,
            )
            .unwrap();
        }
        let driver = Arc::new(
            WarpDriver::new(WarpDriverConfig {
                accounts_dir: root.clone(),
                ..WarpDriverConfig::default()
            })
            .unwrap(),
        );
        let pinned = root.join("acct-a");
        let handles: Vec<_> = (0..2)
            .map(|_| {
                let driver = driver.clone();
                let pinned = pinned.clone();
                std::thread::spawn(move || driver.reserve_account(Some(&pinned), None))
            })
            .collect();
        let reserved: Vec<PathBuf> = handles
            .into_iter()
            .map(|handle| handle.join().unwrap().unwrap())
            .collect();
        assert_ne!(canonical(&reserved[0]), canonical(&reserved[1]));
        // With both identities reserved a third pinned start cannot
        // double-bind either; it fails loudly instead.
        assert_eq!(
            driver.reserve_account(Some(&pinned), None).unwrap_err(),
            "no free WARP account"
        );
        for account in &reserved {
            driver.release_reservation(account);
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn empty_accounts_dir_lists_nothing() {
        let dir = std::env::temp_dir().join(format!("rr-warp-empty-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        assert!(list_accounts(&dir).unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
