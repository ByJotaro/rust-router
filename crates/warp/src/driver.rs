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
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Serialize;

use crate::account::list_accounts;
use crate::lane::{EgressInfo, LaneConfig, WarpLane};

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
            bind_attempts: 10,
            bind_retry_delay: Duration::from_millis(300),
            worker_threads: 2,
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
    pub last_egress: Option<EgressInfo>,
}

#[derive(Clone)]
struct Entry {
    lane: Arc<Mutex<WarpLane>>,
    account: PathBuf,
}

pub struct WarpDriver {
    cfg: WarpDriverConfig,
    rt: tokio::runtime::Runtime,
    lanes: Mutex<HashMap<usize, Entry>>,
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
        Ok(Self {
            cfg,
            rt,
            lanes: Mutex::new(HashMap::new()),
        })
    }

    pub fn config(&self) -> &WarpDriverConfig {
        &self.cfg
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
        let used = self.used_accounts();
        let avoid = avoid.map(PathBuf::from);
        let account = self
            .pick_account(&used, avoid.as_ref())
            .or_else(|| self.pick_account(&used, None))
            .ok_or_else(|| "no free WARP account".to_string())?;
        self.start_with_account(slot, socks, http, account)
    }

    /// Same as [`WarpDriver::start`] with an explicit account directory.
    pub fn start_with_account(
        &self,
        slot: usize,
        socks: SocketAddr,
        http: SocketAddr,
        account_dir: impl AsRef<Path>,
    ) -> Result<EgressInfo, String> {
        let account_dir = account_dir.as_ref().to_path_buf();
        {
            let lanes = self.lanes.lock().map_err(|_| "driver lock poisoned")?;
            if lanes.contains_key(&slot) {
                return Err(format!("lane slot {slot} is already running"));
            }
            let canonical_account = canonical(&account_dir);
            if lanes
                .values()
                .any(|entry| canonical(&entry.account) == canonical_account)
            {
                return Err(format!(
                    "account {} is already bound to another lane",
                    account_dir.display()
                ));
            }
        }
        let lane = self.rt.block_on(async {
            let mut cfg = LaneConfig::new(&account_dir, socks, http);
            cfg.endpoint = self.cfg.endpoint.clone().or_else(|| {
                if self.cfg.endpoints.is_empty() {
                    None
                } else {
                    Some(self.cfg.endpoints[slot % self.cfg.endpoints.len()].clone())
                }
            });
            cfg.endpoints = self.cfg.endpoints.clone();
            cfg.mtu = self.cfg.mtu;
            cfg.tcp_buffer = self.cfg.tcp_buffer;
            cfg.max_connections = self.cfg.max_connections;
            cfg.handshake_timeout = self.cfg.handshake_timeout;
            cfg.dial_timeout = self.cfg.dial_timeout;
            cfg.probe_timeout = self.cfg.probe_timeout;
            cfg.require_ipv6 = self.cfg.require_ipv6;
            cfg.bind_attempts = self.cfg.bind_attempts;
            cfg.bind_retry_delay = self.cfg.bind_retry_delay;
            WarpLane::start(cfg).await
        })?;
        let egress = match self.rt.block_on(lane.probe()) {
            Ok(egress) => egress,
            Err(e) => {
                let mut lane = lane;
                self.rt.block_on(lane.stop());
                return Err(format!("lane start probe: {e}"));
            }
        };
        let mut lanes = self.lanes.lock().map_err(|_| "driver lock poisoned")?;
        lanes.insert(
            slot,
            Entry {
                lane: Arc::new(Mutex::new(lane)),
                account: account_dir,
            },
        );
        Ok(egress)
    }

    /// Re-check an existing lane. Does not change the egress.
    pub fn probe(&self, slot: usize) -> Result<EgressInfo, String> {
        let lane = self.lane_for(slot)?;
        let lane = lane.lock().map_err(|_| "lane lock poisoned")?;
        Ok(self.rt.block_on(lane.probe())?)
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
        let lane_arc = entry.lane.clone();
        let mut lane = match lane_arc.lock() {
            Ok(lane) => lane,
            Err(_) => return Err("lane lock poisoned".into()),
        };
        if use_spare {
            let used = self.used_accounts();
            if let Some(candidate) = self.pick_account(&used, Some(&entry.account)) {
                if let Err(e) = lane.set_account_dir(&candidate) {
                    drop(lane);
                    let mut lanes = self.lanes.lock().map_err(|_| "driver lock poisoned")?;
                    lanes.insert(
                        slot,
                        Entry {
                            lane: lane_arc,
                            account: entry.account,
                        },
                    );
                    return Err(e.to_string());
                }
            }
        }
        let result = self.rt.block_on(lane.rotate());
        let account = lane.account_dir().to_path_buf();
        drop(lane);
        match result {
            Ok(egress) => {
                let mut lanes = self.lanes.lock().map_err(|_| "driver lock poisoned")?;
                lanes.insert(
                    slot,
                    Entry {
                        lane: lane_arc,
                        account,
                    },
                );
                Ok(egress)
            }
            Err(e) => {
                // Put the failed lane back only if it is still alive; a dead
                // lane is better removed so the pool starts a fresh one.
                let mut lanes = self.lanes.lock().map_err(|_| "driver lock poisoned")?;
                if lane_arc.lock().map(|l| l.is_alive()).unwrap_or(false) {
                    lanes.insert(
                        slot,
                        Entry {
                            lane: lane_arc,
                            account,
                        },
                    );
                }
                Err(e.to_string())
            }
        }
    }

    pub fn stop(&self, slot: usize) {
        if let Ok(mut lanes) = self.lanes.lock() {
            if let Some(entry) = lanes.remove(&slot) {
                if let Ok(mut lane) = entry.lane.lock() {
                    self.rt.block_on(lane.stop());
                }
            }
        }
    }

    pub fn stop_all(&self) {
        let entries: Vec<_> = match self.lanes.lock() {
            Ok(mut lanes) => lanes.drain().map(|(_, entry)| entry).collect(),
            Err(_) => Vec::new(),
        };
        for entry in entries {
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

    fn lane_for(&self, slot: usize) -> Result<Arc<Mutex<WarpLane>>, String> {
        self.lanes
            .lock()
            .map_err(|_| "driver lock poisoned")?
            .get(&slot)
            .map(|entry| entry.lane.clone())
            .ok_or_else(|| format!("lane slot {slot} is not running"))
    }

    fn used_accounts(&self) -> HashSet<PathBuf> {
        self.lanes
            .lock()
            .map(|lanes| {
                lanes
                    .values()
                    .map(|entry| canonical(&entry.account))
                    .collect()
            })
            .unwrap_or_default()
    }

    fn pick_account(&self, used: &HashSet<PathBuf>, avoid: Option<&PathBuf>) -> Option<PathBuf> {
        let accounts = list_accounts(&self.cfg.accounts_dir).ok()?;
        let avoid = avoid.map(|p| canonical(p));
        for account in accounts {
            let path = canonical(&account.path);
            if used.contains(&path) {
                continue;
            }
            if avoid.as_ref() == Some(&path) {
                continue;
            }
            return Some(account.path);
        }
        None
    }
}

fn canonical(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// Convenience: parse `127.0.0.1:port` for driver callers.
pub fn loopback(port: u16) -> SocketAddr {
    SocketAddr::new(IpAddr::from([127, 0, 0, 1]), port)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_accounts_dir_is_rejected() {
        assert!(WarpDriver::new(WarpDriverConfig::default()).is_err());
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

    #[test]
    fn empty_accounts_dir_lists_nothing() {
        let dir = std::env::temp_dir().join(format!("rr-warp-empty-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        assert!(list_accounts(&dir).unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
