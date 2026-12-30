//! `rr-warp` adapter for the pool's [`LaneDriver`] seam.
//!
//! The WARP crate owns one in-process boringtun+smoltcp lane per slot and its
//! own SOCKS5/HTTP fronts. This adapter maps the synchronous pool callbacks
//! onto `WarpDriver`; it never spawns child processes and never edits the
//! shared account directories (the driver only reads identities).

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Mutex;

use rr_pool::driver::{LaneDriver, LaneRuntime, ProbeInfo, StaticDriver};
use rr_warp::path::{PathPolicy, TransportPath};
use rr_warp::{EgressInfo, WarpDriver, WarpDriverConfig};

pub struct WarpPoolDriver {
    inner: WarpDriver,
    /// Go `pool.static` fronts are probed through the same proxy-front
    /// contract, not mistaken for WARP lanes.
    static_driver: StaticDriver,
    /// Last account bound to each slot. A redraw is stop+start in the pool
    /// manager, so without this the first free account is usually the old
    /// one and the same `/64` is handed straight back.
    last: Mutex<HashMap<usize, PathBuf>>,
    /// Static fronts are external mihomo/proxy listeners, not in-process WARP
    /// lanes. `inner.lane_alive(slot)` has no entry for them, so without this
    /// set the health loop would mark every static lane Dead on its first tick.
    static_slots: Mutex<HashSet<usize>>,
}

impl WarpPoolDriver {
    #[allow(dead_code)]
    pub fn new(accounts_dir: PathBuf) -> Result<Self, String> {
        Self::with_endpoints(accounts_dir, Vec::new(), None)
    }

    /// Build the adapter with the configured endpoint selection. `preferred`
    /// pins one endpoint; otherwise `endpoints` is used round-robin per slot
    /// and as ordered fallbacks.
    pub fn with_endpoints(
        accounts_dir: PathBuf,
        endpoints: Vec<String>,
        preferred: Option<String>,
    ) -> Result<Self, String> {
        Self::with_transport(
            accounts_dir,
            endpoints,
            preferred,
            Vec::new(),
            PathPolicy::default(),
        )
    }

    /// Build the adapter with the configured SS/SOCKS5 UDP paths. Every lane
    /// shares one least-used selector, so the pool spreads over paths.
    pub fn with_transport(
        accounts_dir: PathBuf,
        endpoints: Vec<String>,
        preferred: Option<String>,
        paths: Vec<TransportPath>,
        path_policy: PathPolicy,
    ) -> Result<Self, String> {
        // One Tokio runtime carries every lane's boringtun+smoltcp stack and
        // SS/SOCKS5 UDP transport. Two worker threads saturated with 500+
        // lanes and caused queueing/timeouts and proxy resets. Scale with the
        // host, bounded to a sane band; RR_WARP_WORKER_THREADS overrides.
        let worker_threads = std::env::var("RR_WARP_WORKER_THREADS")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|value| *value > 0)
            .unwrap_or_else(|| {
                std::thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(4)
                    .clamp(4, 8)
            });
        let cfg = WarpDriverConfig {
            accounts_dir,
            endpoint: preferred.filter(|value| !value.trim().is_empty()),
            endpoints,
            paths,
            path_policy,
            worker_threads,
            ..WarpDriverConfig::default()
        };
        let inner = WarpDriver::new(cfg)?;
        Ok(Self {
            inner,
            static_driver: StaticDriver::new(),
            last: Mutex::new(HashMap::new()),
            static_slots: Mutex::new(HashSet::new()),
        })
    }

    /// Resolve a pool lane's `account` field. The pool may carry either an
    /// account id (`acct-…`) or an absolute identity directory; an id is
    /// resolved under `accounts_dir`, and only a complete identity counts.
    fn lane_account(&self, lane: &LaneRuntime) -> Option<PathBuf> {
        let raw = lane.account.as_deref()?.trim();
        if raw.is_empty() {
            return None;
        }
        let path = PathBuf::from(raw);
        if path.is_absolute() {
            return path.join("reg.json").is_file().then_some(path);
        }
        let joined = self.inner.config().accounts_dir.join(raw);
        if joined.join("reg.json").is_file() {
            return Some(joined);
        }
        path.join("reg.json").is_file().then_some(path)
    }
}

fn parse_addr(value: &str, what: &str) -> Result<SocketAddr, String> {
    value
        .parse()
        .map_err(|err| format!("{what} address {value:?}: {err}"))
}

fn http_addr(lane: &LaneRuntime) -> Result<SocketAddr, String> {
    parse_addr(
        lane.proxy.strip_prefix("http://").unwrap_or(&lane.proxy),
        "lane HTTP",
    )
}

/// `WarpDriver` owns a private current-thread runtime and blocks on it. The
/// pool calls its synchronous driver methods from Tokio worker threads (main
/// startup, the health tick, and the async redraw/rotate handlers), so a bare
/// `block_on` there panics with "Cannot start a runtime from within a runtime".
/// Move the calling worker out of the async scheduler for the duration of the
/// blocking call. The wrouter runtime is multi-threaded (the default for
/// `#[tokio::main]`).
fn driver_call<T>(f: impl FnOnce() -> T) -> T {
    if tokio::runtime::Handle::try_current().is_ok() {
        tokio::task::block_in_place(f)
    } else {
        f()
    }
}

fn info(egress: EgressInfo) -> ProbeInfo {
    ProbeInfo {
        public_ip: egress.public_ip,
        colo: egress.colo,
        country: egress.country,
        endpoint: egress.endpoint,
    }
}

impl LaneDriver for WarpPoolDriver {
    fn name(&self) -> &'static str {
        "warp"
    }

    fn start(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
        if !lane.managed {
            self.static_slots
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .insert(lane.slot);
            return self.static_driver.start(lane);
        }
        let socks = parse_addr(&lane.socks, "lane SOCKS")?;
        let http = http_addr(lane)?;
        // Pinned ids pin the account; a free-choice start avoids the last
        // bound identity only when the manager asked for a different one
        // (rotate/heal). A plain retry may reuse the same identity.
        let avoid = if lane.avoid_account {
            self.last
                .lock()
                .ok()
                .and_then(|last| last.get(&lane.slot).cloned())
        } else {
            None
        };
        let pinned_account = self.lane_account(lane);
        let egress = driver_call(|| {
            if let Some(account) = pinned_account {
                if lane.avoid_account {
                    // Redraw: keep the identity, move to another SS/SOCKS5
                    // path so WARP hands out a different /64.
                    self.inner
                        .start_with_account_rotating_path(lane.slot, socks, http, account)
                        .map(info)
                        .map_err(|err| format!("warp lane {} start: {err}", lane.slot))
                } else {
                    self.inner
                        .start_with_account(lane.slot, socks, http, account)
                        .map(info)
                        .map_err(|err| format!("warp lane {} start: {err}", lane.slot))
                }
            } else if lane.avoid_account {
                // Rotation/redraw: fresh identity AND next SS path. Keeping
                // either axis pinned reuses the burned /64.
                self.inner
                    .start_avoiding_rotating_path(lane.slot, socks, http, avoid.as_deref())
                    .map(info)
                    .map_err(|err| format!("warp lane {} start: {err}", lane.slot))
            } else {
                self.inner
                    .start_avoiding(lane.slot, socks, http, avoid.as_deref())
                    .map(info)
                    .map_err(|err| format!("warp lane {} start: {err}", lane.slot))
            }
        })?;
        if let Some(status) = self.inner.status(lane.slot) {
            if let Ok(mut last) = self.last.lock() {
                last.insert(lane.slot, PathBuf::from(status.account));
            }
        }
        Ok(egress)
    }

    fn probe(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
        if !lane.managed {
            return self.static_driver.probe(lane);
        }
        driver_call(|| {
            self.inner
                .probe(lane.slot)
                .map(info)
                .map_err(|err| format!("warp lane {} probe: {err}", lane.slot))
        })
    }

    fn stop(&self, lane: &LaneRuntime) {
        if !lane.managed {
            self.static_slots
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .remove(&lane.slot);
            self.static_driver.stop(lane);
            return;
        }
        driver_call(|| self.inner.stop(lane.slot));
    }

    fn bound_account(&self, slot: usize) -> Option<String> {
        self.inner
            .bound_account(slot)
            .map(|path| path.display().to_string())
    }

    fn spare_accounts(&self) -> Option<usize> {
        Some(self.inner.spare_accounts())
    }

    fn registered_accounts(&self) -> Option<usize> {
        Some(self.inner.registered_accounts())
    }

    fn owns_accounts(&self) -> bool {
        true
    }

    fn lane_running(&self, slot: usize) -> bool {
        if self
            .static_slots
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .contains(&slot)
        {
            return true;
        }
        self.inner.lane_alive(slot)
    }
}

impl Drop for WarpPoolDriver {
    fn drop(&mut self) {
        // `Drop` can run at process teardown, where there is no runtime; only
        // bridge when actually called from a Tokio worker.
        driver_call(|| self.inner.stop_all());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lane_account_pins_the_named_directory() {
        let root = std::env::temp_dir().join(format!(
            "rr-wrouter-account-pin-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let account = root.join("acct-7");
        std::fs::create_dir_all(&account).unwrap();
        std::fs::write(account.join("reg.json"), "{}").unwrap();
        let driver = WarpPoolDriver::new(root.clone()).unwrap();
        let lane = LaneRuntime {
            slot: 0,
            id: "lane-0".into(),
            socks: "127.0.0.1:29000".into(),
            proxy: "http://127.0.0.1:29001".into(),
            account: Some("acct-7".into()),
            country: None,
            public_ip: None,
            colo: None,
            endpoint: None,
            generation: 1,
            managed: true,
            avoid_account: false,
        };
        let pinned = driver.lane_account(&lane).expect("pinned account");
        assert_eq!(pinned, account);
        let missing = LaneRuntime {
            account: Some("missing".into()),
            ..lane
        };
        assert!(driver.lane_account(&missing).is_none());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn start_without_accounts_is_a_clear_error() {
        let dir =
            std::env::temp_dir().join(format!("rr-wrouter-empty-accounts-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let driver = WarpPoolDriver::new(dir.clone()).unwrap();
        let lane = LaneRuntime {
            slot: 0,
            id: "lane-0".into(),
            socks: "127.0.0.1:29000".into(),
            proxy: "http://127.0.0.1:29001".into(),
            account: None,
            country: None,
            public_ip: None,
            colo: None,
            endpoint: None,
            generation: 1,
            managed: true,
            avoid_account: false,
        };
        let err = driver.start(&lane).unwrap_err();
        assert!(err.contains("no free WARP account"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
