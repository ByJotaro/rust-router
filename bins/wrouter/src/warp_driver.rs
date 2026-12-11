//! `rr-warp` adapter for the pool's [`LaneDriver`] seam.
//!
//! The WARP crate owns one in-process boringtun+smoltcp lane per slot and its
//! own SOCKS5/HTTP fronts. This adapter maps the synchronous pool callbacks
//! onto `WarpDriver`; it never spawns child processes and never edits the
//! shared account directories (the driver only reads identities).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Mutex;

use rr_pool::driver::{LaneDriver, LaneRuntime, ProbeInfo};
use rr_warp::{EgressInfo, WarpDriver, WarpDriverConfig};

pub struct WarpPoolDriver {
    inner: WarpDriver,
    /// Last account bound to each slot. A redraw is stop+start in the pool
    /// manager, so without this the first free account is usually the old
    /// one and the same `/64` is handed straight back.
    last: Mutex<HashMap<usize, PathBuf>>,
}

impl WarpPoolDriver {
    pub fn new(accounts_dir: PathBuf) -> Result<Self, String> {
        let cfg = WarpDriverConfig {
            accounts_dir,
            ..WarpDriverConfig::default()
        };
        let inner = WarpDriver::new(cfg)?;
        Ok(Self {
            inner,
            last: Mutex::new(HashMap::new()),
        })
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
        let socks = parse_addr(&lane.socks, "lane SOCKS")?;
        let http = http_addr(lane)?;
        let avoid = self
            .last
            .lock()
            .ok()
            .and_then(|last| last.get(&lane.slot).cloned());
        let egress = driver_call(|| {
            self.inner
                .start_avoiding(lane.slot, socks, http, avoid.as_deref())
                .map(info)
                .map_err(|err| format!("warp lane {} start: {err}", lane.slot))
        })?;
        if let Some(status) = self.inner.status(lane.slot) {
            if let Ok(mut last) = self.last.lock() {
                last.insert(lane.slot, PathBuf::from(status.account));
            }
        }
        Ok(egress)
    }

    fn probe(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
        driver_call(|| {
            self.inner
                .probe(lane.slot)
                .map(info)
                .map_err(|err| format!("warp lane {} probe: {err}", lane.slot))
        })
    }

    fn stop(&self, lane: &LaneRuntime) {
        driver_call(|| self.inner.stop(lane.slot));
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
    fn start_without_accounts_is_a_clear_error() {
        let dir = PathBuf::from("D:/OMP_TMP/rr-wrouter-empty-accounts");
        let driver = WarpPoolDriver::new(dir).unwrap();
        let lane = LaneRuntime {
            slot: 0,
            id: "lane-0".into(),
            socks: "127.0.0.1:29000".into(),
            proxy: "http://127.0.0.1:29001".into(),
            account: None,
            country: None,
            public_ip: None,
            generation: 1,
            managed: true,
        };
        let err = driver.start(&lane).unwrap_err();
        assert!(err.contains("no free WARP account"), "{err}");
    }
}
