//! Lane drivers: the seam between the pool state machine and whatever
//! actually provides the proxy front.
//!
//! Milestone 1 ships two drivers:
//!   * [`MockDriver`] — synthetic egresses for tests and the local stand; no
//!     child processes, every start draws a fresh /64 and probes are stable;
//!   * [`StaticDriver`] — externally managed fronts (mihomo listeners, VPN
//!     tunnels) whose egress is configured up front.
//!
//! The live mihomo child driver plugs into the same trait later.

use std::sync::atomic::{AtomicU64, Ordering};

/// Everything a driver needs to start/probe one lane.
#[derive(Clone, Debug)]
pub struct LaneRuntime {
    pub slot: usize,
    pub id: String,
    pub socks: String,
    pub proxy: String,
    pub account: Option<String>,
    pub country: Option<String>,
    pub public_ip: Option<String>,
    pub generation: u64,
    pub managed: bool,
}

/// What a successful start/probe learned about the lane's egress.
#[derive(Clone, Debug, Default)]
pub struct ProbeInfo {
    pub public_ip: Option<String>,
    pub colo: Option<String>,
    pub country: Option<String>,
    pub endpoint: Option<String>,
}

/// The driver contract. Callbacks are synchronous and must not block for
/// long: the manager calls them outside its state lock, but API latency
/// still includes them.
pub trait LaneDriver: Send + Sync {
    fn name(&self) -> &'static str;

    /// Start (or restart) the lane's data plane. A successful answer means
    /// the lane is serving; `public_ip` should be set when known.
    fn start(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String>;

    /// Re-check an existing lane. Must return the current egress unchanged
    /// for a healthy lane (probing must not rotate the address).
    fn probe(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String>;

    fn stop(&self, _lane: &LaneRuntime) {}
}

/// Synthetic driver. Every `start` mints a fresh, unique /64 (so rotate and
/// redraw are observable); `probe` keeps the egress stable.
#[derive(Debug, Default)]
pub struct MockDriver {
    seq: AtomicU64,
}

impl MockDriver {
    pub fn new() -> Self {
        Self::default()
    }

    fn mint(&self, slot: usize) -> String {
        let n = self.seq.fetch_add(1, Ordering::Relaxed);
        let hi = ((n >> 16) & 0xffff) as u16;
        let lo = (n & 0xffff) as u16;
        let host = (slot as u16 & 0xff) + 1;
        format!("2a09:bac:{hi:x}:{lo:x}::{:x}", host)
    }

    fn info_for(&self, lane: &LaneRuntime) -> ProbeInfo {
        let ip = lane
            .public_ip
            .clone()
            .unwrap_or_else(|| self.mint(lane.slot));
        ProbeInfo {
            public_ip: Some(ip),
            colo: Some("MOCK".to_string()),
            country: Some(lane.country.clone().unwrap_or_else(|| "MD".to_string())),
            endpoint: Some(format!("mock:{}", lane.slot)),
        }
    }
}

impl LaneDriver for MockDriver {
    fn name(&self) -> &'static str {
        "mock"
    }

    fn start(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
        Ok(self.info_for(lane))
    }

    fn probe(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
        Ok(self.info_for(lane))
    }
}

/// Externally managed fronts. The front is assumed to be running when the
/// process starts; the configured `public_ip` is the egress truth. Without a
/// configured address the lane cannot be admitted (the Go pool also drops
/// backends whose `public_ip` is empty), and it stays down with a clear error.
#[derive(Debug, Default)]
pub struct StaticDriver;

impl StaticDriver {
    pub fn new() -> Self {
        Self
    }

    fn info_for(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
        match lane.public_ip.as_deref() {
            Some(ip) if !ip.is_empty() => Ok(ProbeInfo {
                public_ip: Some(ip.to_string()),
                colo: None,
                country: lane.country.clone(),
                endpoint: None,
            }),
            _ => {
                Err("static lane has no public_ip (probe not implemented in this milestone)".into())
            }
        }
    }
}

impl LaneDriver for StaticDriver {
    fn name(&self) -> &'static str {
        "static"
    }

    fn start(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
        self.info_for(lane)
    }

    fn probe(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
        self.info_for(lane)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rt(public_ip: Option<&str>) -> LaneRuntime {
        LaneRuntime {
            slot: 3,
            id: "lane-3".into(),
            socks: "127.0.0.1:28003".into(),
            proxy: "http://127.0.0.1:28053".into(),
            account: None,
            country: None,
            public_ip: public_ip.map(str::to_string),
            generation: 1,
            managed: true,
        }
    }

    #[test]
    fn mock_starts_are_unique_and_probe_is_stable() {
        let driver = MockDriver::new();
        let a = driver.start(&rt(None)).unwrap();
        let b = driver.start(&rt(None)).unwrap();
        assert_ne!(a.public_ip, b.public_ip);
        let same = driver.probe(&rt(a.public_ip.as_deref())).unwrap();
        assert_eq!(same.public_ip, a.public_ip);
    }

    #[test]
    fn static_requires_public_ip() {
        let driver = StaticDriver::new();
        assert!(driver.start(&rt(None)).is_err());
        let info = driver.start(&rt(Some("203.0.113.9"))).unwrap();
        assert_eq!(info.public_ip.as_deref(), Some("203.0.113.9"));
    }
}
