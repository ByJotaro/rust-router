//! rr-warp: in-process WARP dataplane for the single-process Rust pool.
//!
//! One [`WarpLane`] is a userspace WireGuard tunnel (`boringtun`) terminated
//! by a userspace TCP/IP stack (`smoltcp`) plus a SOCKS5 and an HTTP proxy
//! listener. All lanes share one process and one tokio runtime; no OS tunnel
//! device, no per-lane child process, no whole-body buffering in the fronts.
//!
//! ```no_run
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! use std::net::{IpAddr, SocketAddr};
//! use rr_warp::{LaneConfig, WarpLane};
//!
//! let cfg = LaneConfig::new(
//!     "D:/warp-accounts/<id>",
//!     SocketAddr::new(IpAddr::from([127, 0, 0, 1]), 28001),
//!     SocketAddr::new(IpAddr::from([127, 0, 0, 1]), 28101),
//! );
//! let lane = WarpLane::start(cfg).await?;
//! let egress = lane.probe().await?;
//! println!("WARP egress {:?} /64 {:?} colo {:?}", egress.public_ip, egress.group64, egress.colo);
//! # Ok(())
//! # }
//! ```
//!
//! See `docs/WARP_DATA_PLANE.md` for architecture, measured RSS and the
//! integration recipe with `rr-pool`.

pub mod account;
mod driver;
pub mod error;
pub mod fleet;
pub mod lane;
pub mod masque;
pub mod masque_accounts;
pub mod masque_lane;
mod netstack;
pub mod path;
mod proxy;
mod socks5udp;
mod ssudp;
pub mod transport;
pub mod upstream;

pub use account::{list_accounts, register, register_sync, AccountInfo, Identity};
pub use driver::{loopback, DriverLaneStatus, WarpDriver, WarpDriverConfig};
pub use error::{Result, WarpError};
pub use lane::{group64, parse_public_ip, EgressInfo, LaneConfig, LaneStatus, WarpLane};
pub use masque_accounts::{load_masque_accounts, MasqueAccount};
pub use path::{
    EndpointTarget, PathChoice, PathPolicy, PathSelector, Socks5Auth, Socks5Path, SsMethod, SsPath,
    TransportPath,
};
pub use transport::{
    probe_endpoint, DirectTransport, EndpointHealth, PacketTransport, DEFAULT_ENDPOINTS,
};

pub const CRATE: &str = "rr-warp";

/// Resident working-set size of this process. Measured by the lane bench and
/// used in `docs/WARP_DATA_PLANE.md`; `None` on unsupported platforms.
pub fn process_rss_bytes() -> Option<u64> {
    #[cfg(windows)]
    {
        use std::ffi::c_void;
        #[repr(C)]
        struct ProcessMemoryCounters {
            cb: u32,
            page_fault_count: u32,
            peak_working_set_size: usize,
            working_set_size: usize,
            quota_peak_paged_pool_usage: usize,
            quota_paged_pool_usage: usize,
            quota_peak_non_paged_pool_usage: usize,
            quota_non_paged_pool_usage: usize,
            pagefile_usage: usize,
            peak_pagefile_usage: usize,
        }
        extern "system" {
            fn GetCurrentProcess() -> *mut c_void;
            fn K32GetProcessMemoryInfo(
                process: *mut c_void,
                counters: *mut ProcessMemoryCounters,
                cb: u32,
            ) -> i32;
        }
        let mut counters: ProcessMemoryCounters = unsafe { std::mem::zeroed() };
        counters.cb = std::mem::size_of::<ProcessMemoryCounters>() as u32;
        let ok = unsafe {
            K32GetProcessMemoryInfo(
                GetCurrentProcess(),
                &mut counters,
                std::mem::size_of::<ProcessMemoryCounters>() as u32,
            )
        };
        if ok != 0 {
            return Some(counters.working_set_size as u64);
        }
    }
    #[cfg(target_os = "linux")]
    {
        if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
            for line in status.lines() {
                if let Some(value) = line.strip_prefix("VmRSS:") {
                    let kb: u64 = value
                        .split_whitespace()
                        .next()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0);
                    if kb > 0 {
                        return Some(kb * 1024);
                    }
                }
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    #[test]
    fn rss_is_positive_on_supported_platforms() {
        if cfg!(windows) || cfg!(target_os = "linux") {
            let rss = super::process_rss_bytes().expect("rss");
            assert!(rss > 512 * 1024, "implausible rss {rss}");
        }
    }
}
