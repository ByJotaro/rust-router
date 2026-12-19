//! rr-pool: WARP egress pool with non-exclusive leases and the Go-compatible
//! v1/v2 control API.
//!
//! Milestone 1 ports the lane state machine, pick/rotate/redraw semantics,
//! lease layer and both HTTP API versions. A real mihomo child driver is not
//! part of this milestone: [`driver::MockDriver`] drives tests and the local
//! stand, [`driver::StaticDriver`] serves externally managed fronts.

pub mod api;
pub mod child;
pub mod control;
pub mod driver;
pub mod error;
pub mod front;
pub mod lane;
pub mod manager;

pub use control::{ActivityEntry, Control, Job};
pub use driver::{LaneDriver, LaneRuntime, MockDriver, ProbeInfo, StaticDriver};
pub use error::{PoolError, PoolErrorKind};
pub use front::{
    DirectConnector, LaneConnector, ProxyFront, ProxyFrontConfig, ProxyHealth, ProxyMetrics,
    UpstreamConnector, UpstreamMode,
};
pub use lane::{group64, parse_static_entries, BackendView, Lane, LaneSeed};
pub use manager::{
    now_ms, update_state_file, AcquireResult, BackendStat, LaneTemplate, Lease, PoolEvent,
    PoolHealth, PoolManager, PoolOptions, PoolSnapshot, PoolStats, PoolStatus, ProxyLease,
    RedrawResult, RedrawSelector, MAX_POOL_LANES,
};

pub const CRATE: &str = "rr-pool";
