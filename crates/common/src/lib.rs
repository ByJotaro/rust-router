//! Shared DTOs between the pool, gate, gateway and panel.
//!
//! Domain crates may define their own internal types; only the wire-facing
//! contracts that cross process boundaries live here.

use serde::{Deserialize, Serialize};

pub const CRATE: &str = env!("CARGO_PKG_NAME");

/// One egress lane: a local proxy listener plus the identity it currently uses.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Lane {
    pub id: String,
    pub proxy: String,
    pub public_ip: Option<String>,
    pub group64: Option<String>,
    pub state: LaneState,
    pub score: f64,
    pub last_ok_ms: Option<i64>,
    pub last_error: Option<String>,
    /// Last gate verdict on this lane: 0 = never probed, 200 = admitted,
    /// 429 = withheld from user leases until the recovery probe succeeds.
    #[serde(default)]
    pub gate_status: u16,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LaneState {
    Starting,
    Up,
    Cooldown,
    Dead,
}

/// The measured classes of an upstream 429. A single "Too Many Requests" is
/// not a diagnosis; each kind has a different recovery action.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GateErrorKind {
    /// Request body/headers do not match an admitted shape.
    Shape,
    /// Day-scale refusal for the session identity.
    Session,
    /// The egress /64 group is spent.
    Group,
    /// The account's daily allowance is spent.
    Account,
    /// Short rolling window; retry the same lane after the named delay.
    ShortWindow,
    /// TCP/TLS/HTTP failure before an upstream verdict.
    Transport,
    /// No lane is available at all.
    PoolEmpty,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GateError {
    pub kind: GateErrorKind,
    pub status: u16,
    pub retry_after_s: Option<u64>,
    pub body: String,
    pub lane_id: Option<String>,
}

/// A non-exclusive lease from the pool: several requests may share a lane.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Lease {
    pub lane_id: String,
    pub proxy: String,
    pub ttl_s: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PoolSnapshot {
    pub up: usize,
    pub total: usize,
    pub unique_groups: usize,
    pub lanes: Vec<Lane>,
}
