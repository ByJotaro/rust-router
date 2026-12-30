//! Lane model for the WARP egress pool.
//!
//! A lane is one local proxy front plus the identity (account + handshake
//! generation) currently behind it. Lanes are NOT exclusive: several requests
//! may use the same lane at once, which is the Go pool's economy as well.

use std::net::IpAddr;

use rr_common::{Lane as LaneDto, LaneState};
use serde::Serialize;

/// Score added to a lane on a successful probe / admission.
pub const OK_SCORE_BUMP: f64 = 0.1;
/// Multiplicative penalty applied to a lane that answered 429.
pub const RATE_LIMIT_SCORE_FACTOR: f64 = 0.5;
/// Additive penalty applied to a lane on a transport/probe failure.
pub const ERROR_SCORE_PENALTY: f64 = 0.2;

/// A lane seed: what the config (or the slot template) says before the driver
/// has started the lane.
#[derive(Clone, Debug)]
pub struct LaneSeed {
    pub id: String,
    pub socks: String,
    pub http: String,
    pub country: Option<String>,
    /// Static lanes may know their egress up front; managed lanes learn it
    /// from the handshake/probe.
    pub public_ip: Option<String>,
    /// `true` for lanes the pool supervises (can be rotated/redrawn);
    /// `false` for externally managed fronts (mihomo listeners, VPN tunnels).
    pub managed: bool,
    pub account: Option<String>,
}

impl LaneSeed {
    pub fn managed(
        id: impl Into<String>,
        socks: impl Into<String>,
        http: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            socks: socks.into(),
            http: http.into(),
            country: None,
            public_ip: None,
            managed: true,
            account: None,
        }
    }

    pub fn static_lane(
        id: impl Into<String>,
        socks: impl Into<String>,
        http: impl Into<String>,
        country: Option<String>,
        public_ip: Option<String>,
    ) -> Self {
        Self {
            id: id.into(),
            socks: socks.into(),
            http: http.into(),
            country,
            public_ip,
            managed: false,
            account: None,
        }
    }
}

/// One pool lane. `id` is stable across rotations; the account and the
/// handshake generation change.
#[derive(Clone, Debug)]
pub struct Lane {
    pub id: String,
    pub slot: usize,
    pub socks: String,
    /// HTTP CONNECT front handed to clients as `proxy_url`.
    pub proxy: String,
    pub public_ip: Option<String>,
    pub group64: Option<String>,
    pub state: LaneState,
    pub score: f64,
    pub last_ok_ms: Option<i64>,
    pub last_error: Option<String>,
    pub country: Option<String>,
    pub colo: Option<String>,
    pub endpoint: Option<String>,
    pub account: Option<String>,
    pub managed: bool,
    /// Bumped on every respawn/re-handshake. Probe results from an older
    /// generation are ignored so a stale verdict cannot tag a fresh worker.
    pub generation: u64,
    pub up_at_ms: Option<i64>,
    pub cooldown_until_ms: Option<i64>,
    pub next_try_ms: Option<i64>,
    pub requests: u64,
    pub errors: u64,
    pub fails: u32,
    pub last_lease_ms: Option<i64>,
    /// Successful respawns/redraws seen on this slot (Go stand `rotations`).
    pub rotations: u64,
    /// Last egress-probe attempt. The prober only touches a healthy lane when
    /// this is empty or older than 90 s (Go stand cadence), never every tick.
    pub last_probe_ms: Option<i64>,
    /// Consecutive failed starts. Two in a row make the healer advance the
    /// WARP identity instead of retrying a wedged account forever.
    pub consecutive_start_failures: u32,
    /// Redraws caused by a duplicate egress `/64`; capped at two.
    pub dup_tries: u32,
    /// True for lanes that run the direct WARP bind (no `ss://`/SOCKS
    /// transport hop). The transport agent owns path selection; until it is
    /// wired every managed lane is direct and static fronts are not.
    pub direct: bool,
    /// Upstream qualification of the lane (opencode gate). 0 = not measured;
    /// the gate monitor, when configured, publishes 200/429/403 here.
    pub gate_status: i64,
    /// Serving lane kept only for its live v2 leases while a replacement lane
    /// on a new port handles fresh traffic. Draining lanes are never picked.
    pub draining: bool,
    /// When the drain deadline expires (ms). A lane with no live leases is
    /// retired at the first health pass after this instant.
    pub drain_deadline_ms: Option<i64>,
    /// Set on a spare lane: the id of the lane it replaced.
    pub replacement_of: Option<String>,
    /// Tombstone/retired lane. Kept only so `slot == index` stays valid and
    /// telemetry does not masquerade as a serving lane.
    pub retired: bool,
}

impl Lane {
    pub fn new(slot: usize, seed: LaneSeed) -> Self {
        let group64 = seed.public_ip.as_deref().and_then(group64);
        Self {
            id: seed.id,
            slot,
            socks: seed.socks,
            proxy: http_url(&seed.http),
            public_ip: seed.public_ip,
            group64,
            state: LaneState::Starting,
            score: 1.0,
            last_ok_ms: None,
            last_error: None,
            country: seed.country,
            colo: None,
            endpoint: None,
            account: seed.account,
            managed: seed.managed,
            generation: 0,
            up_at_ms: None,
            cooldown_until_ms: None,
            next_try_ms: None,
            requests: 0,
            errors: 0,
            fails: 0,
            last_lease_ms: None,
            rotations: 0,
            last_probe_ms: None,
            consecutive_start_failures: 0,
            dup_tries: 0,
            direct: seed.managed,
            gate_status: 0,
            draining: false,
            drain_deadline_ms: None,
            replacement_of: None,
            retired: false,
        }
    }

    /// True while the lane may still be handed to new leases.
    pub fn serving(&self) -> bool {
        !self.draining && !self.retired && self.state == LaneState::Up
    }

    /// The gate refused this lane (429) and no probe has admitted it since.
    /// A refused lane may still be transport-healthy, but it must not be
    /// handed to a user turn.
    pub fn gate_refused(&self) -> bool {
        self.gate_status == 429
    }

    /// A lane can serve traffic when it is up. A cooled-down lane is not
    /// eligible until `health_tick` has re-probed it (fresh handshake).
    pub fn is_available(&self) -> bool {
        self.state == LaneState::Up
    }

    /// Go v1 backend state vocabulary. The Go pool has no cooldown state:
    /// clients treat anything other than `up` as unavailable.
    pub fn v1_state(&self) -> &'static str {
        match self.state {
            LaneState::Up => "up",
            LaneState::Starting => "starting",
            LaneState::Cooldown | LaneState::Dead => "down",
        }
    }

    pub fn set_ok(
        &mut self,
        ip: Option<String>,
        colo: Option<String>,
        loc: Option<String>,
        now: i64,
    ) {
        let was_up = self.state == LaneState::Up;
        self.state = LaneState::Up;
        // A late client/mark success on a replaced lane must not resurrect it
        // as a new-lease target: draining ends only when reap retires it.
        if !self.draining {
            self.drain_deadline_ms = None;
        }
        if let Some(ip) = ip.filter(|s| !s.is_empty()) {
            self.group64 = group64(&ip);
            self.public_ip = Some(ip);
        }
        if colo.is_some() {
            self.colo = colo;
        }
        if loc.is_some() {
            self.country = loc;
        }
        self.last_ok_ms = Some(now);
        self.last_error = None;
        self.cooldown_until_ms = None;
        self.next_try_ms = None;
        self.fails = 0;
        self.score = (self.score + OK_SCORE_BUMP).min(1.0);
        if !was_up {
            self.up_at_ms = Some(now);
        }
    }

    pub fn set_cooldown(&mut self, retry_after_s: u64, now: i64, message: impl Into<String>) {
        self.state = LaneState::Cooldown;
        self.cooldown_until_ms = Some(now + retry_after_s as i64 * 1000);
        self.next_try_ms = None;
        self.score = (self.score * RATE_LIMIT_SCORE_FACTOR).max(0.0);
        self.errors = self.errors.saturating_add(1);
        self.last_error = Some(message.into());
    }

    pub fn set_failure(&mut self, message: impl Into<String>, now: i64, mark_down: bool) {
        self.errors = self.errors.saturating_add(1);
        self.fails = self.fails.saturating_add(1);
        self.score = (self.score - ERROR_SCORE_PENALTY).max(0.0);
        self.last_error = Some(message.into());
        if mark_down {
            self.state = LaneState::Dead;
            self.next_try_ms = Some(now + 15_000);
        }
    }

    pub fn to_dto(&self) -> LaneDto {
        LaneDto {
            id: self.id.clone(),
            proxy: self.proxy.clone(),
            public_ip: self.public_ip.clone(),
            group64: self.group64.clone(),
            state: self.state,
            score: self.score,
            last_ok_ms: self.last_ok_ms,
            last_error: self.last_error.clone(),
            gate_status: self.gate_status.max(0) as u16,
        }
    }
}

/// One lane as the Go stand's `/stats` reports it. `slot` is the WARP
/// identity directory actually bound to the lane (`external` for static
/// fronts), which is what the live account-autorefresh consumer maps back to
/// an account id; `i` stays the numeric pool index.
#[derive(Clone, Debug, Serialize)]
pub struct LaneDetail {
    pub i: usize,
    pub slot: String,
    pub socks: String,
    pub http: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub public_ip: String,
    pub state: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub err: String,
    pub rotations: u64,
    pub direct: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub account: Option<String>,
    pub gate_status: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub up_at: Option<i64>,
    pub requests: u64,
    pub errors: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub colo: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub country: Option<String>,
}

impl LaneDetail {
    pub fn from_lane(lane: &Lane) -> Self {
        let (slot, account) = if lane.managed {
            let account = lane.account.clone().filter(|path| !path.trim().is_empty());
            (account.clone().unwrap_or_else(|| lane.id.clone()), account)
        } else {
            ("external".to_string(), None)
        };
        Self {
            i: lane.slot,
            slot,
            socks: lane.socks.clone(),
            http: lane.proxy.trim_start_matches("http://").to_string(),
            public_ip: lane.public_ip.clone().unwrap_or_default(),
            state: lane.v1_state().to_string(),
            err: lane.last_error.clone().unwrap_or_default(),
            rotations: lane.rotations,
            direct: lane.direct,
            account,
            gate_status: lane.gate_status,
            up_at: lane.up_at_ms.map(|ms| ms / 1000),
            requests: lane.requests,
            errors: lane.errors,
            endpoint: lane.endpoint.clone(),
            colo: lane.colo.clone(),
            country: lane.country.clone(),
        }
    }
}

/// Normalize a proxy address into a URL. Static configs and fleet lists use
/// bare `host:port`; clients expect `http://host:port`.
pub fn http_url(addr: &str) -> String {
    if addr.starts_with("http://") || addr.starts_with("https://") || addr.starts_with("socks5://")
    {
        addr.to_string()
    } else {
        format!("http://{addr}")
    }
}

/// The /64 quota group of an egress address. IPv4 (or a missing address)
/// keys by the exact address, like the Go `group64`/`v48Prefix` helpers.
pub fn group64(ip: &str) -> Option<String> {
    let ip = ip.trim();
    let ip = ip.split('/').next().unwrap_or(ip);
    if ip.is_empty() {
        return None;
    }
    match ip.parse::<IpAddr>() {
        Ok(IpAddr::V4(v4)) => Some(v4.to_string()),
        Ok(IpAddr::V6(v6)) => {
            let s = v6.segments();
            Some(format!("{:x}:{:x}:{:x}:{:x}", s[0], s[1], s[2], s[3]))
        }
        Err(_) => None,
    }
}

/// Parse the two static-entry syntaxes found in the Go fleet files:
///   * `id|socks[|http][|country]` — Go `pool.static`;
///   * `http_front|socks_front`  — `fleet/external_masque.txt` (no id).
pub fn parse_static_entries(entries: &[String]) -> Vec<LaneSeed> {
    let mut out = Vec::new();
    for entry in entries {
        let entry = entry.trim();
        if entry.is_empty() || entry.starts_with('#') {
            continue;
        }
        let parts: Vec<&str> = entry.split('|').map(str::trim).collect();
        if parts.is_empty() {
            continue;
        }
        if parts.len() == 1 {
            // External HTTP-only front: "host:port".
            let addr = strip_scheme(parts[0]);
            out.push(LaneSeed::static_lane(
                format!("static-{}", out.len()),
                addr.clone(),
                addr,
                None,
                None,
            ));
            continue;
        }
        // Go writes `id|socks|http|` with an empty trailing country on every
        // live static line. Empty optional fields are normal; only the
        // address/id columns are required.
        if parts.len() < 2 || parts[0].is_empty() || parts[1].is_empty() {
            continue;
        }
        let first_is_addr = parts[0].contains(':') && !parts[0].contains('/');
        let (id, socks, http, country) = if first_is_addr {
            // fleet/external style: http|socks (no id, no country)
            (
                format!("static-{}", out.len()),
                parts[1].to_string(),
                parts[0].to_string(),
                None,
            )
        } else {
            let id = format!("static-{}", parts[0]);
            let socks = parts[1].to_string();
            let (http, country) = match parts.len() {
                2 => (socks.clone(), None),
                3 if parts[2].contains(':') => (parts[2].to_string(), None),
                3 => (socks.clone(), Some(parts[2].to_string())),
                _ => (
                    parts[2].to_string(),
                    (!parts[3].is_empty()).then(|| parts[3].to_string()),
                ),
            };
            (id, socks, http, country)
        };
        out.push(LaneSeed::static_lane(
            id,
            strip_scheme(&socks),
            strip_scheme(&http),
            country,
            None,
        ));
    }
    out
}

fn strip_scheme(addr: &str) -> String {
    addr.trim_start_matches("http://")
        .trim_start_matches("https://")
        .trim_start_matches("socks5://")
        .trim_start_matches("socks://")
        .to_string()
}

/// Shape of one v1 `/api/v1/pool` backend (Go `pool.Backend` JSON).
#[derive(Clone, Debug, Serialize)]
pub struct BackendView {
    pub id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub socks_addr: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub http_addr: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub public_ip: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub colo: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub country: Option<String>,
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub err: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    pub rotations: u64,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub anycast: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub managed: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub draining: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replacement_of: Option<String>,
}

impl BackendView {
    pub fn from_lane(lane: &Lane, anycast: bool) -> Self {
        Self {
            id: lane.id.clone(),
            socks_addr: lane.socks.clone(),
            http_addr: lane.proxy.trim_start_matches("http://").to_string(),
            public_ip: lane.public_ip.clone(),
            colo: lane.colo.clone(),
            country: lane.country.clone(),
            state: lane.v1_state().to_string(),
            err: lane.last_error.clone(),
            endpoint: lane.endpoint.clone(),
            rotations: lane.rotations,
            anycast,
            managed: lane.managed,
            draining: lane.draining,
            replacement_of: lane.replacement_of.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group64_v6() {
        assert_eq!(group64("2a09:bac:1:2::3").as_deref(), Some("2a09:bac:1:2"));
        assert_eq!(
            group64("2a09:bac5:48f0:1f5::32:112").as_deref(),
            Some("2a09:bac5:48f0:1f5")
        );
        assert_eq!(
            group64("2a09:bac:0:0:ffff::1").as_deref(),
            Some("2a09:bac:0:0")
        );
    }

    #[test]
    fn group64_v4_is_exact() {
        assert_eq!(group64("203.0.113.7").as_deref(), Some("203.0.113.7"));
        assert_eq!(group64(""), None);
        assert_eq!(group64("not-an-ip"), None);
    }

    #[test]
    fn static_entries_both_syntaxes() {
        let entries = vec![
            "127.0.0.1:21000|127.0.0.1:16000".to_string(),
            "lane-a|127.0.0.1:8120|127.0.0.1:8620|MD".to_string(),
            "lane-b|127.0.0.1:8121".to_string(),
            "127.0.0.1:22000".to_string(),
            "lane-c|127.0.0.1:8130|127.0.0.1:8630|".to_string(),
        ];
        let seeds = parse_static_entries(&entries);
        assert_eq!(seeds.len(), 5);
        assert_eq!(seeds[0].id, "static-0");
        assert_eq!(seeds[0].http, "127.0.0.1:21000");
        assert_eq!(seeds[0].socks, "127.0.0.1:16000");
        assert_eq!(seeds[1].id, "static-lane-a");
        assert_eq!(seeds[1].http, "127.0.0.1:8620");
        assert_eq!(seeds[1].country.as_deref(), Some("MD"));
        assert_eq!(seeds[2].http, "127.0.0.1:8121");
        assert_eq!(seeds[3].http, "127.0.0.1:22000");
        assert_eq!(seeds[3].socks, "127.0.0.1:22000");
        assert_eq!(seeds[4].id, "static-lane-c");
        assert_eq!(seeds[4].http, "127.0.0.1:8630");
        assert_eq!(seeds[4].country, None);
    }

    #[test]
    fn lane_ok_and_cooldown() {
        let mut lane = Lane::new(0, LaneSeed::managed("lane-0", "127.0.0.1:1", "127.0.0.1:2"));
        lane.set_ok(
            Some("2a09:bac:1:2::3".into()),
            Some("AMS".into()),
            Some("NL".into()),
            1000,
        );
        assert_eq!(lane.state, LaneState::Up);
        assert_eq!(lane.group64.as_deref(), Some("2a09:bac:1:2"));
        let before = lane.score;
        lane.set_cooldown(60, 1000, "429");
        assert_eq!(lane.state, LaneState::Cooldown);
        assert!(lane.score < before);
        assert_eq!(lane.cooldown_until_ms, Some(61_000));
    }
}
