//! In-process route64 WireGuard lane service.
//!
//! Replaces the external `rotator.py` + `sing-box.exe` pair: one WireGuard
//! endpoint carrying the routed /56 (256 local IPv6 addresses) behind a
//! stable local SOCKS/HTTP front. The pool consumes the front through a
//! normal `pool.static` entry (e.g. `r64|127.0.0.1:12853|127.0.0.1:12854|DE`),
//! so no managed pool lane or driver dispatch is involved.

use std::net::{Ipv6Addr, SocketAddr};
use std::time::Duration;

use rr_warp::route64::{Route64Config, Route64Lane};

use crate::config::Route64Cfg;

/// Timeouts for the in-process WireGuard endpoint. Handshake/dial/probe keep
/// the same budget as the native MASQUE driver.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(12);
const DIAL_TIMEOUT: Duration = Duration::from_secs(20);
const PROBE_TIMEOUT: Duration = Duration::from_secs(15);

pub struct Route64Service {
    lane: Option<Route64Lane>,
    socks: SocketAddr,
    http: SocketAddr,
}

impl Route64Service {
    /// Start the lane on the configured local fronts and check its egress.
    /// Fails closed: an enabled route64 section that cannot bind or probe
    /// returns an error instead of leaving the static pool lane dead.
    pub async fn start(cfg: &Route64Cfg, addresses: Vec<Ipv6Addr>) -> Result<Self, String> {
        let socks: SocketAddr = cfg
            .socks_listen
            .trim()
            .parse()
            .map_err(|err| format!("route64 socks_listen {:?}: {err}", cfg.socks_listen))?;
        let http: SocketAddr = cfg
            .http_listen
            .trim()
            .parse()
            .map_err(|err| format!("route64 http_listen {:?}: {err}", cfg.http_listen))?;
        let lane_cfg = Route64Config {
            endpoint: cfg.endpoint.trim().to_string(),
            private_key: cfg.private_key.trim().to_string(),
            peer_public_key: cfg.public_key.trim().to_string(),
            addresses,
            socks_addr: socks,
            http_addr: http,
            mtu: cfg.mtu,
            keepalive_s: cfg.keepalive_s,
            max_connections: cfg.max_connections,
            handshake_timeout: HANDSHAKE_TIMEOUT,
            dial_timeout: DIAL_TIMEOUT,
            probe_timeout: PROBE_TIMEOUT,
        };
        let lane = Route64Lane::start(lane_cfg)
            .await
            .map_err(|err| format!("route64 lane start (socks {socks}, http {http}): {err}"))?;
        let egress = match lane.probe().await {
            Ok(egress) => egress,
            Err(err) => {
                lane.stop();
                return Err(format!(
                    "route64 lane probe (socks {socks}, http {http}): {err}"
                ));
            }
        };
        tracing::info!(
            socks = %lane.socks_addr(),
            http = %lane.http_addr(),
            public_ip = ?egress.public_ip,
            group64 = ?egress.group64,
            colo = ?egress.colo,
            country = ?egress.country,
            "route64 in-process WireGuard lane ready"
        );
        Ok(Self {
            lane: Some(lane),
            socks,
            http,
        })
    }

    pub fn socks_addr(&self) -> SocketAddr {
        self.socks
    }

    pub fn http_addr(&self) -> SocketAddr {
        self.http
    }

    /// Stop the lane and release its local listeners. Idempotent.
    pub fn stop(&mut self) {
        if let Some(lane) = self.lane.take() {
            lane.stop();
        }
    }
}

impl Drop for Route64Service {
    fn drop(&mut self) {
        self.stop();
    }
}
