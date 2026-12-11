//! WireGuard transport for one WARP lane.
//!
//! Cloudflare WARP speaks standard WireGuard on UDP. `boringtun` supplies the
//! userspace protocol engine; this module owns endpoint candidate selection,
//! the handshake, and the established `Tunn` + `UdpSocket` pair handed to the
//! smoltcp task. No OS tunnel device or child process is involved.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use boringtun::noise::{Tunn, TunnResult};
use boringtun::x25519::{PublicKey, StaticSecret};
use rand::Rng;
use tokio::net::UdpSocket;
use tracing::debug;

use crate::account::Identity;
use crate::error::{Result, WarpError};

/// Endpoints used by the Go stand and known to answer WARP handshakes.
pub const DEFAULT_ENDPOINTS: &[&str] = &[
    "162.159.192.10:2408",
    "188.114.96.2:908",
    "162.159.192.1:2408",
    "188.114.99.2:908",
];

#[derive(Debug, Clone, serde::Serialize)]
pub struct EndpointHealth {
    pub endpoint: String,
    pub rtt_ms: u64,
    pub ok: bool,
}

pub(crate) struct ConnectedTunnel {
    pub tunn: Tunn,
    pub udp: UdpSocket,
    pub endpoint: String,
    pub handshake: Duration,
}

/// Try the configured endpoint (or the built-in candidates) until one
/// completes a WireGuard handshake. Each attempt uses a fresh Tunn so a
/// silent endpoint cannot poison the next one.
/// Connect using an optional preferred endpoint plus an explicit candidate
/// list (e.g. `pool.endpoints` or a cached scan result). The configured list
/// is tried before the built-in anycast defaults.
pub(crate) async fn connect_with(
    identity: &Identity,
    endpoint: Option<&str>,
    endpoints: &[String],
    timeout: Duration,
) -> Result<ConnectedTunnel> {
    let candidates = endpoint_candidates(identity, endpoint, endpoints);
    let started = Instant::now();
    let mut last_error = None;
    for candidate in candidates {
        let remaining = timeout.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            break;
        }
        let per_try = remaining.min(Duration::from_secs(6));
        match handshake(identity, &candidate, per_try).await {
            Ok((tunn, udp, elapsed)) => {
                return Ok(ConnectedTunnel {
                    tunn,
                    udp,
                    endpoint: candidate,
                    handshake: elapsed,
                });
            }
            Err(e) => {
                debug!(endpoint = %candidate, error = %e, "WARP endpoint failed");
                last_error = Some(e);
            }
        }
    }
    Err(last_error.unwrap_or(WarpError::HandshakeTimeout(timeout)))
}

/// Measure a single endpoint's handshake RTT. Used for endpoint health and
/// for callers that keep their own endpoint book.
pub async fn probe_endpoint(
    identity: &Identity,
    endpoint: &str,
    timeout: Duration,
) -> EndpointHealth {
    let started = Instant::now();
    match handshake(identity, endpoint, timeout).await {
        Ok(_) => EndpointHealth {
            endpoint: endpoint.to_string(),
            rtt_ms: started.elapsed().as_millis() as u64,
            ok: true,
        },
        Err(_) => EndpointHealth {
            endpoint: endpoint.to_string(),
            rtt_ms: started.elapsed().as_millis() as u64,
            ok: false,
        },
    }
}

fn endpoint_candidates(
    identity: &Identity,
    override_endpoint: Option<&str>,
    configured: &[String],
) -> Vec<String> {
    if let Some(endpoint) = override_endpoint {
        // An explicit selection is authoritative: never silently fall back to
        // another endpoint when the operator pinned one.
        if !endpoint.trim().is_empty() {
            return vec![endpoint.trim().to_string()];
        }
    }
    let mut out: Vec<String> = Vec::new();
    if let Some(endpoint) = identity.peer_endpoint() {
        let endpoint = normalize_endpoint(&endpoint);
        if !endpoint.is_empty() {
            out.push(endpoint);
        }
    }
    for endpoint in configured {
        let endpoint = normalize_endpoint(endpoint);
        if !endpoint.is_empty() && !out.iter().any(|e| e == &endpoint) {
            out.push(endpoint);
        }
    }
    for endpoint in DEFAULT_ENDPOINTS {
        if !out.iter().any(|e| e == endpoint) {
            out.push((*endpoint).to_string());
        }
    }
    out
}

async fn handshake(
    identity: &Identity,
    endpoint: &str,
    timeout: Duration,
) -> Result<(Tunn, UdpSocket, Duration)> {
    let addr = resolve_endpoint(endpoint).await?;
    let udp = UdpSocket::bind("0.0.0.0:0").await?;
    udp.connect(addr).await?;

    let private = identity.private_key_bytes()?;
    let peer = identity.peer_public_key_bytes()?;
    let index = rand::rngs::OsRng.gen::<u32>();
    let mut tunn = Tunn::new(
        StaticSecret::from(private),
        PublicKey::from(peer),
        None,
        Some(10),
        index,
        None,
    );

    let started = Instant::now();
    let deadline = started + timeout;
    let mut buf = vec![0u8; 4096];
    let mut dst = vec![0u8; 65_536];

    match tunn.format_handshake_initiation(&mut buf, false) {
        TunnResult::WriteToNetwork(packet) => {
            udp.send(packet).await?;
        }
        TunnResult::Err(e) => {
            return Err(WarpError::Tunnel(format!("handshake initiation: {e:?}")));
        }
        other => {
            return Err(WarpError::Tunnel(format!(
                "unexpected handshake result: {other:?}"
            )));
        }
    }

    loop {
        if Instant::now() >= deadline {
            return Err(WarpError::HandshakeTimeout(timeout));
        }
        // Retransmit / keepalive timers.
        loop {
            match tunn.update_timers(&mut dst) {
                TunnResult::WriteToNetwork(packet) => {
                    let n = packet.len();
                    udp.send(packet).await?;
                    debug!(n, "handshake timer");
                }
                TunnResult::Done => break,
                TunnResult::Err(e) => {
                    debug!(error = ?e, "handshake timer error");
                    break;
                }
                _ => break,
            }
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        let wait = remaining.min(Duration::from_millis(200));
        match tokio::time::timeout(wait, udp.recv(&mut buf)).await {
            Ok(Ok(n)) => {
                let src = udp.peer_addr().ok().map(|a| a.ip());
                match tunn.decapsulate(src, &buf[..n], &mut dst) {
                    TunnResult::WriteToNetwork(packet) => {
                        let n = packet.len();
                        udp.send(packet).await?;
                        debug!(n, "handshake response ack");
                    }
                    TunnResult::WriteToTunnelV4(_, _) | TunnResult::WriteToTunnelV6(_, _) => {}
                    TunnResult::Done => {}
                    TunnResult::Err(e) => {
                        debug!(error = ?e, "handshake decapsulate");
                    }
                }
                if tunn.stats().0.is_some() {
                    return Ok((tunn, udp, started.elapsed()));
                }
            }
            Ok(Err(e)) => return Err(WarpError::Io(e)),
            Err(_) => {}
        }
    }
}

fn normalize_endpoint(endpoint: &str) -> String {
    if endpoint.starts_with('[') {
        if let Some(idx) = endpoint.rfind("]:") {
            if &endpoint[idx + 2..] == "0" {
                return format!("{}]:2408", &endpoint[..idx]);
            }
        }
    } else if let Some((host, port)) = endpoint.rsplit_once(':') {
        if port == "0" {
            return format!("{host}:2408");
        }
    }
    endpoint.to_string()
}

async fn resolve_endpoint(endpoint: &str) -> Result<SocketAddr> {
    let endpoint = endpoint.trim();
    if let Ok(addr) = endpoint.parse::<SocketAddr>() {
        return Ok(addr);
    }
    // `lookup_host` accepts `host:port` including bracketed IPv6.
    let mut addrs = tokio::net::lookup_host(endpoint)
        .await
        .map_err(|e| WarpError::Endpoint(format!("resolve {endpoint}: {e}")))?;
    // Prefer IPv4 for the anycast endpoint; either family reaches the same
    // WARP front and the registration's v4 endpoint is the canonical path.
    let mut fallback = None;
    for addr in addrs.by_ref() {
        if addr.is_ipv4() {
            return Ok(addr);
        }
        fallback.get_or_insert(addr);
    }
    fallback.ok_or_else(|| WarpError::Endpoint(format!("no address for {endpoint}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn candidates_include_peer_and_defaults() {
        let identity = Identity {
            id: "x".into(),
            token: "t".into(),
            private_key: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into(),
            account: serde_json::json!({}),
            config: crate::account::WarpConfig {
                client_id: None,
                peers: vec![crate::account::Peer {
                    public_key: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into(),
                    endpoint: Some(crate::account::PeerEndpoint {
                        v4: Some("162.159.192.10:0".into()),
                        v6: None,
                        host: None,
                        ports: vec![],
                    }),
                }],
                interface: crate::account::InterfaceConfig {
                    addresses: crate::account::InterfaceAddresses {
                        v4: "172.16.0.2".into(),
                        v6: String::new(),
                    },
                },
                services: None,
                extra: Default::default(),
            },
        };
        let candidates = endpoint_candidates(&identity, None, &[]);
        assert_eq!(candidates[0], "162.159.192.10:2408");
        assert!(candidates.len() >= 2);
        let only = endpoint_candidates(&identity, Some("188.114.96.2:908"), &[]);
        assert_eq!(only, vec!["188.114.96.2:908".to_string()]);

        let configured = vec![
            "198.51.100.1:2408".to_string(),
            "162.159.192.10:0".to_string(),
            "198.51.100.2:908".to_string(),
        ];
        let candidates = endpoint_candidates(&identity, None, &configured);
        assert_eq!(candidates[0], "162.159.192.10:2408");
        assert_eq!(candidates[1], "198.51.100.1:2408");
        assert_eq!(candidates[2], "198.51.100.2:908");
        // Configured entries are deduped against the peer and defaults.
        assert_eq!(
            candidates
                .iter()
                .filter(|e| e.as_str() == "162.159.192.10:2408")
                .count(),
            1
        );
    }
}
