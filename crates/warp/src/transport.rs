//! WireGuard transport for one WARP lane.
//!
//! Cloudflare WARP speaks standard WireGuard on UDP. `boringtun` supplies the
//! userspace protocol engine; this module owns endpoint candidate selection,
//! the handshake, the transport path (direct UDP, SOCKS5 UDP ASSOCIATE or
//! Shadowsocks AEAD UDP) and the established `Tunn` + [`PacketTransport`]
//! pair handed to the smoltcp task. No OS tunnel device or child process is
//! involved.
//!
//! The Go stand reaches a different WARP colo by carrying the WireGuard UDP
//! through a third-party relay (`cmd/warp-router/socks5bind.go`,
//! `ssbind.go`). [`PacketTransport`] is that seam: the direct variant passes
//! datagrams to the kernel socket without an intermediate copy, while the
//! proxied variants frame/seal each datagram and unwrap replies.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::{Duration, Instant};

use boringtun::noise::{Tunn, TunnResult};
use boringtun::x25519::{PublicKey, StaticSecret};
use rand::Rng;
use tokio::net::UdpSocket;
use tracing::debug;

use crate::account::Identity;
use crate::error::{Result, WarpError};
use crate::path::{EndpointTarget, TransportPath};
use crate::socks5udp::Socks5Transport;
use crate::ssudp::SsTransport;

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
    pub transport: PacketTransport,
    pub endpoint: String,
    pub handshake: Duration,
}

/// WireGuard datagram transport to one endpoint.
pub enum PacketTransport {
    Direct(DirectTransport),
    Socks5(Socks5Transport),
    Ss(SsTransport),
}

impl PacketTransport {
    /// Open the selected path. Direct resolves the endpoint on the host
    /// (IPv4 first, matching the old data plane); proxied paths never do
    /// host DNS for the WARP endpoint: a hostname stays a hostname and the
    /// relay resolves it (SOCKS5 `ATYP=0x03` / SIP004 domain address).
    pub async fn open(
        path: &TransportPath,
        target: &EndpointTarget,
        timeout: Duration,
    ) -> Result<Self> {
        match path {
            TransportPath::Direct => Ok(Self::Direct(DirectTransport::open(target).await?)),
            TransportPath::Socks5(proxy) => Ok(Self::Socks5(
                Socks5Transport::open(proxy, target.clone(), timeout).await?,
            )),
            TransportPath::Ss(proxy) => Ok(Self::Ss(
                SsTransport::open(proxy, target.clone(), timeout).await?,
            )),
        }
    }

    pub async fn send(&mut self, payload: &[u8]) -> Result<()> {
        match self {
            Self::Direct(transport) => transport.send(payload).await,
            Self::Socks5(transport) => transport.send(payload).await,
            Self::Ss(transport) => transport.send(payload).await,
        }
    }

    pub async fn recv(&mut self, buf: &mut [u8]) -> Result<usize> {
        match self {
            Self::Direct(transport) => transport.recv(buf).await,
            Self::Socks5(transport) => transport.recv(buf).await,
            Self::Ss(transport) => transport.recv(buf).await,
        }
    }

    /// IP the last datagram came from, for boringtun's cookie/roaming check.
    pub fn last_source(&self) -> Option<IpAddr> {
        match self {
            Self::Direct(transport) => Some(transport.peer.ip()),
            Self::Socks5(transport) => transport.last_source(),
            Self::Ss(transport) => transport.last_source(),
        }
    }

    pub fn is_direct(&self) -> bool {
        matches!(self, Self::Direct(_))
    }

    /// Destination the WireGuard datagrams are addressed to.
    pub fn endpoint(&self) -> String {
        match self {
            Self::Direct(transport) => transport.peer.to_string(),
            Self::Socks5(transport) => transport.target().label(),
            Self::Ss(transport) => transport.target().label(),
        }
    }
}

/// Zero-copy direct UDP transport: `send`/`recv` operate on the caller's
/// buffer, exactly like the previous `UdpSocket` data plane.
pub struct DirectTransport {
    socket: UdpSocket,
    peer: SocketAddr,
}

impl DirectTransport {
    pub async fn open(target: &EndpointTarget) -> Result<Self> {
        let addr = resolve_direct(target).await?;
        let bind = if addr.is_ipv4() {
            SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)
        } else {
            SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0)
        };
        let socket = UdpSocket::bind(bind).await?;
        socket.connect(addr).await?;
        Ok(Self { socket, peer: addr })
    }

    pub async fn send(&mut self, payload: &[u8]) -> Result<()> {
        self.socket.send(payload).await?;
        Ok(())
    }

    pub async fn recv(&mut self, buf: &mut [u8]) -> Result<usize> {
        Ok(self.socket.recv(buf).await?)
    }

    pub fn peer(&self) -> SocketAddr {
        self.peer
    }
}

/// Connect through an explicit transport path. Proxied paths prefer the
/// registration's IPv6 endpoint (the lane's own `/128` path) over the shared
/// IPv4 anycast, and never resolve a hostname through host DNS.
pub(crate) async fn connect_with_path(
    identity: &Identity,
    endpoint: Option<&str>,
    preferred_endpoint: Option<&str>,
    endpoints: &[String],
    timeout: Duration,
    path: &TransportPath,
) -> Result<ConnectedTunnel> {
    let candidates = endpoint_candidates(
        identity,
        endpoint,
        preferred_endpoint,
        endpoints,
        !path.is_direct(),
    );
    let started = Instant::now();
    let mut last_error = None;
    for candidate in candidates {
        let remaining = timeout.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            break;
        }
        let per_try = remaining.min(Duration::from_secs(6));
        match handshake(identity, &candidate, per_try, path).await {
            Ok((tunn, transport, elapsed)) => {
                return Ok(ConnectedTunnel {
                    tunn,
                    transport,
                    endpoint: candidate,
                    handshake: elapsed,
                });
            }
            Err(e) => {
                debug!(endpoint = %candidate, path = %path.label(), error = %e, "WARP endpoint failed");
                last_error = Some(e);
            }
        }
    }
    Err(last_error.unwrap_or(WarpError::HandshakeTimeout(timeout)))
}

/// Measure a single endpoint's handshake RTT. Used for endpoint health and
/// for callers that keep their own endpoint book. Always direct UDP.
pub async fn probe_endpoint(
    identity: &Identity,
    endpoint: &str,
    timeout: Duration,
) -> EndpointHealth {
    let started = Instant::now();
    match handshake(identity, endpoint, timeout, &TransportPath::Direct).await {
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
    preferred_endpoint: Option<&str>,
    configured: &[String],
    prefer_v6: bool,
) -> Vec<String> {
    if let Some(endpoint) = override_endpoint {
        // An operator pin is authoritative: never silently fall back to
        // another endpoint when the operator pinned one.
        if !endpoint.trim().is_empty() {
            return vec![normalize_endpoint(endpoint.trim())];
        }
    }
    let mut out: Vec<String> = Vec::new();
    if let Some(endpoint) = preferred_endpoint {
        let endpoint = normalize_endpoint(endpoint.trim());
        if !endpoint.is_empty() {
            out.push(endpoint);
        }
    }
    if prefer_v6 {
        if let Some(endpoint) = peer_endpoint_v6(identity) {
            if !out.iter().any(|e| e == &endpoint) {
                out.push(endpoint);
            }
        }
    }
    if let Some(endpoint) = identity.peer_endpoint() {
        let endpoint = normalize_endpoint(&endpoint);
        if !endpoint.is_empty() && !out.iter().any(|e| e == &endpoint) {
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

/// The registration's IPv6 peer endpoint, preferred by proxied paths. WARP
/// hands every device its own `/128`; dialing it keeps lanes on distinct
/// registered paths instead of the shared IPv4 anycast.
fn peer_endpoint_v6(identity: &Identity) -> Option<String> {
    let endpoint = identity.config.peers.first()?.endpoint.as_ref()?;
    let raw = endpoint.v6.as_deref()?.trim();
    if raw.is_empty() {
        return None;
    }
    if let Ok(addr) = raw.parse::<SocketAddr>() {
        let port = if addr.port() == 0 { 2408 } else { addr.port() };
        return Some(SocketAddr::new(addr.ip(), port).to_string());
    }
    if let Ok(ip) = raw.parse::<IpAddr>() {
        let port = endpoint.ports.first().copied().unwrap_or(2408);
        return Some(SocketAddr::new(ip, port).to_string());
    }
    None
}

async fn handshake(
    identity: &Identity,
    endpoint: &str,
    timeout: Duration,
    path: &TransportPath,
) -> Result<(Tunn, PacketTransport, Duration)> {
    let private = identity.private_key_bytes()?;
    let peer = identity.peer_public_key_bytes()?;
    handshake_with_keys(private, peer, endpoint, Some(10), timeout, path).await
}

/// Establish a boringtun session from raw base64 WireGuard keys (no WARP
/// registration identity needed). `keepalive_s` configures the persistent
/// keepalive timer; `None` disables it. Used by the route64 lane.
pub(crate) async fn handshake_raw(
    private_key: &str,
    peer_public_key: &str,
    endpoint: &str,
    keepalive_s: Option<u16>,
    timeout: Duration,
    path: &TransportPath,
) -> Result<(Tunn, PacketTransport, Duration)> {
    let private = crate::account::decode_key32(private_key)
        .map_err(|e| WarpError::Identity(format!("private key: {e}")))?;
    let peer = crate::account::decode_key32(peer_public_key)
        .map_err(|e| WarpError::Identity(format!("peer public key: {e}")))?;
    handshake_with_keys(private, peer, endpoint, keepalive_s, timeout, path).await
}

async fn handshake_with_keys(
    private: [u8; 32],
    peer: [u8; 32],
    endpoint: &str,
    keepalive_s: Option<u16>,
    timeout: Duration,
    path: &TransportPath,
) -> Result<(Tunn, PacketTransport, Duration)> {
    let target = EndpointTarget::parse(endpoint).map_err(WarpError::Endpoint)?;
    let mut transport = PacketTransport::open(path, &target, timeout).await?;

    let index = rand::rngs::OsRng.gen::<u32>();
    let mut tunn = Tunn::new(
        StaticSecret::from(private),
        PublicKey::from(peer),
        None,
        keepalive_s,
        index,
        None,
    );

    let started = Instant::now();
    let deadline = started + timeout;
    let mut buf = vec![0u8; 4096];
    let mut dst = vec![0u8; 65_536];

    match tunn.format_handshake_initiation(&mut buf, false) {
        TunnResult::WriteToNetwork(packet) => {
            transport.send(packet).await?;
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
                    transport.send(packet).await?;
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
        match tokio::time::timeout(wait, transport.recv(&mut buf)).await {
            Ok(Ok(n)) => {
                let src = transport.last_source();
                match tunn.decapsulate(src, &buf[..n], &mut dst) {
                    TunnResult::WriteToNetwork(packet) => {
                        let n = packet.len();
                        transport.send(packet).await?;
                        debug!(n, "handshake response ack");
                    }
                    TunnResult::WriteToTunnelV4(_, _) | TunnResult::WriteToTunnelV6(_, _) => {}
                    TunnResult::Done => {}
                    TunnResult::Err(e) => {
                        debug!(error = ?e, "handshake decapsulate");
                    }
                }
                if tunn.stats().0.is_some() {
                    return Ok((tunn, transport, started.elapsed()));
                }
            }
            Ok(Err(e)) => return Err(e),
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
        } else if endpoint.ends_with(']') {
            return format!("{endpoint}:2408");
        }
    } else if let Some((host, port)) = endpoint.rsplit_once(':') {
        if port == "0" {
            return format!("{host}:2408");
        }
    } else if !endpoint.is_empty() {
        return format!("{endpoint}:2408");
    }
    endpoint.to_string()
}

async fn resolve_direct(target: &EndpointTarget) -> Result<SocketAddr> {
    match target {
        EndpointTarget::Ip(addr) => Ok(*addr),
        EndpointTarget::Host { host, port } => {
            let mut addrs = tokio::net::lookup_host((host.as_str(), *port))
                .await
                .map_err(|e| WarpError::Endpoint(format!("resolve {host}:{port}: {e}")))?;
            // Prefer IPv4 for the anycast endpoint; either family reaches the
            // same WARP front and the registration's v4 endpoint is canonical.
            let mut fallback = None;
            for addr in addrs.by_ref() {
                if addr.is_ipv4() {
                    return Ok(addr);
                }
                fallback.get_or_insert(addr);
            }
            fallback.ok_or_else(|| WarpError::Endpoint(format!("no address for {host}:{port}")))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_identity(v4: &str, v6: Option<&str>) -> Identity {
        Identity {
            id: "x".into(),
            token: "t".into(),
            private_key: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into(),
            account: serde_json::json!({}),
            config: crate::account::WarpConfig {
                client_id: None,
                peers: vec![crate::account::Peer {
                    public_key: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into(),
                    endpoint: Some(crate::account::PeerEndpoint {
                        v4: Some(v4.into()),
                        v6: v6.map(|value| value.to_string()),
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
        }
    }

    #[test]
    fn candidates_include_peer_and_defaults() {
        let identity = test_identity("162.159.192.10:0", None);
        let candidates = endpoint_candidates(&identity, None, None, &[], false);
        assert_eq!(candidates[0], "162.159.192.10:2408");
        assert!(candidates.len() >= 2);
        let only = endpoint_candidates(&identity, Some("188.114.96.2:908"), None, &[], false);
        assert_eq!(only, vec!["188.114.96.2:908".to_string()]);

        let configured = vec![
            "198.51.100.1:2408".to_string(),
            "162.159.192.10:0".to_string(),
            "198.51.100.2:908".to_string(),
        ];
        let candidates = endpoint_candidates(&identity, None, None, &configured, false);
        assert_eq!(candidates[0], "162.159.192.10:2408");
        assert_eq!(candidates[1], "198.51.100.1:2408");
        assert_eq!(candidates[2], "198.51.100.2:908");
        assert_eq!(
            candidates
                .iter()
                .filter(|e| e.as_str() == "162.159.192.10:2408")
                .count(),
            1
        );
    }

    #[test]
    fn proxied_candidates_prefer_registration_ipv6() {
        let identity = test_identity("162.159.192.10:0", Some("[2606:4700:110::1]:0"));
        let direct = endpoint_candidates(&identity, None, None, &[], false);
        assert_eq!(direct[0], "162.159.192.10:2408");
        let proxied = endpoint_candidates(&identity, None, None, &[], true);
        assert_eq!(proxied[0], "[2606:4700:110::1]:2408");
        assert_eq!(proxied[1], "162.159.192.10:2408");
        // An operator pin wins over the family preference.
        let pinned = endpoint_candidates(&identity, Some("1.2.3.4:2408"), None, &[], true);
        assert_eq!(pinned, vec!["1.2.3.4:2408".to_string()]);
        // A pool-preferred endpoint is tried first but never replaces the
        // fallback candidates (a dead anycast endpoint must not kill the lane).
        let preferred = endpoint_candidates(
            &identity,
            None,
            Some("198.51.100.9:2408"),
            &["198.51.100.2:908".to_string()],
            false,
        );
        assert_eq!(preferred[0], "198.51.100.9:2408");
        assert!(preferred.contains(&"198.51.100.2:908".to_string()));
        assert!(preferred.len() >= 3);
        // An operator pin still ignores both the preference and fallbacks.
        let hard_pin = endpoint_candidates(
            &identity,
            Some("1.2.3.4:2408"),
            Some("198.51.100.9:2408"),
            &["198.51.100.2:908".to_string()],
            true,
        );
        assert_eq!(hard_pin, vec!["1.2.3.4:2408".to_string()]);
    }

    #[test]
    fn normalize_endpoint_adds_the_default_port() {
        assert_eq!(
            normalize_endpoint("engage.example.com"),
            "engage.example.com:2408"
        );
        assert_eq!(normalize_endpoint("[2606:4700::1]"), "[2606:4700::1]:2408");
        assert_eq!(
            normalize_endpoint("162.159.192.10:0"),
            "162.159.192.10:2408"
        );
        assert_eq!(normalize_endpoint("188.114.96.2:908"), "188.114.96.2:908");
    }

    #[tokio::test]
    async fn direct_transport_round_trips_a_datagram() {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap();
        let echo = tokio::spawn(async move {
            let mut buf = [0u8; 64];
            let (n, from) = server.recv_from(&mut buf).await.unwrap();
            server.send_to(&buf[..n], from).await.unwrap();
        });
        let target = EndpointTarget::Ip(addr);
        let mut transport =
            PacketTransport::open(&TransportPath::Direct, &target, Duration::from_secs(1))
                .await
                .unwrap();
        assert!(transport.is_direct());
        transport.send(b"direct-udp").await.unwrap();
        let mut buf = [0u8; 64];
        let n = tokio::time::timeout(Duration::from_secs(1), transport.recv(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf[..n], b"direct-udp");
        assert_eq!(transport.last_source(), Some(addr.ip()));
        echo.await.unwrap();
    }
}
