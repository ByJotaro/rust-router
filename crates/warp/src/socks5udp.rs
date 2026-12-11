//! SOCKS5 UDP ASSOCIATE transport.
//!
//! A lane's WireGuard datagrams travel as RF1928 UDP frames through a remote
//! SOCKS5 proxy. Cloudflare then sees the proxy's address and picks its
//! serving colo, which is how the Go stand gets country diversity
//! (`cmd/warp-router/socks5bind.go`).
//!
//! The control connection is a plain TCP stream: greeting, optional
//! USER/PASS auth, UDP ASSOCIATE with `0.0.0.0:0`, then the relay address.
//! Every send is one UDP frame to that relay; replies are unwrapped in place.
//! When the relay's control connection closes (or the proxy times the
//! association out), the transport re-associates instead of failing the
//! lane; a quiet association gets an empty keepalive frame so NAT bindings
//! do not expire.

use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UdpSocket};
use tokio::time::Instant;

use crate::error::{Result, WarpError};
use crate::path::{EndpointTarget, Socks5Path};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);
const KEEPALIVE_EVERY: Duration = Duration::from_secs(25);
#[cfg(test)]
const MAX_DATAGRAM: usize = 65_535;

/// Parsed SOCKS5 `ATYP/ADDR/PORT` header. Domain names carry no IP: the
/// proxy resolves them, so the reply may not be an address we can name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ParsedAddr {
    pub ip: Option<IpAddr>,
    pub port: u16,
}

/// Encode one destination in the SOCKS5 address format shared by the
/// Shadowsocks UDP relay (both speak the same `ATYP` grammar).
pub(crate) fn append_addr(out: &mut Vec<u8>, target: &EndpointTarget) -> Result<()> {
    match target {
        EndpointTarget::Ip(SocketAddr::V4(addr)) => {
            out.push(0x01);
            out.extend_from_slice(&addr.ip().octets());
            out.extend_from_slice(&addr.port().to_be_bytes());
        }
        EndpointTarget::Ip(SocketAddr::V6(addr)) => {
            out.push(0x04);
            out.extend_from_slice(&addr.ip().octets());
            out.extend_from_slice(&addr.port().to_be_bytes());
        }
        EndpointTarget::Host { host, port } => {
            if host.len() > 255 {
                return Err(WarpError::Transport(format!(
                    "proxy destination host exceeds 255 bytes: {host:?}"
                )));
            }
            out.push(0x03);
            out.push(host.len() as u8);
            out.extend_from_slice(host.as_bytes());
            out.extend_from_slice(&port.to_be_bytes());
        }
    }
    Ok(())
}

/// Decode `ATYP/ADDR/PORT` and return the address plus bytes consumed.
pub(crate) fn parse_addr(buf: &[u8]) -> Result<(ParsedAddr, usize)> {
    let Some(atyp) = buf.first().copied() else {
        return Err(WarpError::Transport("socks5 udp: missing ATYP".into()));
    };
    match atyp {
        0x01 => {
            if buf.len() < 1 + 4 + 2 {
                return Err(WarpError::Transport("socks5 udp: short IPv4 header".into()));
            }
            let mut octets = [0u8; 4];
            octets.copy_from_slice(&buf[1..5]);
            let port = u16::from_be_bytes([buf[5], buf[6]]);
            Ok((
                ParsedAddr {
                    ip: Some(IpAddr::V4(Ipv4Addr::from(octets))),
                    port,
                },
                7,
            ))
        }
        0x04 => {
            if buf.len() < 1 + 16 + 2 {
                return Err(WarpError::Transport("socks5 udp: short IPv6 header".into()));
            }
            let mut octets = [0u8; 16];
            octets.copy_from_slice(&buf[1..17]);
            let port = u16::from_be_bytes([buf[17], buf[18]]);
            Ok((
                ParsedAddr {
                    ip: Some(IpAddr::V6(Ipv6Addr::from(octets))),
                    port,
                },
                19,
            ))
        }
        0x03 => {
            if buf.len() < 2 {
                return Err(WarpError::Transport(
                    "socks5 udp: short domain header".into(),
                ));
            }
            let len = buf[1] as usize;
            if buf.len() < 2 + len + 2 {
                return Err(WarpError::Transport(
                    "socks5 udp: truncated domain address".into(),
                ));
            }
            let port = u16::from_be_bytes([buf[2 + len], buf[3 + len]]);
            Ok((ParsedAddr { ip: None, port }, 2 + len + 2))
        }
        other => Err(WarpError::Transport(format!(
            "socks5 udp: unknown ATYP {other:#04x}"
        ))),
    }
}

/// UDP ASSOCIATE transport to one WARP endpoint through one SOCKS5 proxy.
pub struct Socks5Transport {
    proxy: Socks5Path,
    target: EndpointTarget,
    control: TcpStream,
    udp: UdpSocket,
    relay: SocketAddr,
    timeout: Duration,
    keepalive_every: Duration,
    last_activity: Instant,
    ctrl_buf: [u8; 32],
    send_buf: Vec<u8>,
    last_source: Option<IpAddr>,
}

impl Socks5Transport {
    /// Dial the proxy and establish the UDP association.
    pub async fn open(
        proxy: &Socks5Path,
        target: EndpointTarget,
        timeout: Duration,
    ) -> Result<Self> {
        let timeout = if timeout.is_zero() {
            DEFAULT_TIMEOUT
        } else {
            timeout
        };
        let server = resolve_addr(&proxy.server, proxy.port).await?;
        let mut control = timed(timeout, "socks5 connect", async {
            TcpStream::connect(server).await.map_err(WarpError::Io)
        })
        .await?;
        control.set_nodelay(true).map_err(WarpError::Io)?;
        let relay = timed(timeout, "socks5 udp associate", async {
            negotiate(&mut control, proxy).await?;
            associate(&mut control).await
        })
        .await?;
        let udp = bind_for_relay(relay).await?;
        Ok(Self {
            proxy: proxy.clone(),
            target,
            control,
            udp,
            relay,
            timeout,
            keepalive_every: KEEPALIVE_EVERY,
            last_activity: Instant::now(),
            ctrl_buf: [0u8; 32],
            send_buf: Vec::with_capacity(2048),
            last_source: None,
        })
    }

    /// Wrap `payload` in a SOCKS5 UDP header and send it to the relay.
    pub async fn send(&mut self, payload: &[u8]) -> Result<()> {
        self.frame(payload)?;
        self.udp
            .send_to(&self.send_buf, self.relay)
            .await
            .map_err(WarpError::Io)?;
        self.last_activity = Instant::now();
        Ok(())
    }

    /// Receive one unwrapped datagram. Unwraps in place in the caller's
    /// buffer (the header is shorter than the payload's prefix, so
    /// `copy_within` is enough).
    pub async fn recv(&mut self, buf: &mut [u8]) -> Result<usize> {
        loop {
            let keepalive_at = self.last_activity + self.keepalive_every;
            tokio::select! {
                biased;
                received = self.udp.recv_from(buf) => {
                    let (n, _source) = received.map_err(WarpError::Io)?;
                    if n < 4 {
                        return Err(WarpError::Transport("socks5 udp: short frame".into()));
                    }
                    if buf[2] != 0 {
                        return Err(WarpError::Transport(
                            "socks5 udp: fragmented datagram unsupported".into(),
                        ));
                    }
                    let (addr, consumed) = parse_addr(&buf[3..n])?;
                    let start = 3 + consumed;
                    if start > n {
                        return Err(WarpError::Transport(
                            "socks5 udp: header exceeds datagram".into(),
                        ));
                    }
                    let len = n - start;
                    buf.copy_within(start..n, 0);
                    self.last_source = addr.ip;
                    self.last_activity = Instant::now();
                    return Ok(len);
                }
                control = self.control.read(&mut self.ctrl_buf) => {
                    match control {
                        Ok(0) | Err(_) => {
                            self.reassociate().await?;
                        }
                        Ok(_) => {}
                    }
                }
                _ = tokio::time::sleep_until(keepalive_at) => {
                    self.send_keepalive().await?;
                }
            }
        }
    }

    /// Address the last datagram came from (`None` for a domain reply).
    pub fn last_source(&self) -> Option<IpAddr> {
        self.last_source
    }

    pub fn relay(&self) -> SocketAddr {
        self.relay
    }

    /// Destination (WARP endpoint) every frame is addressed to.
    pub fn target(&self) -> &EndpointTarget {
        &self.target
    }

    fn frame(&mut self, payload: &[u8]) -> Result<()> {
        self.send_buf.clear();
        self.send_buf.extend_from_slice(&[0, 0, 0]); // RSV(2) + FRAG=0
        append_addr(&mut self.send_buf, &self.target)?;
        self.send_buf.extend_from_slice(payload);
        Ok(())
    }

    async fn send_keepalive(&mut self) -> Result<()> {
        // An empty UDP frame keeps the relay/NAT mapping warm and is shorter
        // than a WireGuard message, so Cloudflare drops it.
        self.frame(&[])?;
        self.udp
            .send_to(&self.send_buf, self.relay)
            .await
            .map_err(WarpError::Io)?;
        self.last_activity = Instant::now();
        Ok(())
    }

    async fn reassociate(&mut self) -> Result<()> {
        let server = resolve_addr(&self.proxy.server, self.proxy.port).await?;
        let mut control = timed(self.timeout, "socks5 reconnect", async {
            TcpStream::connect(server).await.map_err(WarpError::Io)
        })
        .await?;
        control.set_nodelay(true).map_err(WarpError::Io)?;
        let relay = timed(self.timeout, "socks5 re-associate", async {
            negotiate(&mut control, &self.proxy).await?;
            associate(&mut control).await
        })
        .await?;
        if relay.is_ipv4() != self.udp.local_addr().map_err(WarpError::Io)?.is_ipv4() {
            self.udp = bind_for_relay(relay).await?;
        }
        self.control = control;
        self.relay = relay;
        self.last_activity = Instant::now();
        Ok(())
    }
}

async fn timed<T>(
    timeout: Duration,
    what: &str,
    future: impl Future<Output = Result<T>>,
) -> Result<T> {
    match tokio::time::timeout(timeout, future).await {
        Ok(result) => result,
        Err(_) => Err(WarpError::Transport(format!(
            "{what} timed out after {timeout:?}"
        ))),
    }
}

pub(crate) async fn resolve_addr(host: &str, port: u16) -> Result<SocketAddr> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(SocketAddr::new(ip, port));
    }
    let mut addrs = tokio::net::lookup_host((host, port))
        .await
        .map_err(|e| WarpError::Transport(format!("resolve {host}:{port}: {e}")))?;
    addrs
        .next()
        .ok_or_else(|| WarpError::Transport(format!("no address for {host}:{port}")))
}

async fn bind_for_relay(relay: SocketAddr) -> Result<UdpSocket> {
    let bind = if relay.is_ipv4() {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)
    } else {
        SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0)
    };
    UdpSocket::bind(bind).await.map_err(WarpError::Io)
}

async fn negotiate(stream: &mut TcpStream, proxy: &Socks5Path) -> Result<()> {
    let mut methods = vec![0x00u8]; // no-auth
    if proxy.auth.is_some() {
        methods.push(0x02); // username/password
    }
    let mut greet = Vec::with_capacity(2 + methods.len());
    greet.push(0x05);
    greet.push(methods.len() as u8);
    greet.extend_from_slice(&methods);
    stream.write_all(&greet).await.map_err(WarpError::Io)?;
    let mut reply = [0u8; 2];
    stream.read_exact(&mut reply).await.map_err(WarpError::Io)?;
    if reply[0] != 0x05 {
        return Err(WarpError::Transport("not a SOCKS5 server".into()));
    }
    match reply[1] {
        0x00 => Ok(()),
        0x02 => {
            let Some(auth) = proxy.auth.as_ref() else {
                return Err(WarpError::Transport(
                    "socks5 proxy demands USER/PASS but the path has no credentials".into(),
                ));
            };
            if auth.username.len() > 255 || auth.password.len() > 255 {
                return Err(WarpError::Transport(
                    "socks5 credentials exceed 255 bytes".into(),
                ));
            }
            let mut msg = Vec::with_capacity(3 + auth.username.len() + auth.password.len());
            msg.push(0x01);
            msg.push(auth.username.len() as u8);
            msg.extend_from_slice(auth.username.as_bytes());
            msg.push(auth.password.len() as u8);
            msg.extend_from_slice(auth.password.as_bytes());
            stream.write_all(&msg).await.map_err(WarpError::Io)?;
            let mut auth_reply = [0u8; 2];
            stream
                .read_exact(&mut auth_reply)
                .await
                .map_err(WarpError::Io)?;
            if auth_reply[1] != 0x00 {
                return Err(WarpError::Transport("socks5 auth failed".into()));
            }
            Ok(())
        }
        other => Err(WarpError::Transport(format!(
            "socks5 auth method {other:#04x} rejected"
        ))),
    }
}

async fn associate(stream: &mut TcpStream) -> Result<SocketAddr> {
    // VER=5 CMD=UDP_ASSOCIATE RSV=0 ATYP=IPv4 0.0.0.0:0
    let request = [0x05, 0x03, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    stream.write_all(&request).await.map_err(WarpError::Io)?;
    let mut header = [0u8; 4];
    stream
        .read_exact(&mut header)
        .await
        .map_err(WarpError::Io)?;
    if header[0] != 0x05 || header[1] != 0x00 {
        return Err(WarpError::Transport(format!(
            "socks5 udp associate failed: ver={} rep={}",
            header[0], header[1]
        )));
    }
    match header[3] {
        0x01 => {
            let mut addr = [0u8; 6];
            stream.read_exact(&mut addr).await.map_err(WarpError::Io)?;
            let ip = Ipv4Addr::new(addr[0], addr[1], addr[2], addr[3]);
            let port = u16::from_be_bytes([addr[4], addr[5]]);
            Ok(SocketAddr::new(IpAddr::V4(ip), port))
        }
        0x04 => {
            let mut addr = [0u8; 18];
            stream.read_exact(&mut addr).await.map_err(WarpError::Io)?;
            let mut octets = [0u8; 16];
            octets.copy_from_slice(&addr[..16]);
            let port = u16::from_be_bytes([addr[16], addr[17]]);
            Ok(SocketAddr::new(IpAddr::V6(Ipv6Addr::from(octets)), port))
        }
        0x03 => {
            let mut len = [0u8; 1];
            stream.read_exact(&mut len).await.map_err(WarpError::Io)?;
            let mut name = vec![0u8; len[0] as usize];
            stream.read_exact(&mut name).await.map_err(WarpError::Io)?;
            let host = String::from_utf8(name)
                .map_err(|_| WarpError::Transport("socks5 relay host is not UTF-8".into()))?;
            let mut port = [0u8; 2];
            stream.read_exact(&mut port).await.map_err(WarpError::Io)?;
            resolve_addr(&host, u16::from_be_bytes(port)).await
        }
        other => Err(WarpError::Transport(format!(
            "socks5 udp associate: unknown ATYP {other:#04x}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv6Addr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct MockSocks {
        control: SocketAddr,
        relay: SocketAddr,
        connections: Arc<AtomicUsize>,
        require_auth: Option<(String, String)>,
    }

    impl MockSocks {
        async fn start(close_first: bool, require_auth: Option<(String, String)>) -> Self {
            Self::try_start("127.0.0.1:0", close_first, require_auth)
                .await
                .expect("IPv4 loopback relay")
        }

        async fn try_start(
            relay_bind: &str,
            close_first: bool,
            require_auth: Option<(String, String)>,
        ) -> Option<Self> {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let control = listener.local_addr().unwrap();
            let relay_socket = UdpSocket::bind(relay_bind).await.ok()?;
            let relay = relay_socket.local_addr().unwrap();
            let connections = Arc::new(AtomicUsize::new(0));
            let auth = require_auth.clone();

            let conns = connections.clone();
            tokio::spawn(async move {
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        return;
                    };
                    let index = conns.fetch_add(1, Ordering::SeqCst);
                    let auth = auth.clone();
                    tokio::spawn(async move {
                        let mut head = [0u8; 2];
                        if stream.read_exact(&mut head).await.is_err() || head[0] != 0x05 {
                            return;
                        }
                        let mut methods = vec![0u8; head[1] as usize];
                        if stream.read_exact(&mut methods).await.is_err() {
                            return;
                        }
                        let want_auth = auth.is_some();
                        if want_auth {
                            if !methods.contains(&0x02) {
                                return;
                            }
                            stream.write_all(&[0x05, 0x02]).await.ok();
                            let mut sub = [0u8; 2];
                            if stream.read_exact(&mut sub).await.is_err() || sub[0] != 0x01 {
                                return;
                            }
                            let mut user = vec![0u8; sub[1] as usize];
                            if stream.read_exact(&mut user).await.is_err() {
                                return;
                            }
                            let mut plen = [0u8; 1];
                            if stream.read_exact(&mut plen).await.is_err() {
                                return;
                            }
                            let mut pass = vec![0u8; plen[0] as usize];
                            if stream.read_exact(&mut pass).await.is_err() {
                                return;
                            }
                            let (want_user, want_pass) = auth.unwrap();
                            let ok = user == want_user.as_bytes() && pass == want_pass.as_bytes();
                            stream
                                .write_all(&[0x01, if ok { 0x00 } else { 0x01 }])
                                .await
                                .ok();
                            if !ok {
                                return;
                            }
                        } else {
                            stream.write_all(&[0x05, 0x00]).await.ok();
                        }
                        let mut header = [0u8; 4];
                        if stream.read_exact(&mut header).await.is_err() || header[1] != 0x03 {
                            return;
                        }
                        let mut extra = match header[3] {
                            0x01 => vec![0u8; 6],
                            0x04 => vec![0u8; 18],
                            0x03 => {
                                let mut len = [0u8; 1];
                                if stream.read_exact(&mut len).await.is_err() {
                                    return;
                                }
                                vec![0u8; len[0] as usize + 2]
                            }
                            _ => return,
                        };
                        if stream.read_exact(&mut extra).await.is_err() {
                            return;
                        }
                        let reply = socks_reply(relay);
                        if stream.write_all(&reply).await.is_err() {
                            return;
                        }
                        if close_first && index == 0 {
                            tokio::time::sleep(Duration::from_millis(80)).await;
                            return;
                        }
                        // Hold the association open until the client closes.
                        let mut buf = [0u8; 64];
                        loop {
                            match stream.read(&mut buf).await {
                                Ok(0) | Err(_) => return,
                                Ok(_) => {}
                            }
                        }
                    });
                }
            });

            tokio::spawn(async move {
                let mut buf = vec![0u8; MAX_DATAGRAM];
                loop {
                    let Ok((n, from)) = relay_socket.recv_from(&mut buf).await else {
                        return;
                    };
                    if n > 0 {
                        let _ = relay_socket.send_to(&buf[..n], from).await;
                    }
                }
            });

            Some(Self {
                control,
                relay,
                connections,
                require_auth,
            })
        }

        fn path(&self) -> Socks5Path {
            let auth = self
                .require_auth
                .as_ref()
                .map(|(user, pass)| crate::path::Socks5Auth {
                    username: user.clone(),
                    password: pass.clone(),
                });
            Socks5Path {
                server: "127.0.0.1".into(),
                port: self.control.port(),
                auth,
            }
        }
    }

    fn socks_reply(relay: SocketAddr) -> Vec<u8> {
        let mut reply = vec![0x05, 0x00, 0x00];
        match relay.ip() {
            IpAddr::V4(ip) => {
                reply.push(0x01);
                reply.extend_from_slice(&ip.octets());
            }
            IpAddr::V6(ip) => {
                reply.push(0x04);
                reply.extend_from_slice(&ip.octets());
            }
        }
        reply.extend_from_slice(&relay.port().to_be_bytes());
        reply
    }

    /// WireGuard handshake initiation shape: 148 bytes, type 1 in front.
    fn payload() -> [u8; 148] {
        let mut out = [0u8; 148];
        out[0] = 1;
        for (i, byte) in out.iter_mut().enumerate().skip(1) {
            *byte = (i % 251) as u8;
        }
        out
    }

    async fn round_trip(transport: &mut Socks5Transport) {
        let datagram = payload();
        transport.send(&datagram).await.unwrap();
        let mut buf = [0u8; 512];
        let n = tokio::time::timeout(Duration::from_secs(2), transport.recv(&mut buf))
            .await
            .expect("recv timed out")
            .expect("recv");
        assert_eq!(&buf[..n], datagram);
    }

    #[tokio::test]
    async fn round_trips_ipv4_target_and_reports_source() {
        let mock = MockSocks::start(false, None).await;
        let target = EndpointTarget::parse("162.159.192.10:2408").unwrap();
        let mut transport = Socks5Transport::open(&mock.path(), target, Duration::from_secs(2))
            .await
            .unwrap();
        round_trip(&mut transport).await;
        assert_eq!(
            transport.last_source(),
            Some("162.159.192.10".parse::<IpAddr>().unwrap())
        );
        assert_eq!(mock.relay, transport.relay());
    }

    #[tokio::test]
    async fn round_trips_ipv6_target() {
        let mock = MockSocks::start(false, None).await;
        let target = EndpointTarget::parse("[2606:4700:110::1]:2408").unwrap();
        let mut transport = Socks5Transport::open(&mock.path(), target, Duration::from_secs(2))
            .await
            .unwrap();
        round_trip(&mut transport).await;
        assert_eq!(
            transport.last_source(),
            Some(IpAddr::V6(Ipv6Addr::new(
                0x2606, 0x4700, 0x110, 0, 0, 0, 0, 1
            )))
        );
    }

    #[tokio::test]
    async fn authenticates_with_user_password() {
        let mock = MockSocks::start(false, Some(("user".into(), "pass".into()))).await;
        let target = EndpointTarget::parse("162.159.192.1:2408").unwrap();
        let mut transport = Socks5Transport::open(&mock.path(), target, Duration::from_secs(2))
            .await
            .unwrap();
        round_trip(&mut transport).await;
    }

    #[tokio::test]
    async fn round_trips_through_an_ipv6_relay() {
        let Some(mock) = MockSocks::try_start("[::1]:0", false, None).await else {
            // IPv6 loopback disabled on this host; the endpoint-family test
            // above still covers ATYP=0x04 encoding.
            return;
        };
        let target = EndpointTarget::parse("162.159.192.1:2408").unwrap();
        let mut transport = Socks5Transport::open(&mock.path(), target, Duration::from_secs(2))
            .await
            .unwrap();
        round_trip(&mut transport).await;
        assert_eq!(transport.relay(), mock.relay);
        assert!(transport.relay().is_ipv6());
    }

    #[tokio::test]
    async fn re_associates_when_the_control_connection_closes() {
        let mock = MockSocks::start(true, None).await;
        let target = EndpointTarget::parse("162.159.192.1:2408").unwrap();
        let mut transport = Socks5Transport::open(&mock.path(), target, Duration::from_secs(2))
            .await
            .unwrap();
        // Let the mock drop the first association before the first recv.
        tokio::time::sleep(Duration::from_millis(160)).await;
        round_trip(&mut transport).await;
        assert!(
            mock.connections.load(Ordering::SeqCst) >= 2,
            "transport did not re-associate: {} connections",
            mock.connections.load(Ordering::SeqCst)
        );
    }

    #[test]
    fn rfc1928_address_encoding_round_trips() {
        for target in [
            EndpointTarget::Ip("162.159.192.10:2408".parse().unwrap()),
            EndpointTarget::Ip("[2606:4700:110::1]:2408".parse().unwrap()),
            EndpointTarget::Host {
                host: "engage.cloudflareclient.com".into(),
                port: 2408,
            },
        ] {
            let mut encoded = Vec::new();
            append_addr(&mut encoded, &target).unwrap();
            let (parsed, consumed) = parse_addr(&encoded).unwrap();
            assert_eq!(consumed, encoded.len());
            match &target {
                EndpointTarget::Ip(addr) => {
                    assert_eq!(parsed.ip, Some(addr.ip()));
                    assert_eq!(parsed.port, addr.port());
                }
                EndpointTarget::Host { port, .. } => {
                    assert_eq!(parsed.ip, None);
                    assert_eq!(parsed.port, *port);
                }
            }
        }
    }
}
