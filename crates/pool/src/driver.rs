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

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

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
    /// Cached egress metadata, so a failed replacement can restore the
    /// last known answer without re-probing the old stack.
    pub colo: Option<String>,
    pub endpoint: Option<String>,
    pub generation: u64,
    pub managed: bool,
    /// The previous identity failed repeatedly; the driver must bind a
    /// different account instead of pinning `account` again.
    pub avoid_account: bool,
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

    /// The identity directory the driver actually bound to `slot`, when the
    /// driver owns account selection. The manager publishes this as the
    /// lane's account instead of inventing placeholder ids.
    fn bound_account(&self, _slot: usize) -> Option<String> {
        None
    }

    /// Number of identities the driver can still hand out (Go `/stats`
    /// `spares`). `None` means the driver has no account reserve of its own.
    fn spare_accounts(&self) -> Option<usize> {
        None
    }

    /// Total registered identities, used to cap `pool.size` to what can
    /// actually be bound. `None` = accounts are not driver-owned.
    fn registered_accounts(&self) -> Option<usize> {
        None
    }

    /// True when account selection belongs to the driver (WARP identities on
    /// disk); the manager then never fabricates `acct-NN` placeholders.
    fn owns_accounts(&self) -> bool {
        false
    }

    /// Whether the driver still has a live runtime for this slot. The health
    /// pass starts a lane that has no runtime and probes one that has.
    fn lane_running(&self, _slot: usize) -> bool {
        true
    }

    /// The shaped gate answered 429 for this lane. Identity-owning drivers
    /// use this to score the bound profile/egress and prefer a fresher one
    /// on the next redraw. Default is a no-op for drivers without profiles.
    fn note_gate_refused(&self, _lane: &LaneRuntime) {}

    /// The shaped gate admitted this lane (200). Drivers may clear failure
    /// streaks here; default is a no-op.
    fn note_gate_ok(&self, _lane: &LaneRuntime) {}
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

/// Blocking egress probe run through a lane's own proxy front. Used by
/// [`StaticDriver`]; tests inject their own function so the suite never
/// touches the network.
pub type StaticProbeFn = Arc<dyn Fn(&LaneRuntime) -> Result<ProbeInfo, String> + Send + Sync>;

/// Externally managed fronts (mihomo listeners, VPN tunnels, static relay
/// lines). Health is measured THROUGH the configured front, never inferred
/// from a configured address: a front that is not serving must not stay `up`.
/// A missing `public_ip` is not fatal — a successful probe discovers it.
#[derive(Clone)]
pub struct StaticDriver {
    probe: StaticProbeFn,
}

impl std::fmt::Debug for StaticDriver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StaticDriver").finish_non_exhaustive()
    }
}

impl Default for StaticDriver {
    fn default() -> Self {
        Self::new()
    }
}

impl StaticDriver {
    pub fn new() -> Self {
        Self {
            probe: Arc::new(probe_through_front),
        }
    }

    /// Test seam: replace the network probe with a deterministic function.
    pub fn with_probe(probe: StaticProbeFn) -> Self {
        Self { probe }
    }

    fn info_for(&self, lane: &LaneRuntime) -> Result<ProbeInfo, String> {
        (self.probe)(lane).map_err(|err| {
            format!(
                "static lane {} front {} probe failed: {err}",
                lane.slot, lane.proxy
            )
        })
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

/// Real egress probe: HTTP forward-proxy request when the lane has a distinct
/// HTTP front, otherwise a SOCKS5 CONNECT through the lane's SOCKS front.
/// Both paths go through the front the pool hands clients, so a dead or
/// bypassing front cannot masquerade as a healthy egress.
fn probe_through_front(lane: &LaneRuntime) -> Result<ProbeInfo, String> {
    let timeout = Duration::from_secs(5);
    let http_addr = proxy_addr(&lane.proxy);
    let socks_addr = lane.socks.trim();
    let raw = if !http_addr.is_empty() && http_addr != socks_addr {
        http_proxy_get(&http_addr, timeout)?
    } else if !socks_addr.is_empty() {
        socks_http_get(socks_addr, timeout)?
    } else {
        return Err("lane has neither an HTTP nor a SOCKS front".into());
    };
    parse_trace(&raw)
}

fn proxy_addr(proxy: &str) -> String {
    let value = proxy.trim();
    let value = value
        .strip_prefix("http://")
        .or_else(|| value.strip_prefix("https://"))
        .unwrap_or(value);
    value.trim_end_matches('/').to_string()
}

fn connect_with_timeout(addr: &str, timeout: Duration) -> Result<TcpStream, String> {
    let addrs: Vec<SocketAddr> = addr
        .to_socket_addrs()
        .map_err(|e| format!("resolve {addr}: {e}"))?
        .collect();
    let mut last = None;
    for socket in addrs {
        match TcpStream::connect_timeout(&socket, timeout) {
            Ok(stream) => {
                stream
                    .set_read_timeout(Some(timeout))
                    .map_err(|e| e.to_string())?;
                stream
                    .set_write_timeout(Some(timeout))
                    .map_err(|e| e.to_string())?;
                stream.set_nodelay(true).ok();
                return Ok(stream);
            }
            Err(e) => last = Some(e),
        }
    }
    Err(format!(
        "connect {addr}: {}",
        last.map(|e| e.to_string())
            .unwrap_or_else(|| "no address".into())
    ))
}

fn read_http_response(stream: &mut TcpStream) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(4096);
    let mut buf = [0u8; 4096];
    loop {
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                out.extend_from_slice(&buf[..n]);
                if out.len() > 256 * 1024 {
                    return Err("probe response too large".into());
                }
                if let Some(split) = out.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&out[..split]);
                    let mut lines = head.lines();
                    let status = lines
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .and_then(|code| code.parse::<u16>().ok())
                        .unwrap_or(0);
                    if status != 200 {
                        return Err(format!("front returned HTTP {status}"));
                    }
                    // Content-Length framing is what both CF trace and proxies
                    // use; if absent, the read timeout terminates the body.
                    let length = lines
                        .filter_map(|line| line.split_once(':'))
                        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                        .and_then(|(_, value)| value.trim().parse::<usize>().ok());
                    if let Some(length) = length {
                        while out.len() < split + 4 + length {
                            match stream.read(&mut buf) {
                                Ok(0) => break,
                                Ok(n) => out.extend_from_slice(&buf[..n]),
                                Err(_) => break,
                            }
                        }
                        out.truncate((split + 4 + length).min(out.len()));
                    }
                    return Ok(out);
                }
            }
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                break
            }
            Err(e) => return Err(format!("read probe response: {e}")),
        }
    }
    if out.is_empty() {
        return Err("front returned no response".into());
    }
    Ok(out)
}

fn http_proxy_get(proxy: &str, timeout: Duration) -> Result<Vec<u8>, String> {
    let mut stream = connect_with_timeout(proxy, timeout)?;
    let request = "GET http://www.cloudflare.com/cdn-cgi/trace HTTP/1.1\r\n\
                   Host: www.cloudflare.com\r\n\
                   User-Agent: wrouter-probe\r\n\
                   Accept: */*\r\nConnection: close\r\n\r\n";
    stream
        .write_all(request.as_bytes())
        .map_err(|e| format!("write probe request: {e}"))?;
    read_http_response(&mut stream)
}

fn socks_http_get(proxy: &str, timeout: Duration) -> Result<Vec<u8>, String> {
    let mut stream = connect_with_timeout(proxy, timeout)?;
    stream
        .write_all(&[5, 1, 0])
        .map_err(|e| format!("socks greeting: {e}"))?;
    let mut greeting = [0u8; 2];
    stream
        .read_exact(&mut greeting)
        .map_err(|e| format!("socks greeting reply: {e}"))?;
    if greeting != [5, 0] {
        return Err(format!("socks front refused no-auth ({greeting:?})"));
    }
    let host = b"www.cloudflare.com";
    let mut request = vec![5u8, 1, 0, 3, host.len() as u8];
    request.extend_from_slice(host);
    request.extend_from_slice(&80u16.to_be_bytes());
    stream
        .write_all(&request)
        .map_err(|e| format!("socks connect: {e}"))?;
    let mut reply = [0u8; 10];
    stream
        .read_exact(&mut reply)
        .map_err(|e| format!("socks connect reply: {e}"))?;
    if reply[0] != 5 || reply[1] != 0 {
        return Err(format!("socks front CONNECT failed: {}", reply[1]));
    }
    let get = "GET /cdn-cgi/trace HTTP/1.1\r\nHost: www.cloudflare.com\r\n\
               User-Agent: wrouter-probe\r\nAccept: */*\r\nConnection: close\r\n\r\n";
    stream
        .write_all(get.as_bytes())
        .map_err(|e| format!("write probe request: {e}"))?;
    read_http_response(&mut stream)
}

fn parse_trace(raw: &[u8]) -> Result<ProbeInfo, String> {
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| "incomplete HTTP response".to_string())?;
    let head = String::from_utf8_lossy(&raw[..split]);
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or(0);
    if status != 200 {
        return Err(format!("trace HTTP status {status}"));
    }
    let body = String::from_utf8_lossy(&raw[split + 4..]);
    let mut info = ProbeInfo::default();
    for line in body.lines() {
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        match key.trim() {
            "ip" => info.public_ip = Some(value.trim().to_string()),
            "colo" => info.colo = Some(value.trim().to_string()),
            "loc" => info.country = Some(value.trim().to_string()),
            _ => {}
        }
    }
    if info.public_ip.as_deref().unwrap_or("").is_empty() {
        return Err("trace had no ip field".into());
    }
    Ok(info)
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
            colo: None,
            endpoint: None,
            generation: 1,
            managed: true,
            avoid_account: false,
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
    fn static_probes_the_front_and_discovers_a_missing_ip() {
        let driver = StaticDriver::with_probe(Arc::new(|_lane| {
            Ok(ProbeInfo {
                public_ip: Some("198.51.100.7".into()),
                colo: Some("KIV".into()),
                ..ProbeInfo::default()
            })
        }));
        let info = driver.start(&rt(None)).unwrap();
        assert_eq!(info.public_ip.as_deref(), Some("198.51.100.7"));
    }

    #[test]
    fn static_probe_failure_marks_the_lane_down_with_reason() {
        let driver = StaticDriver::with_probe(Arc::new(|_lane| Err("front refused".into())));
        let err = driver.start(&rt(Some("203.0.113.9"))).unwrap_err();
        assert!(err.contains("front refused"), "{err}");
        assert!(err.contains("static lane 3"), "{err}");
    }

    #[test]
    fn trace_body_parser_is_shared_by_http_and_socks_probes() {
        let raw = b"HTTP/1.1 200 OK\r\nContent-Length: 40\r\n\r\nip=2a09:bac5:48f5:682::a6:f\ncolo=KIV\nloc=MD\n";
        let info = parse_trace(raw).unwrap();
        assert_eq!(info.public_ip.as_deref(), Some("2a09:bac5:48f5:682::a6:f"));
        assert_eq!(info.colo.as_deref(), Some("KIV"));
        assert_eq!(info.country.as_deref(), Some("MD"));
        assert!(parse_trace(b"HTTP/1.1 502 Bad Gateway\r\n\r\n").is_err());
    }
}
