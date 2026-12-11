//! One WARP lane: tunnel + userspace stack + two local proxy fronts.
//!
//! A lane is the unit `rr-pool` starts, probes, stops and rotates. Rotation
//! rebuilds the WireGuard handshake on the same account (a new handshake
//! draws a new WARP `/64`), which is the cheap fresh-window lever the Go
//! stand uses.

use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::Serialize;
use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tracing::{debug, info};

use crate::account::Identity;
use crate::error::{Result, WarpError};
use crate::netstack::{self, DialFn, NetStackHandle};

#[derive(Clone, Debug)]
pub struct LaneConfig {
    pub account_dir: PathBuf,
    pub socks_addr: SocketAddr,
    pub http_addr: SocketAddr,
    /// Override WARP endpoint (`host:port`). Empty/None uses the registration
    /// endpoint, then [`LaneConfig::endpoints`], then the built-in anycast
    /// candidates.
    pub endpoint: Option<String>,
    /// Extra candidate endpoints from config/scan results, tried before the
    /// built-in anycast list.
    pub endpoints: Vec<String>,
    pub mtu: usize,
    /// Per-direction smoltcp TCP window. Two buffers are allocated per
    /// *active* connection; idle lanes allocate none.
    pub tcp_buffer: usize,
    /// Hard cap on concurrently proxied connections for this lane. The cap
    /// bounds worst-case stack memory (`tcp_buffer` x2 plus channels per
    /// connection) even if the pool's own accounting drifts.
    pub max_connections: usize,
    pub handshake_timeout: Duration,
    pub dial_timeout: Duration,
    pub probe_timeout: Duration,
    /// Reject a probe whose egress is not IPv6 (the Go stand behaves this way:
    /// the quota unit is the IPv6 /64 and ai-router drops lanes without it).
    pub require_ipv6: bool,
    pub bind_attempts: u32,
    pub bind_retry_delay: Duration,
}

impl LaneConfig {
    pub fn new(
        account_dir: impl Into<PathBuf>,
        socks_addr: SocketAddr,
        http_addr: SocketAddr,
    ) -> Self {
        Self {
            account_dir: account_dir.into(),
            socks_addr,
            http_addr,
            endpoint: None,
            endpoints: Vec::new(),
            mtu: 1280,
            tcp_buffer: 64 * 1024,
            max_connections: 256,
            handshake_timeout: Duration::from_secs(12),
            dial_timeout: Duration::from_secs(20),
            probe_timeout: Duration::from_secs(10),
            require_ipv6: true,
            bind_attempts: 10,
            bind_retry_delay: Duration::from_millis(200),
        }
    }
}

/// What a successful probe learned about the lane's egress.
#[derive(Clone, Debug, Default, Serialize)]
pub struct EgressInfo {
    pub public_ip: Option<String>,
    /// First four hextets of an IPv6 egress in `xxxx:xxxx:xxxx:xxxx::/64`
    /// form. This is the quota group the opencode family counts.
    pub group64: Option<String>,
    pub colo: Option<String>,
    pub country: Option<String>,
    pub warp: Option<bool>,
    pub endpoint: Option<String>,
    pub latency_ms: u64,
    pub handshake_ms: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct LaneStatus {
    pub socks_addr: String,
    pub http_addr: String,
    pub endpoint: String,
    pub alive: bool,
    pub last_egress: Option<EgressInfo>,
}

struct LaneRuntime {
    stack: NetStackHandle,
    socks_addr: SocketAddr,
    http_addr: SocketAddr,
    stack_task: JoinHandle<()>,
    front_tasks: Vec<JoinHandle<()>>,
}

impl LaneRuntime {
    fn abort(&self) {
        for task in &self.front_tasks {
            task.abort();
        }
        self.stack_task.abort();
    }
}

pub struct WarpLane {
    cfg: LaneConfig,
    identity: Arc<Identity>,
    runtime: Option<LaneRuntime>,
    last_egress: Mutex<Option<EgressInfo>>,
}

impl WarpLane {
    /// Start a lane: handshake, smoltcp stack, SOCKS5 + HTTP listeners.
    ///
    /// The fronts bind before this returns, so their addresses are usable
    /// immediately. The egress address is not probed here; call
    /// [`WarpLane::probe`] for that (the synchronous driver does it as part
    /// of its `start`).
    pub async fn start(cfg: LaneConfig) -> Result<Self> {
        let identity = Arc::new(Identity::load(&cfg.account_dir)?);
        let runtime = start_runtime(&cfg, &identity).await?;
        Ok(Self {
            cfg,
            identity,
            runtime: Some(runtime),
            last_egress: Mutex::new(None),
        })
    }

    pub fn socks_addr(&self) -> Option<SocketAddr> {
        self.runtime.as_ref().map(|r| r.socks_addr)
    }

    pub fn http_addr(&self) -> Option<SocketAddr> {
        self.runtime.as_ref().map(|r| r.http_addr)
    }

    pub fn account_dir(&self) -> &std::path::Path {
        &self.cfg.account_dir
    }

    pub fn is_alive(&self) -> bool {
        self.runtime
            .as_ref()
            .map(|r| r.stack.is_alive())
            .unwrap_or(false)
    }

    /// Probe the real egress through the tunnel. Uses Cloudflare's plain-HTTP
    /// trace page: it returns `ip=`, `colo=`, `loc=` and `warp=on|off` in one
    /// request, so IPv6 address, colo and mode are measured together.
    pub async fn probe(&self) -> Result<EgressInfo> {
        let runtime = self.runtime.as_ref().ok_or(WarpError::Stopped)?;
        if !runtime.stack.is_alive() {
            return Err(WarpError::Stopped);
        }
        let started = Instant::now();
        // Dial the trace endpoint by IPv6 literal first: no host resolver and
        // no A-record fallback can stall the health check, and the egress is
        // guaranteed to be the IPv6 path the pool accounts in /64 units.
        const TRACE_IP: Ipv6Addr = Ipv6Addr::new(0x2606, 0x4700, 0x4700, 0, 0, 0, 0, 0x1111);
        let raw = match runtime
            .stack
            .http_get_addr(
                IpAddr::V6(TRACE_IP),
                "cloudflare.com",
                80,
                "/cdn-cgi/trace",
                self.cfg.probe_timeout,
            )
            .await
        {
            Ok(raw) => raw,
            Err(ip_error) => runtime
                .stack
                .http_get(
                    "www.cloudflare.com",
                    80,
                    "/cdn-cgi/trace",
                    self.cfg.probe_timeout,
                )
                .await
                .map_err(|e| WarpError::Probe(format!("trace (ip: {ip_error}; dns: {e})")))?,
        };
        let body = http_body(&raw)?;
        let mut info = parse_trace(&body);
        if info.public_ip.is_none() {
            // Fallback: plain IP echo. The address is the finding; colo stays
            // unknown, which the pool tolerates.
            let raw = runtime
                .stack
                .http_get("ifconfig.me", 80, "/ip", self.cfg.probe_timeout)
                .await
                .map_err(|e| WarpError::Probe(format!("ip echo: {e}")))?;
            let body = http_body(&raw)?;
            let ip = String::from_utf8_lossy(&body).trim().to_string();
            if !ip.is_empty() {
                info.public_ip = Some(ip);
            }
        }
        let public_ip = info
            .public_ip
            .clone()
            .ok_or_else(|| WarpError::Probe("trace had no ip field".into()))?;
        info.group64 = group64(&public_ip);
        if self.cfg.require_ipv6 && info.group64.is_none() {
            return Err(WarpError::Probe(format!(
                "egress {:?} is not IPv6 (no /64 quota unit)",
                info.public_ip
            )));
        }
        info.endpoint = Some(runtime.stack.endpoint().to_string());
        info.handshake_ms = runtime.stack.handshake_ms();
        info.latency_ms = started.elapsed().as_millis() as u64;
        if let Ok(mut slot) = self.last_egress.lock() {
            *slot = Some(info.clone());
        }
        Ok(info)
    }

    pub fn status(&self) -> LaneStatus {
        LaneStatus {
            socks_addr: self.socks_addr().map(|a| a.to_string()).unwrap_or_default(),
            http_addr: self.http_addr().map(|a| a.to_string()).unwrap_or_default(),
            endpoint: self
                .runtime
                .as_ref()
                .map(|r| r.stack.endpoint().to_string())
                .unwrap_or_default(),
            alive: self.is_alive(),
            last_egress: self.last_egress.lock().ok().and_then(|e| e.clone()),
        }
    }

    /// Re-handshake on the same account and rebind the fronts. This is the
    /// redraw/retunnel lever from the Go stand; the account identity is
    /// preserved but the WARP `/64` is usually fresh.
    pub async fn rotate(&mut self) -> Result<EgressInfo> {
        if let Some(runtime) = self.runtime.take() {
            runtime.abort();
        }
        // Give TIME_WAIT listeners a moment before rebinding the same ports.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let runtime = start_runtime(&self.cfg, &self.identity).await?;
        self.runtime = Some(runtime);
        self.probe().await
    }

    /// Stop the stack and fronts. Safe to call twice / after a failed rotate.
    pub async fn stop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.abort();
        }
    }

    /// Replace the account used for the next start/rotate. The current lane is
    /// untouched until `rotate`/`stop`.
    pub fn set_account_dir(&mut self, dir: impl Into<PathBuf>) -> Result<()> {
        let dir = dir.into();
        let identity = Identity::load(&dir)?;
        self.identity = Arc::new(identity);
        self.cfg.account_dir = dir;
        Ok(())
    }
}

impl Drop for WarpLane {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.abort();
        }
    }
}

async fn start_runtime(cfg: &LaneConfig, identity: &Identity) -> Result<LaneRuntime> {
    let connected = crate::transport::connect_with(
        identity,
        cfg.endpoint.as_deref(),
        &cfg.endpoints,
        cfg.handshake_timeout,
    )
    .await?;
    debug!(
        endpoint = %connected.endpoint,
        handshake_ms = connected.handshake.as_millis() as u64,
        "WARP handshake complete"
    );
    let (stack, stack_task) = netstack::spawn(
        identity,
        connected.tunn,
        connected.udp,
        cfg.mtu,
        cfg.tcp_buffer,
        cfg.dial_timeout,
        cfg.max_connections,
        connected.handshake.as_millis() as u64,
        connected.endpoint.clone(),
    )?;

    let socks_listener = bind_with_retry(cfg.socks_addr, cfg.bind_attempts, cfg.bind_retry_delay)
        .await
        .map_err(|e| WarpError::Front(format!("socks bind {}: {e}", cfg.socks_addr)))?;
    let socks_addr = socks_listener.local_addr()?;
    let http_listener =
        match bind_with_retry(cfg.http_addr, cfg.bind_attempts, cfg.bind_retry_delay).await {
            Ok(listener) => listener,
            Err(e) => {
                stack_task.abort();
                return Err(WarpError::Front(format!(
                    "http bind {}: {e}",
                    cfg.http_addr
                )));
            }
        };
    let http_addr = http_listener.local_addr()?;

    let dial: DialFn = {
        let stack = stack.clone();
        Arc::new(move |host: String, port: u16| {
            let stack = stack.clone();
            Box::pin(async move { stack.dial(host, port).await })
        })
    };
    let socks_task = crate::proxy::spawn_socks5(socks_listener, dial.clone());
    let http_task = crate::proxy::spawn_http(http_listener, dial);

    info!(socks = %socks_addr, http = %http_addr, "warp lane fronts bound");
    Ok(LaneRuntime {
        stack,
        socks_addr,
        http_addr,
        stack_task,
        front_tasks: vec![socks_task, http_task],
    })
}

fn bind_reuse(addr: SocketAddr) -> std::io::Result<TcpListener> {
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    socket.set_reuse_address(true)?;
    socket.bind(&addr.into())?;
    socket.listen(1024)?;
    socket.set_nonblocking(true)?;
    let listener: std::net::TcpListener = socket.into();
    TcpListener::from_std(listener)
}

async fn bind_with_retry(
    addr: SocketAddr,
    attempts: u32,
    retry_delay: Duration,
) -> std::io::Result<TcpListener> {
    let attempts = attempts.max(1);
    let mut last = None;
    for attempt in 0..attempts {
        match bind_reuse(addr) {
            Ok(listener) => return Ok(listener),
            Err(e) => {
                last = Some(e);
                if attempt + 1 < attempts {
                    tokio::time::sleep(retry_delay).await;
                }
            }
        }
    }
    Err(last.unwrap_or_else(|| std::io::Error::other("bind failed")))
}

fn http_body(raw: &[u8]) -> Result<Vec<u8>> {
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| WarpError::Probe("incomplete HTTP response".into()))?;
    let head = String::from_utf8_lossy(&raw[..split]);
    let status: u16 = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    if status != 200 {
        return Err(WarpError::Probe(format!("trace HTTP status {status}")));
    }
    Ok(raw[split + 4..].to_vec())
}

fn parse_trace(body: &[u8]) -> EgressInfo {
    let text = String::from_utf8_lossy(body);
    let mut info = EgressInfo::default();
    for line in text.lines() {
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        match key.trim() {
            "ip" => info.public_ip = Some(value.trim().to_string()),
            "colo" => info.colo = Some(value.trim().to_string()),
            "loc" => info.country = Some(value.trim().to_string()),
            "warp" => info.warp = Some(value.trim().eq_ignore_ascii_case("on")),
            _ => {}
        }
    }
    info
}

/// The `/64` quota group of an IPv6 egress; `None` for IPv4-only egresses.
pub fn group64(ip: &str) -> Option<String> {
    let addr: Ipv6Addr = ip.parse().ok()?;
    if addr.is_loopback() || addr.is_unspecified() {
        return None;
    }
    let s = addr.segments();
    Some(format!("{:x}:{:x}:{:x}:{:x}::/64", s[0], s[1], s[2], s[3]))
}

/// Parse a public address for callers that want a typed value.
pub fn parse_public_ip(info: &EgressInfo) -> Option<IpAddr> {
    info.public_ip.as_deref()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group64_masks_lower_64_bits() {
        assert_eq!(
            group64("2a09:bac5:48f5:682::a6:f").as_deref(),
            Some("2a09:bac5:48f5:682::/64")
        );
        assert_eq!(group64("62.221.64.128"), None);
    }

    #[test]
    fn trace_parser_keeps_all_fields() {
        let body = b"fl=abc\nip=2a09:bac5:48f5:682::a6:f\ncolo=KIV\nloc=MD\nwarp=on\n";
        let info = parse_trace(body);
        assert_eq!(info.public_ip.as_deref(), Some("2a09:bac5:48f5:682::a6:f"));
        assert_eq!(info.colo.as_deref(), Some("KIV"));
        assert_eq!(info.country.as_deref(), Some("MD"));
        assert_eq!(info.warp, Some(true));
    }
}
