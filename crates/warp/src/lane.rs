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
use tokio_util::sync::CancellationToken;
use tracing::{debug, info};

use crate::account::Identity;
use crate::error::{Result, WarpError};
use crate::netstack::{self, DialFn, NetStackHandle};
use crate::path::{PathChoice, PathPolicy, PathSelector, TransportPath};

#[derive(Clone, Debug)]
pub struct LaneConfig {
    pub account_dir: PathBuf,
    pub socks_addr: SocketAddr,
    pub http_addr: SocketAddr,
    /// Operator-pinned WARP endpoint (`host:port`). Authoritative: when set,
    /// no fallback endpoint is tried.
    pub endpoint: Option<String>,
    /// Pool-selected preferred endpoint: tried first, then the fallback list
    /// below. Unlike `endpoint`, a failed handshake continues down fallbacks.
    pub preferred_endpoint: Option<String>,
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
    /// Third-party transport paths for this lane. Empty means direct UDP.
    /// A pool shares one [`PathSelector`] across lanes so assignment is
    /// least-used; without a shared selector each lane gets its own.
    pub paths: Vec<TransportPath>,
    /// Direct-fallback counters and failure cooldown.
    pub path_policy: PathPolicy,
    /// Shared least-used path allocator (the pool driver owns one).
    pub path_selector: Option<Arc<PathSelector>>,
    /// Stable per-lane key for selector state (e.g. `slot-3`). Empty derives
    /// from the account directory.
    pub path_lane_id: String,
    /// Consecutive path failures restored by a caller recreating the lane.
    /// Ignored when a selector owns the lane's counter.
    pub path_fails: u32,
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
            preferred_endpoint: None,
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
            paths: Vec::new(),
            path_policy: PathPolicy::default(),
            path_selector: None,
            path_lane_id: String::new(),
            path_fails: 0,
        }
    }

    /// Stable selector key: the explicit slot id when the pool set one,
    /// otherwise the account directory.
    pub fn path_lane_key(&self) -> String {
        if self.path_lane_id.trim().is_empty() {
            self.account_dir.display().to_string()
        } else {
            self.path_lane_id.clone()
        }
    }

    /// The shared selector when the pool supplied one; otherwise a private
    /// selector over `paths` (single-lane callers/tests).
    fn path_selector(&self) -> Option<Arc<PathSelector>> {
        self.path_selector.clone().or_else(|| {
            if self.paths.is_empty() {
                None
            } else {
                Some(Arc::new(PathSelector::new(
                    self.paths.clone(),
                    self.path_policy.clone(),
                )))
            }
        })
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
    /// Transport path label without credentials (`direct`, `socks5://…`,
    /// `ss:aes-256-gcm@…`).
    pub path: Option<String>,
    /// `true` when the lane is on the direct WARP bind.
    pub direct: Option<bool>,
    pub latency_ms: u64,
    pub handshake_ms: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct LaneStatus {
    pub socks_addr: String,
    pub http_addr: String,
    pub endpoint: String,
    pub alive: bool,
    /// Transport path label without credentials.
    pub path: String,
    /// `true` when the lane runs on direct UDP (including the fallback after
    /// `direct_after_path_fails` consecutive path failures).
    pub direct: bool,
    /// Consecutive path failures for this lane.
    pub path_fails: u32,
    pub last_egress: Option<EgressInfo>,
}

struct LaneRuntime {
    stack: NetStackHandle,
    socks_addr: SocketAddr,
    http_addr: SocketAddr,
    stack_task: JoinHandle<()>,
    front_tasks: Vec<JoinHandle<()>>,
    cancel: CancellationToken,
}

impl LaneRuntime {
    fn abort(&self) {
        // Cancel first so detached per-connection handlers (including ones
        // blocked mid-dial or in a long-lived copy/keepalive) drop their
        // streams and yield the old stack handle.
        self.cancel.cancel();
        for task in &self.front_tasks {
            task.abort();
        }
        self.stack_task.abort();
    }
}

/// A cloneable, lock-free probe handle for one started lane. The driver keeps
/// this beside the lane mutex so a 15 s network probe never blocks stop,
/// redraw or rotate on the same lane. `NetStackHandle` is Arc-backed and its
/// cloned handle observes the same alive flag, so aborting the lane stops an
/// in-flight probe promptly.
#[derive(Clone)]
pub(crate) struct WarpProbe {
    stack: NetStackHandle,
    probe_timeout: Duration,
    require_ipv6: bool,
    path_label: String,
    path_direct: bool,
    last_egress: Arc<Mutex<Option<EgressInfo>>>,
}

impl WarpProbe {
    pub(crate) fn is_alive(&self) -> bool {
        self.stack.is_alive()
    }

    /// Probe the real egress through the tunnel. Uses Cloudflare's plain-HTTP
    /// trace page: it returns `ip=`, `colo=`, `loc=` and `warp=on|off` in one
    /// request, so IPv6 address, colo and mode are measured together.
    pub(crate) async fn probe(&self) -> Result<EgressInfo> {
        if !self.stack.is_alive() {
            return Err(WarpError::Stopped);
        }
        let started = Instant::now();
        // Dial the trace endpoint by IPv6 literal first: no host resolver and
        // no A-record fallback can stall the health check, and the egress is
        // guaranteed to be the IPv6 path the pool accounts in /64 units.
        const TRACE_IP: Ipv6Addr = Ipv6Addr::new(0x2606, 0x4700, 0x4700, 0, 0, 0, 0, 0x1111);
        let raw = match self
            .stack
            .http_get_addr(
                IpAddr::V6(TRACE_IP),
                "cloudflare.com",
                80,
                "/cdn-cgi/trace",
                self.probe_timeout,
            )
            .await
        {
            Ok(raw) => raw,
            Err(ip_error) => self
                .stack
                .http_get(
                    "www.cloudflare.com",
                    80,
                    "/cdn-cgi/trace",
                    self.probe_timeout,
                )
                .await
                .map_err(|e| WarpError::Probe(format!("trace (ip: {ip_error}; dns: {e})")))?,
        };
        let body = http_body(&raw)?;
        let mut info = parse_trace(&body);
        if info.public_ip.is_none() {
            // Fallback: plain IP echo. The address is the finding; colo stays
            // unknown, which the pool tolerates.
            let raw = self
                .stack
                .http_get("ifconfig.me", 80, "/ip", self.probe_timeout)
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
        if self.require_ipv6 && info.group64.is_none() {
            return Err(WarpError::Probe(format!(
                "egress {:?} is not IPv6 (no /64 quota unit)",
                info.public_ip
            )));
        }
        info.endpoint = Some(self.stack.endpoint().to_string());
        info.path = Some(self.path_label.clone());
        info.direct = Some(self.path_direct);
        info.handshake_ms = self.stack.handshake_ms();
        info.latency_ms = started.elapsed().as_millis() as u64;
        if let Ok(mut slot) = self.last_egress.lock() {
            *slot = Some(info.clone());
        }
        Ok(info)
    }
}

pub struct WarpLane {
    cfg: LaneConfig,
    identity: Arc<Identity>,
    runtime: Option<LaneRuntime>,
    last_egress: Arc<Mutex<Option<EgressInfo>>>,
    selector: Option<Arc<PathSelector>>,
    lane_key: String,
    path: PathChoice,
    path_fails: u32,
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
        let lane_key = cfg.path_lane_key();
        let selector = cfg.path_selector();
        let (mut choice, mut path_fails) = match &selector {
            Some(selector) => selector.begin(&lane_key),
            None => (PathChoice::direct(), cfg.path_fails),
        };
        let max_attempts = selector
            .as_ref()
            .map(|selector| selector.max_attempts())
            .unwrap_or(1);
        let mut last_error = None;
        for _ in 0..max_attempts {
            let connect_timeout = path_handshake_timeout(&cfg, &choice.path);
            match start_runtime(&cfg, &identity, &choice.path, connect_timeout).await {
                Ok(runtime) => {
                    if let Some(selector) = &selector {
                        path_fails = selector.success(&lane_key);
                    }
                    info!(
                        path = %choice.label(),
                        direct = choice.is_direct(),
                        path_fails,
                        "warp lane started"
                    );
                    return Ok(Self {
                        cfg,
                        identity,
                        runtime: Some(runtime),
                        last_egress: Arc::new(Mutex::new(None)),
                        selector,
                        lane_key,
                        path: choice,
                        path_fails,
                    });
                }
                Err(error) => {
                    // A dead third-party path must not cost the lane: mark it
                    // cooling and try the next one (or direct after N fails).
                    debug!(
                        path = %choice.label(),
                        error = %error,
                        "warp lane path failed"
                    );
                    last_error = Some(error);
                    match &selector {
                        Some(selector) => {
                            let (next, fails) = selector.failure(&lane_key);
                            let was_direct = choice.is_direct();
                            choice = next;
                            path_fails = fails;
                            if was_direct {
                                // connect_with_path already exhausted every
                                // endpoint candidate on the direct bind.
                                break;
                            }
                        }
                        None => break,
                    }
                }
            }
        }
        if let Some(selector) = &selector {
            selector.release(&lane_key);
        }
        Err(last_error.unwrap_or(WarpError::Stopped))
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

    /// Snapshot everything a probe needs without holding the lane mutex. The
    /// driver stores this handle in its entry so stop/redraw can take the lane
    /// lock immediately even while a probe is in flight.
    pub(crate) fn probe_handle(&self) -> Option<WarpProbe> {
        let runtime = self.runtime.as_ref()?;
        Some(WarpProbe {
            stack: runtime.stack.clone(),
            probe_timeout: self.cfg.probe_timeout,
            require_ipv6: self.cfg.require_ipv6,
            path_label: self.path.label(),
            path_direct: self.path.is_direct(),
            last_egress: self.last_egress.clone(),
        })
    }

    /// Probe the real egress through the tunnel. Delegates to a lock-free
    /// snapshot so callers can probe without holding this lane's mutex.
    pub async fn probe(&self) -> Result<EgressInfo> {
        let handle = self.probe_handle().ok_or(WarpError::Stopped)?;
        handle.probe().await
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
            path: self.path.label(),
            direct: self.path.is_direct(),
            path_fails: self.path_fails,
            last_egress: self.last_egress.lock().ok().and_then(|e| e.clone()),
        }
    }

    /// Transport path label without credentials.
    pub fn path_label(&self) -> String {
        self.path.label()
    }

    /// Whether the lane runs on direct UDP (including the fallback).
    pub fn is_direct_path(&self) -> bool {
        self.path.is_direct()
    }

    /// Consecutive path failures for this lane.
    pub fn path_fails(&self) -> u32 {
        self.path_fails
    }

    /// Re-handshake on the same account and rebind the fronts. This is the
    /// redraw/retunnel lever from the Go stand; the account identity is
    /// preserved but the WARP `/64` is usually fresh. The transport path is
    /// kept (a heal must reuse the path that fixed the lane's colo) until
    /// the failure policy forces direct UDP.
    pub async fn rotate(&mut self) -> Result<EgressInfo> {
        if let Some(runtime) = self.runtime.take() {
            runtime.abort();
        }
        // Give TIME_WAIT listeners a moment before rebinding the same ports.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut choice = self.path.clone();
        let mut fails = self.path_fails;
        if let Some(selector) = &self.selector {
            // Keep the path on a heal, but re-run assignment when the policy
            // forced direct or when direct was only a "all paths cooling"
            // fallback that may have expired by now.
            let forced_direct = fails >= selector.policy().direct_after_path_fails.max(1);
            if forced_direct || (choice.is_direct() && !selector.paths().is_empty()) {
                let (next, next_fails) = selector.begin(&self.lane_key);
                choice = next;
                fails = next_fails;
            }
        }
        let max_attempts = self
            .selector
            .as_ref()
            .map(|selector| selector.max_attempts())
            .unwrap_or(1);
        let mut last_error = None;
        for _ in 0..max_attempts {
            let connect_timeout = path_handshake_timeout(&self.cfg, &choice.path);
            match start_runtime(&self.cfg, &self.identity, &choice.path, connect_timeout).await {
                Ok(runtime) => {
                    self.runtime = Some(runtime);
                    self.path = choice;
                    self.path_fails = match &self.selector {
                        Some(selector) => selector.success(&self.lane_key),
                        None => fails,
                    };
                    return self.probe().await;
                }
                Err(error) => {
                    debug!(
                        path = %choice.label(),
                        error = %error,
                        "warp lane rotation path failed"
                    );
                    last_error = Some(error);
                    match &self.selector {
                        Some(selector) => {
                            let (next, next_fails) = selector.failure(&self.lane_key);
                            let was_direct = choice.is_direct();
                            choice = next;
                            fails = next_fails;
                            if was_direct {
                                break;
                            }
                        }
                        None => break,
                    }
                }
            }
        }
        // A failed rotation leaves the lane down, but the next rotation must
        // still see the selector's failure streak and last choice.
        self.path = choice;
        self.path_fails = fails;
        if let Some(selector) = &self.selector {
            selector.release(&self.lane_key);
        }
        Err(last_error.unwrap_or(WarpError::Stopped))
    }

    /// Stop the stack and fronts. Safe to call twice / after a failed rotate.
    pub async fn stop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.abort();
        }
        if let Some(selector) = &self.selector {
            selector.release(&self.lane_key);
        }
    }

    /// Replace the endpoint preference for the next rotate. The current
    /// tunnel is untouched until `rotate`; the scanner cache can therefore be
    /// reloaded before every redraw/retunnel (Go `poolEndpoints(scn.List())`).
    pub fn set_endpoint_candidates(&mut self, primary: Option<String>, fallbacks: Vec<String>) {
        // `cfg.endpoint` is an operator pin and stays authoritative. A pool
        // choice becomes a preferred candidate with the rest as fallbacks.
        self.cfg.preferred_endpoint = primary;
        self.cfg.endpoints = fallbacks;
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
        if let Some(selector) = &self.selector {
            selector.release(&self.lane_key);
        }
    }
}

/// Keep one failed path from consuming the whole 25 s driver start budget.
/// Two proxy-path failures (5 s each) plus the direct fallback (10 s) fit
/// inside that budget, so the outer timeout no longer cancels the attempt
/// before `PathSelector::failure` can cool the failed path.
const PROXY_PATH_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const DIRECT_PATH_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

fn path_handshake_timeout(cfg: &LaneConfig, path: &TransportPath) -> Duration {
    let cap = if path.is_direct() {
        DIRECT_PATH_HANDSHAKE_TIMEOUT
    } else {
        PROXY_PATH_HANDSHAKE_TIMEOUT
    };
    cfg.handshake_timeout.min(cap)
}

async fn start_runtime(
    cfg: &LaneConfig,
    identity: &Identity,
    path: &TransportPath,
    connect_timeout: Duration,
) -> Result<LaneRuntime> {
    let connected = crate::transport::connect_with_path(
        identity,
        cfg.endpoint.as_deref(),
        cfg.preferred_endpoint.as_deref(),
        &cfg.endpoints,
        connect_timeout,
        path,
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
        connected.transport,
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
    let cancel = CancellationToken::new();
    let socks_task = crate::proxy::spawn_socks5(socks_listener, dial.clone(), cancel.clone());
    let http_task = crate::proxy::spawn_http(http_listener, dial, cancel.clone());

    info!(socks = %socks_addr, http = %http_addr, "warp lane fronts bound");
    Ok(LaneRuntime {
        stack,
        socks_addr,
        http_addr,
        stack_task,
        front_tasks: vec![socks_task, http_task],
        cancel,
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

pub(crate) async fn bind_with_retry(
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

pub(crate) fn http_body(raw: &[u8]) -> Result<Vec<u8>> {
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

pub(crate) fn parse_trace(body: &[u8]) -> EgressInfo {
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
