//! Native MASQUE lane: upstream proxy hop + HTTP/2 CONNECT-IP + smoltcp + fronts.
//!
//! This is the single-process replacement for the external mihomo static
//! fleet: one `MasqueLane` terminates a Cloudflare WARP MASQUE tunnel through
//! the fleet's Shadowsocks/Trojan/VLESS upstream path and exposes the same
//! local SOCKS5/HTTP fronts as a WARP lane.

use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info};

use crate::lane::{bind_with_retry, group64, http_body, parse_trace, EgressInfo, LaneStatus};
use crate::masque::{MasqueConfig, MasqueTunnel};
use crate::netstack::{self, DialFn, NetStackHandle};
use crate::upstream::{self, AsyncIo, UpstreamSpec};

#[derive(Clone, Debug)]
pub struct MasqueLaneConfig {
    pub lane_name: String,
    pub upstream_name: String,
    /// Existing MASQUE account selected for this start, for logs only.
    pub account: String,
    pub masque: MasqueConfig,
    pub upstream: UpstreamSpec,
    pub socks_addr: SocketAddr,
    pub http_addr: SocketAddr,
    pub mtu: usize,
    pub tcp_buffer: usize,
    pub max_connections: usize,
    pub handshake_timeout: Duration,
    pub dial_timeout: Duration,
    pub probe_timeout: Duration,
    pub require_ipv6: bool,
    pub bind_attempts: u32,
    pub bind_retry_delay: Duration,
}

impl MasqueLaneConfig {
    pub fn new(
        lane_name: impl Into<String>,
        masque: MasqueConfig,
        upstream: UpstreamSpec,
        socks_addr: SocketAddr,
        http_addr: SocketAddr,
    ) -> Self {
        Self {
            lane_name: lane_name.into(),
            upstream_name: String::new(),
            account: "-".to_string(),
            masque,
            upstream,
            socks_addr,
            http_addr,
            mtu: 1280,
            tcp_buffer: 64 * 1024,
            max_connections: 256,
            handshake_timeout: Duration::from_secs(12),
            dial_timeout: Duration::from_secs(20),
            probe_timeout: Duration::from_secs(15),
            require_ipv6: true,
            bind_attempts: 10,
            bind_retry_delay: Duration::from_millis(200),
        }
    }
}

/// Adapter so a boxed upstream stream implements tokio's AsyncRead/AsyncWrite
/// without relying on blanket impls for `Box<dyn Trait>`.
struct BoxIo(Box<dyn AsyncIo>);

impl AsyncRead for BoxIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut *self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for BoxIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut *self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut *self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut *self.0).poll_shutdown(cx)
    }
}

struct LaneRuntime {
    stack: NetStackHandle,
    socks_addr: SocketAddr,
    http_addr: SocketAddr,
    /// Cleared when a tunnel dial fails; the pool health loop restarts a
    /// dead lane instead of handing out 502s for up to the 90 s probe cache.
    healthy: Arc<AtomicBool>,
    stack_task: JoinHandle<()>,
    front_tasks: Vec<JoinHandle<()>>,
    cancel: CancellationToken,
}

impl LaneRuntime {
    fn abort(&self) {
        self.healthy.store(false, Ordering::Release);
        // Cancel detached handlers before aborting the listeners/stack so old
        // streams stop holding the tunnel handle and their sockets close.
        self.cancel.cancel();
        for task in &self.front_tasks {
            task.abort();
        }
        self.stack_task.abort();
    }
}

/// Lock-free probe snapshot for a MASQUE lane; mirrors `WarpProbe`.
#[derive(Clone)]
pub struct MasqueProbe {
    stack: NetStackHandle,
    probe_timeout: Duration,
    require_ipv6: bool,
    lane_name: String,
    upstream_name: String,
    last_egress: Arc<Mutex<Option<EgressInfo>>>,
}

impl MasqueProbe {
    pub fn is_alive(&self) -> bool {
        self.stack.is_alive()
    }

    async fn probe_inner(&self) -> Result<EgressInfo, String> {
        if !self.stack.is_alive() {
            return Err("masque lane stack is gone".into());
        }
        let started = Instant::now();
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
                .map_err(|e| format!("trace (ip: {ip_error}; dns: {e})"))?,
        };
        let body = http_body(&raw).map_err(|e| e.to_string())?;
        let mut info = parse_trace(&body);
        if info.public_ip.is_none() {
            let raw = self
                .stack
                .http_get("ifconfig.me", 80, "/ip", self.probe_timeout)
                .await
                .map_err(|e| format!("ip echo: {e}"))?;
            let body = http_body(&raw).map_err(|e| e.to_string())?;
            let ip = String::from_utf8_lossy(&body).trim().to_string();
            if !ip.is_empty() {
                info.public_ip = Some(ip);
            }
        }
        let public_ip = info
            .public_ip
            .clone()
            .ok_or_else(|| "trace had no ip field".to_string())?;
        info.group64 = group64(&public_ip);
        if self.require_ipv6 && info.group64.is_none() {
            return Err(format!(
                "egress {:?} is not IPv6 (no /64 quota unit)",
                info.public_ip
            ));
        }
        info.endpoint = Some(format!("masque:{}", self.lane_name));
        info.path = Some(format!("masque:{}", self.upstream_name));
        info.direct = Some(false);
        info.handshake_ms = self.stack.handshake_ms();
        info.latency_ms = started.elapsed().as_millis() as u64;
        if let Ok(mut slot) = self.last_egress.lock() {
            *slot = Some(info.clone());
        }
        Ok(info)
    }

    /// Run the probe under one outer deadline.
    pub async fn probe(&self) -> Result<EgressInfo, String> {
        let timeout = self.probe_timeout;
        match tokio::time::timeout(timeout, self.probe_inner()).await {
            Ok(result) => result,
            Err(_) => Err(format!("probe timeout ({timeout:?})")),
        }
    }
}

pub struct MasqueLane {
    cfg: MasqueLaneConfig,
    runtime: Option<LaneRuntime>,
    last_egress: Arc<Mutex<Option<EgressInfo>>>,
}

impl MasqueLane {
    pub async fn start(cfg: MasqueLaneConfig) -> Result<Self, String> {
        let runtime = start_runtime(&cfg).await?;
        info!(
            lane = %cfg.lane_name,
            upstream = %cfg.upstream_name,
            account = %cfg.account,
            socks = %runtime.socks_addr,
            http = %runtime.http_addr,
            "masque lane started"
        );
        Ok(Self {
            cfg,
            runtime: Some(runtime),
            last_egress: Arc::new(Mutex::new(None)),
        })
    }

    pub fn socks_addr(&self) -> Option<SocketAddr> {
        self.runtime.as_ref().map(|r| r.socks_addr)
    }

    pub fn http_addr(&self) -> Option<SocketAddr> {
        self.runtime.as_ref().map(|r| r.http_addr)
    }

    pub fn is_alive(&self) -> bool {
        self.runtime
            .as_ref()
            .map(|r| r.stack.is_alive() && r.healthy.load(Ordering::Acquire))
            .unwrap_or(false)
    }

    /// Dropping the runtime stops the health probe handle from reporting live.
    pub fn probe_alive(&self) -> bool {
        self.probe_handle().is_some_and(|probe| probe.is_alive())
    }

    pub fn lane_name(&self) -> &str {
        &self.cfg.lane_name
    }

    pub fn upstream_name(&self) -> &str {
        &self.cfg.upstream_name
    }

    /// Snapshot everything a probe needs without holding this lane's mutex.
    pub fn probe_handle(&self) -> Option<MasqueProbe> {
        let runtime = self.runtime.as_ref()?;
        Some(MasqueProbe {
            stack: runtime.stack.clone(),
            probe_timeout: self.cfg.probe_timeout,
            require_ipv6: self.cfg.require_ipv6,
            lane_name: self.cfg.lane_name.clone(),
            upstream_name: self.cfg.upstream_name.clone(),
            last_egress: self.last_egress.clone(),
        })
    }

    pub async fn probe(&self) -> Result<EgressInfo, String> {
        let handle = self
            .probe_handle()
            .ok_or_else(|| "masque lane stopped".to_string())?;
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
            path: format!("masque:{}", self.cfg.upstream_name),
            direct: false,
            path_fails: 0,
            last_egress: self.last_egress.lock().ok().and_then(|e| e.clone()),
        }
    }

    pub fn stop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.abort();
        }
    }
}

impl Drop for MasqueLane {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.abort();
        }
    }
}

async fn start_runtime(cfg: &MasqueLaneConfig) -> Result<LaneRuntime, String> {
    let started = Instant::now();
    let io = tokio::time::timeout(
        cfg.handshake_timeout,
        upstream::connect(
            &cfg.upstream,
            &cfg.masque.server_host,
            cfg.masque.server_port,
        ),
    )
    .await
    .map_err(|_| {
        format!(
            "upstream connect timeout ({}s)",
            cfg.handshake_timeout.as_secs()
        )
    })?
    .map_err(|e| format!("upstream connect: {e}"))?;
    let tunnel = tokio::time::timeout(
        cfg.handshake_timeout,
        MasqueTunnel::connect(&cfg.masque, BoxIo(io)),
    )
    .await
    .map_err(|_| {
        format!(
            "masque handshake timeout ({}s)",
            cfg.handshake_timeout.as_secs()
        )
    })?
    .map_err(|e| format!("masque handshake: {e}"))?;
    let handshake_ms = started.elapsed().as_millis() as u64;
    // Bind the fronts before spawning the stack: a cancelled `start()` future
    // must not leave an orphaned stack task behind, and failed binds no
    // longer need an explicit abort.
    let socks_listener = bind_with_retry(cfg.socks_addr, cfg.bind_attempts, cfg.bind_retry_delay)
        .await
        .map_err(|e| format!("socks bind {}: {e}", cfg.socks_addr))?;
    let socks_addr = socks_listener
        .local_addr()
        .map_err(|e| format!("socks local_addr: {e}"))?;
    let http_listener = bind_with_retry(cfg.http_addr, cfg.bind_attempts, cfg.bind_retry_delay)
        .await
        .map_err(|e| format!("http bind {}: {e}", cfg.http_addr))?;
    let http_addr = http_listener
        .local_addr()
        .map_err(|e| format!("http local_addr: {e}"))?;
    let (stack, stack_task) = netstack::spawn_masque(
        cfg.masque.ipv4,
        Some(cfg.masque.ipv6),
        tunnel,
        cfg.mtu,
        cfg.tcp_buffer,
        cfg.dial_timeout,
        cfg.max_connections,
        handshake_ms,
        format!("masque:{}", cfg.lane_name),
    )
    .map_err(|e| format!("masque stack: {e}"))?;

    let healthy = Arc::new(AtomicBool::new(true));
    // Per-connection failures (DNS, target refusal, connection limit) are
    // normal proxy traffic and must not mark the whole lane dead; liveness
    // follows the stack task itself.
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
    debug!(lane = %cfg.lane_name, "masque fronts bound");
    Ok(LaneRuntime {
        stack,
        socks_addr,
        http_addr,
        healthy,
        stack_task,
        front_tasks: vec![socks_task, http_task],
        cancel,
    })
}
