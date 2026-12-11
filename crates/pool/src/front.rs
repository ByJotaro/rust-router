//! Local proxy fronts: HTTP CONNECT and SOCKS5.
//!
//! Each accepted request acquires a pool lane through
//! [`PoolManager::acquire_for_proxy`], asks the configured
//! [`LaneConnector`] to open a byte tunnel through that lane, and then moves
//! bytes in both directions with `copy_bidirectional` (which shuts down the
//! peer's write half on EOF, so half-close works). Nothing is buffered beyond
//! the protocol head and any bytes the client pipelined immediately after it.
//!
//! The connector is the trait seam for the raw WARP dataplane
//! (`crates/warp`, owned elsewhere). This crate never spawns a child process.
//! Two connectors ship here:
//!   * [`DirectConnector`] — direct TCP; used by the synthetic mock driver;
//!   * [`UpstreamConnector`] — CONNECT/SOCKS5 to the lane's configured
//!     upstream front, i.e. bytes really traverse the selected static lane.

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use base64::Engine as _;
use serde::Serialize;
use tokio::io::{copy_bidirectional, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use crate::manager::{PoolManager, ProxyLease};

const MAX_HTTP_HEAD: usize = 32 * 1024;
const MAX_UPSTREAM_HEAD: usize = 16 * 1024;

/// A byte stream returned by a lane connector. `prefix` holds bytes that were
/// already read while parsing a proxy response (e.g. a target banner that
/// arrived in the same packet as `200 Connection Established`) so they are
/// delivered to the client before the live stream.
pub struct TunnelStream {
    inner: TcpStream,
    prefix: Vec<u8>,
    prefix_off: usize,
}

impl TunnelStream {
    pub fn new(inner: TcpStream, prefix: Vec<u8>) -> Self {
        Self {
            inner,
            prefix,
            prefix_off: 0,
        }
    }
}

impl AsyncRead for TunnelStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        if self.prefix_off < self.prefix.len() {
            let remaining = &self.prefix[self.prefix_off..];
            let n = remaining.len().min(buf.remaining());
            buf.put_slice(&remaining[..n]);
            self.prefix_off += n;
            return std::task::Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for TunnelStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

pub type ConnectFuture = Pin<Box<dyn Future<Output = io::Result<TunnelStream>> + Send>>;

/// The dataplane seam. Implementations must not block the async runtime.
/// `crates/warp` will provide the raw WARP implementation; this crate ships
/// direct and upstream-proxy connectors for tests and static lanes.
pub trait LaneConnector: Send + Sync {
    fn connect(&self, lane: LaneRuntime, target: String) -> ConnectFuture;
}

use crate::driver::LaneRuntime;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UpstreamMode {
    Direct,
    Http,
    Socks5,
}

#[derive(Clone, Copy, Debug)]
pub struct DirectConnector {
    timeout: Duration,
}

impl DirectConnector {
    pub fn new(timeout: Duration) -> Self {
        Self { timeout }
    }
}

impl Default for DirectConnector {
    fn default() -> Self {
        Self::new(Duration::from_secs(15))
    }
}

impl LaneConnector for DirectConnector {
    fn connect(&self, _lane: LaneRuntime, target: String) -> ConnectFuture {
        let timeout = self.timeout;
        Box::pin(async move {
            let stream = tokio::time::timeout(timeout, TcpStream::connect(&target))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connect timed out"))??;
            stream.set_nodelay(true).ok();
            Ok(TunnelStream::new(stream, Vec::new()))
        })
    }
}

/// Connects through the lane's configured upstream proxy. `Http` speaks
/// CONNECT; `Socks5` speaks RFC 1928 without auth. `Direct` never uses the
/// lane endpoint (synthetic mock mode).
#[derive(Clone, Copy, Debug)]
pub struct UpstreamConnector {
    pub mode: UpstreamMode,
    pub timeout: Duration,
}

impl UpstreamConnector {
    pub fn new(mode: UpstreamMode, timeout: Duration) -> Self {
        Self { mode, timeout }
    }
}

impl Default for UpstreamConnector {
    fn default() -> Self {
        Self::new(UpstreamMode::Http, Duration::from_secs(15))
    }
}

impl LaneConnector for UpstreamConnector {
    fn connect(&self, lane: LaneRuntime, target: String) -> ConnectFuture {
        let mode = self.mode;
        let timeout = self.timeout;
        Box::pin(async move {
            tokio::time::timeout(timeout, async move {
                match mode {
                    UpstreamMode::Direct => {
                        let stream = TcpStream::connect(&target).await?;
                        stream.set_nodelay(true).ok();
                        Ok(TunnelStream::new(stream, Vec::new()))
                    }
                    UpstreamMode::Http => connect_http_upstream(&lane, &target).await,
                    UpstreamMode::Socks5 => connect_socks_upstream(&lane, &target).await,
                }
            })
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "lane connect timed out"))?
        })
    }
}

async fn connect_http_upstream(lane: &LaneRuntime, target: &str) -> io::Result<TunnelStream> {
    let endpoint = proxy_endpoint(&lane.proxy).or_else(|_| proxy_endpoint(&lane.socks))?;
    let mut stream = TcpStream::connect(&endpoint).await?;
    stream.set_nodelay(true).ok();
    let req = format!(
        "CONNECT {target} HTTP/1.1\r\nHost: {target}\r\nProxy-Connection: keep-alive\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await?;
    stream.flush().await?;
    let (head, leftover) = read_head_limited(&mut stream, MAX_UPSTREAM_HEAD).await?;
    let status = parse_http_status(&head)?;
    if !(200..300).contains(&status) {
        return Err(io::Error::new(
            io::ErrorKind::ConnectionRefused,
            format!("upstream CONNECT returned HTTP {status}"),
        ));
    }
    Ok(TunnelStream::new(stream, leftover))
}

async fn connect_socks_upstream(lane: &LaneRuntime, target: &str) -> io::Result<TunnelStream> {
    let endpoint = if !lane.socks.is_empty() {
        lane.socks.clone()
    } else {
        proxy_endpoint(&lane.proxy)?
    };
    let (host, port) = split_host_port(target)?;
    let mut stream = TcpStream::connect(&endpoint).await?;
    stream.set_nodelay(true).ok();
    stream.write_all(&[5, 1, 0]).await?;
    let mut greeting = [0u8; 2];
    stream.read_exact(&mut greeting).await?;
    if greeting != [5, 0] {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "upstream SOCKS5 refused no-auth",
        ));
    }
    let mut req = vec![5u8, 1, 0];
    match host.parse::<IpAddr>() {
        Ok(IpAddr::V4(ip)) => {
            req.push(1);
            req.extend_from_slice(&ip.octets());
        }
        Ok(IpAddr::V6(ip)) => {
            req.push(4);
            req.extend_from_slice(&ip.octets());
        }
        Err(_) => {
            let bytes = host.as_bytes();
            if bytes.is_empty() || bytes.len() > 255 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "bad SOCKS host",
                ));
            }
            req.push(3);
            req.push(bytes.len() as u8);
            req.extend_from_slice(bytes);
        }
    }
    req.extend_from_slice(&port.to_be_bytes());
    stream.write_all(&req).await?;
    let mut reply = [0u8; 4];
    stream.read_exact(&mut reply).await?;
    if reply[0] != 5 || reply[1] != 0 {
        return Err(io::Error::new(
            io::ErrorKind::ConnectionRefused,
            format!("upstream SOCKS5 CONNECT failed: {}", reply[1]),
        ));
    }
    // Consume the BND.ADDR/BND.PORT so the stream is positioned at payload.
    match reply[3] {
        1 => {
            let mut rest = [0u8; 4 + 2];
            stream.read_exact(&mut rest).await?;
        }
        4 => {
            let mut rest = [0u8; 16 + 2];
            stream.read_exact(&mut rest).await?;
        }
        3 => {
            let mut len = [0u8; 1];
            stream.read_exact(&mut len).await?;
            let mut rest = vec![0u8; len[0] as usize + 2];
            stream.read_exact(&mut rest).await?;
        }
        other => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("upstream SOCKS5 bad atyp {other}"),
            ))
        }
    }
    Ok(TunnelStream::new(stream, Vec::new()))
}

fn proxy_endpoint(value: &str) -> io::Result<String> {
    let mut endpoint = value.trim();
    if let Some(rest) = endpoint.strip_prefix("http://") {
        endpoint = rest;
    } else if endpoint.starts_with("https://") {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "TLS to the upstream proxy is not supported",
        ));
    }
    let endpoint = endpoint.trim_end_matches('/');
    if endpoint.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "lane has no upstream proxy endpoint",
        ));
    }
    Ok(endpoint.to_string())
}

// ---------------------------------------------------------------------
// metrics
// ---------------------------------------------------------------------

#[derive(Clone, Debug, Serialize)]
pub struct ProxyHealth {
    pub requests: u64,
    pub failures: u64,
    pub rejected: u64,
    pub active: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct ConnView {
    pub proto: String,
    pub local: String,
    pub remote: String,
    pub state: String,
    pub pid: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct ProxySnapshot {
    pub running: bool,
    pub http_addr: String,
    pub socks_addr: String,
    pub requests: u64,
    pub failures: u64,
    pub rejected: u64,
    pub active: u64,
    pub connections: Vec<ConnView>,
}

struct ConnEntry {
    seq: u64,
    view: ConnView,
}

pub struct ProxyMetrics {
    requests: AtomicU64,
    failures: AtomicU64,
    rejected: AtomicU64,
    running: AtomicBool,
    addrs: Mutex<(String, String)>,
    next_conn: AtomicU64,
    conns: Mutex<HashMap<u64, ConnEntry>>,
}

impl Default for ProxyMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl ProxyMetrics {
    pub fn new() -> Self {
        Self {
            requests: AtomicU64::new(0),
            failures: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            running: AtomicBool::new(false),
            addrs: Mutex::new((String::new(), String::new())),
            next_conn: AtomicU64::new(1),
            conns: Mutex::new(HashMap::new()),
        }
    }

    pub fn mark_running(&self, http: impl Into<String>, socks: impl Into<String>) {
        *lock(&self.addrs) = (http.into(), socks.into());
        self.running.store(true, Ordering::Release);
    }

    pub fn record_request(&self) {
        self.requests.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_failure(&self) {
        self.failures.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_rejected(&self) {
        self.rejected.fetch_add(1, Ordering::Relaxed);
    }

    pub fn health(&self) -> ProxyHealth {
        ProxyHealth {
            requests: self.requests.load(Ordering::Relaxed),
            failures: self.failures.load(Ordering::Relaxed),
            rejected: self.rejected.load(Ordering::Relaxed),
            active: lock(&self.conns).len() as u64,
        }
    }

    pub fn snapshot(&self) -> ProxySnapshot {
        let (http, socks) = lock(&self.addrs).clone();
        let conns_guard = lock(&self.conns);
        let mut conns: Vec<&ConnEntry> = conns_guard.values().collect();
        conns.sort_by_key(|entry| entry.seq);
        ProxySnapshot {
            running: self.running.load(Ordering::Acquire),
            http_addr: http,
            socks_addr: socks,
            requests: self.requests.load(Ordering::Relaxed),
            failures: self.failures.load(Ordering::Relaxed),
            rejected: self.rejected.load(Ordering::Relaxed),
            active: conns.len() as u64,
            connections: conns.iter().map(|entry| entry.view.clone()).collect(),
        }
    }
}

fn open_conn(
    metrics: &Arc<ProxyMetrics>,
    proto: &str,
    local: String,
    remote: String,
) -> (u64, ConnGuard) {
    let id = metrics.next_conn.fetch_add(1, Ordering::Relaxed);
    let view = ConnView {
        proto: proto.to_string(),
        local,
        remote,
        state: "ESTABLISHED".to_string(),
        pid: std::process::id().to_string(),
    };
    lock(&metrics.conns).insert(id, ConnEntry { seq: id, view });
    (
        id,
        ConnGuard {
            metrics: metrics.clone(),
            id,
        },
    )
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poison| poison.into_inner())
}

/// Removes a connection row on every exit path (including panics).
struct ConnGuard {
    metrics: Arc<ProxyMetrics>,
    id: u64,
}

impl Drop for ConnGuard {
    fn drop(&mut self) {
        lock(&self.metrics.conns).remove(&self.id);
    }
}

// ---------------------------------------------------------------------
// fronts
// ---------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct ProxyFrontConfig {
    pub http_listen: String,
    pub socks_listen: String,
    pub connect_timeout: Duration,
    /// `token` (Go default) or `loopback` (explicit local ACL; no
    /// credentials, listeners must be loopback). There is no open mode.
    pub auth_mode: String,
    /// Client-facing proxy credential; the same value is accepted as the
    /// SOCKS5 RFC 1929 password and as HTTP Basic password / Bearer token.
    pub auth_token: String,
    /// Permit non-loopback listeners. Required (with token auth) for LAN use.
    pub allow_lan: bool,
    /// Concurrent front connection cap; 0 means no cap.
    pub max_conns: usize,
}

impl Default for ProxyFrontConfig {
    fn default() -> Self {
        Self {
            http_listen: "127.0.0.1:28000".to_string(),
            socks_listen: "127.0.0.1:28001".to_string(),
            connect_timeout: Duration::from_secs(15),
            auth_mode: "loopback".to_string(),
            auth_token: String::new(),
            allow_lan: false,
            max_conns: 0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FrontAuthMode {
    Token,
    Loopback,
}

#[derive(Clone)]
struct FrontAuth {
    mode: FrontAuthMode,
    token: Arc<String>,
}

impl FrontAuth {
    fn from_config(config: &ProxyFrontConfig) -> io::Result<Self> {
        let mode = match config.auth_mode.as_str() {
            "" | "token" => FrontAuthMode::Token,
            "loopback" => FrontAuthMode::Loopback,
            other => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("proxy auth: unknown auth_mode {other:?} (want token|loopback)"),
                ))
            }
        };
        match mode {
            FrontAuthMode::Token => {
                if config.auth_token.len() < 8 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "proxy auth: token mode requires auth_token (min 8 chars); refusing an unauthenticated proxy",
                    ));
                }
            }
            FrontAuthMode::Loopback => {
                if config.allow_lan {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "proxy auth: auth_mode=loopback cannot be combined with allow_lan (that would be an open proxy)",
                    ));
                }
                for listen in [&config.http_listen, &config.socks_listen] {
                    let addr = listen.parse::<SocketAddr>().map_err(|err| {
                        io::Error::new(
                            io::ErrorKind::InvalidInput,
                            format!("proxy auth: loopback mode needs an IP:port listener {listen:?}: {err}"),
                        )
                    })?;
                    if !addr.ip().is_loopback() {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            format!("proxy auth: auth_mode=loopback requires loopback listeners, got {listen}"),
                        ));
                    }
                }
            }
        }
        Ok(Self {
            mode,
            token: Arc::new(config.auth_token.clone()),
        })
    }

    fn http_authorized(&self, head: &[u8]) -> bool {
        if self.mode == FrontAuthMode::Loopback {
            return true;
        }
        let text = String::from_utf8_lossy(head);
        for line in text.split("\r\n").skip(1) {
            let Some((name, value)) = line.split_once(':') else {
                continue;
            };
            if !name.eq_ignore_ascii_case("proxy-authorization") {
                continue;
            }
            let value = value.trim();
            if let Some(token) = value
                .strip_prefix("Bearer ")
                .or_else(|| value.strip_prefix("bearer "))
            {
                return constant_time_eq(token.trim().as_bytes(), self.token.as_bytes());
            }
            if let Some(encoded) = value
                .strip_prefix("Basic ")
                .or_else(|| value.strip_prefix("basic "))
            {
                let Ok(raw) = base64::engine::general_purpose::STANDARD.decode(encoded.trim())
                else {
                    return false;
                };
                let Ok(raw) = String::from_utf8(raw) else {
                    return false;
                };
                let Some((_user, pass)) = raw.split_once(':') else {
                    return false;
                };
                return constant_time_eq(pass.as_bytes(), self.token.as_bytes());
            }
            return false;
        }
        false
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub struct ProxyFront {
    metrics: Arc<ProxyMetrics>,
    http_addr: SocketAddr,
    socks_addr: SocketAddr,
    shutdown: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl ProxyFront {
    pub async fn start(
        pool: Arc<PoolManager>,
        connector: Arc<dyn LaneConnector>,
        config: ProxyFrontConfig,
    ) -> io::Result<Self> {
        let auth = Arc::new(FrontAuth::from_config(&config)?);
        let http_listener = TcpListener::bind(&config.http_listen).await?;
        let socks_listener = TcpListener::bind(&config.socks_listen).await?;
        let http_addr = http_listener.local_addr()?;
        let socks_addr = socks_listener.local_addr()?;
        let metrics = Arc::new(ProxyMetrics::new());
        metrics.mark_running(http_addr.to_string(), socks_addr.to_string());

        let (shutdown, rx_http) = watch::channel(false);
        let rx_socks = shutdown.subscribe();
        let timeout = config.connect_timeout;
        let limit = (config.max_conns > 0).then(|| Arc::new(Semaphore::new(config.max_conns)));
        let http_task = tokio::spawn(serve_http(
            http_listener,
            pool.clone(),
            connector.clone(),
            metrics.clone(),
            timeout,
            auth.clone(),
            limit.clone(),
            rx_http,
        ));
        let socks_task = tokio::spawn(serve_socks(
            socks_listener,
            pool,
            connector,
            metrics.clone(),
            timeout,
            auth,
            limit,
            rx_socks,
        ));
        Ok(Self {
            metrics,
            http_addr,
            socks_addr,
            shutdown,
            tasks: vec![http_task, socks_task],
        })
    }

    pub fn metrics(&self) -> Arc<ProxyMetrics> {
        self.metrics.clone()
    }

    pub fn http_addr(&self) -> SocketAddr {
        self.http_addr
    }

    pub fn socks_addr(&self) -> SocketAddr {
        self.socks_addr
    }
}

impl Drop for ProxyFront {
    fn drop(&mut self) {
        let _ = self.shutdown.send(true);
        for task in &self.tasks {
            task.abort();
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn serve_http(
    listener: TcpListener,
    pool: Arc<PoolManager>,
    connector: Arc<dyn LaneConnector>,
    metrics: Arc<ProxyMetrics>,
    timeout: Duration,
    auth: Arc<FrontAuth>,
    limit: Option<Arc<Semaphore>>,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => match accepted {
                Ok((stream, peer)) => {
                    let permit = match &limit {
                        Some(sem) => match sem.clone().try_acquire_owned() {
                            Ok(permit) => Some(permit),
                            Err(_) => {
                                metrics.record_rejected();
                                continue;
                            }
                        },
                        None => None,
                    };
                    let local = stream
                        .local_addr()
                        .map(|addr| addr.to_string())
                        .unwrap_or_default();
                    let pool = pool.clone();
                    let connector = connector.clone();
                    let metrics = metrics.clone();
                    let auth = auth.clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        handle_http(stream, peer.to_string(), local, pool, connector, metrics, timeout, auth)
                            .await;
                    });
                }
                Err(err) => {
                    tracing::warn!(error = %err, "http proxy accept failed");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            },
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_http(
    mut client: TcpStream,
    peer: String,
    local: String,
    pool: Arc<PoolManager>,
    connector: Arc<dyn LaneConnector>,
    metrics: Arc<ProxyMetrics>,
    timeout: Duration,
    auth: Arc<FrontAuth>,
) {
    let _conn = open_conn(&metrics, "TCP", local, peer);
    metrics.record_request();

    let head =
        match tokio::time::timeout(timeout, read_head_limited(&mut client, MAX_HTTP_HEAD)).await {
            Ok(Ok(head)) => head,
            Ok(Err(_)) | Err(_) => {
                metrics.record_rejected();
                let _ = http_error(&mut client, 400, "Bad Request").await;
                return;
            }
        };
    let (request, leftover) = head;
    if !auth.http_authorized(&request) {
        metrics.record_rejected();
        let _ = client
            .write_all(
                b"HTTP/1.1 407 Proxy Authentication Required\r\n\
                  Proxy-Authenticate: Basic realm=\"warp-router\"\r\n\
                  Content-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await;
        return;
    }
    let target = match parse_connect(&request) {
        Ok(target) => target,
        Err(ConnectError::Method) => {
            metrics.record_rejected();
            let _ = http_error(&mut client, 405, "Method Not Allowed").await;
            return;
        }
        Err(ConnectError::BadRequest) => {
            metrics.record_rejected();
            let _ = http_error(&mut client, 400, "Bad Request").await;
            return;
        }
    };

    let lease = match pool.acquire_for_proxy() {
        Ok(lease) => lease,
        Err(_) => {
            metrics.record_rejected();
            let _ = http_error(&mut client, 503, "Service Unavailable").await;
            return;
        }
    };
    let _release = LeaseRelease {
        pool: pool.clone(),
        lease_id: lease.lease.lease_id.clone(),
    };

    let mut upstream = match connect_lane(&connector, &lease, &target, timeout).await {
        Ok(stream) => stream,
        Err(_) => {
            metrics.record_failure();
            let _ = http_error(&mut client, 502, "Bad Gateway").await;
            return;
        }
    };

    if client
        .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        .await
        .is_err()
    {
        return;
    }
    if !leftover.is_empty() && upstream.write_all(&leftover).await.is_err() {
        metrics.record_failure();
        return;
    }
    if let Err(err) = copy_bidirectional(&mut client, &mut upstream).await {
        tracing::debug!(error = %err, "http proxy tunnel ended");
    }
}

#[allow(clippy::too_many_arguments)]
async fn serve_socks(
    listener: TcpListener,
    pool: Arc<PoolManager>,
    connector: Arc<dyn LaneConnector>,
    metrics: Arc<ProxyMetrics>,
    timeout: Duration,
    auth: Arc<FrontAuth>,
    limit: Option<Arc<Semaphore>>,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => match accepted {
                Ok((stream, peer)) => {
                    let permit = match &limit {
                        Some(sem) => match sem.clone().try_acquire_owned() {
                            Ok(permit) => Some(permit),
                            Err(_) => {
                                metrics.record_rejected();
                                continue;
                            }
                        },
                        None => None,
                    };
                    let local = stream
                        .local_addr()
                        .map(|addr| addr.to_string())
                        .unwrap_or_default();
                    let pool = pool.clone();
                    let connector = connector.clone();
                    let metrics = metrics.clone();
                    let auth = auth.clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        handle_socks(stream, peer.to_string(), local, pool, connector, metrics, timeout, auth)
                            .await;
                    });
                }
                Err(err) => {
                    tracing::warn!(error = %err, "socks proxy accept failed");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            },
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_socks(
    mut client: TcpStream,
    peer: String,
    local: String,
    pool: Arc<PoolManager>,
    connector: Arc<dyn LaneConnector>,
    metrics: Arc<ProxyMetrics>,
    timeout: Duration,
    auth: Arc<FrontAuth>,
) {
    let _conn = open_conn(&metrics, "TCP", local, peer);
    metrics.record_request();

    // Greeting: VER, NMETHODS, METHODS. Token mode requires RFC 1929 user/
    // pass (0x02); loopback mode is the explicit local ACL and uses no-auth.
    let greeting = tokio::time::timeout(timeout, async {
        let mut head = [0u8; 2];
        client.read_exact(&mut head).await?;
        if head[0] != 5 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unsupported SOCKS version",
            ));
        }
        let mut methods = vec![0u8; head[1] as usize];
        client.read_exact(&mut methods).await?;
        Ok::<Vec<u8>, io::Error>(methods)
    })
    .await;
    let methods = match greeting {
        Ok(Ok(methods)) => methods,
        _ => {
            metrics.record_rejected();
            let _ = client.write_all(&[5, 0xff]).await;
            return;
        }
    };
    match auth.mode {
        FrontAuthMode::Token => {
            if !methods.contains(&2) {
                metrics.record_rejected();
                let _ = client.write_all(&[5, 0xff]).await;
                return;
            }
            if client.write_all(&[5, 2]).await.is_err() {
                return;
            }
            let authenticated = tokio::time::timeout(timeout, async {
                let mut head = [0u8; 2];
                client.read_exact(&mut head).await?;
                if head[0] != 1 {
                    return Ok::<bool, io::Error>(false);
                }
                let mut user = vec![0u8; head[1] as usize];
                client.read_exact(&mut user).await?;
                let mut plen = [0u8; 1];
                client.read_exact(&mut plen).await?;
                let mut pass = vec![0u8; plen[0] as usize];
                client.read_exact(&mut pass).await?;
                Ok(constant_time_eq(&pass, auth.token.as_bytes()))
            })
            .await;
            if !matches!(authenticated, Ok(Ok(true))) {
                metrics.record_rejected();
                let _ = client.write_all(&[1, 1]).await;
                return;
            }
            if client.write_all(&[1, 0]).await.is_err() {
                return;
            }
        }
        FrontAuthMode::Loopback => {
            // Go parity: the explicit local ACL accepts the greeting and
            // chooses no-auth regardless of the offered methods.
            if client.write_all(&[5, 0]).await.is_err() {
                return;
            }
        }
    }

    // Request: VER, CMD, RSV, ATYP, DST.ADDR, DST.PORT.
    let request = tokio::time::timeout(timeout, read_socks_request(&mut client)).await;
    let (target, command) = match request {
        Ok(Ok(value)) => value,
        _ => {
            metrics.record_rejected();
            let _ = socks_reply(&mut client, 0x08).await;
            return;
        }
    };
    if command != 1 {
        metrics.record_rejected();
        let _ = socks_reply(&mut client, 0x07).await;
        return;
    }

    let lease = match pool.acquire_for_proxy() {
        Ok(lease) => lease,
        Err(_) => {
            metrics.record_rejected();
            let _ = socks_reply(&mut client, 0x01).await;
            return;
        }
    };
    let _release = LeaseRelease {
        pool: pool.clone(),
        lease_id: lease.lease.lease_id.clone(),
    };
    let mut upstream = match connect_lane(&connector, &lease, &target, timeout).await {
        Ok(stream) => stream,
        Err(_) => {
            metrics.record_failure();
            let _ = socks_reply(&mut client, 0x01).await;
            return;
        }
    };
    if socks_reply(&mut client, 0x00).await.is_err() {
        return;
    }
    if let Err(err) = copy_bidirectional(&mut client, &mut upstream).await {
        tracing::debug!(error = %err, "socks proxy tunnel ended");
    }
}

struct LeaseRelease {
    pool: Arc<PoolManager>,
    lease_id: String,
}

impl Drop for LeaseRelease {
    fn drop(&mut self) {
        let _ = self.pool.release(&self.lease_id);
    }
}

async fn connect_lane(
    connector: &Arc<dyn LaneConnector>,
    lease: &ProxyLease,
    target: &str,
    timeout: Duration,
) -> io::Result<TunnelStream> {
    tokio::time::timeout(
        timeout,
        connector.connect(lease.runtime.clone(), target.to_string()),
    )
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "lane connect timed out"))?
}

async fn http_error(stream: &mut TcpStream, code: u16, reason: &str) -> io::Result<()> {
    let response =
        format!("HTTP/1.1 {code} {reason}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
    stream.write_all(response.as_bytes()).await
}

async fn socks_reply(stream: &mut TcpStream, code: u8) -> io::Result<()> {
    stream.write_all(&[5, code, 0, 1, 0, 0, 0, 0, 0, 0]).await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ConnectError {
    Method,
    BadRequest,
}

fn parse_connect(head: &[u8]) -> Result<String, ConnectError> {
    let text = std::str::from_utf8(head).map_err(|_| ConnectError::BadRequest)?;
    let first = text.lines().next().ok_or(ConnectError::BadRequest)?;
    let mut parts = first.split_whitespace();
    let method = parts.next().ok_or(ConnectError::BadRequest)?;
    if method != "CONNECT" {
        return Err(ConnectError::Method);
    }
    let authority = parts.next().ok_or(ConnectError::BadRequest)?;
    let version = parts.next().ok_or(ConnectError::BadRequest)?;
    if !version.starts_with("HTTP/1.") || parts.next().is_some() {
        return Err(ConnectError::BadRequest);
    }
    normalize_target(authority).map_err(|_| ConnectError::BadRequest)
}

async fn read_socks_request(stream: &mut TcpStream) -> io::Result<(String, u8)> {
    let mut head = [0u8; 4];
    stream.read_exact(&mut head).await?;
    if head[0] != 5 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad SOCKS version",
        ));
    }
    let cmd = head[1];
    let host = match head[3] {
        1 => {
            let mut octets = [0u8; 4];
            stream.read_exact(&mut octets).await?;
            IpAddr::from(octets).to_string()
        }
        4 => {
            let mut octets = [0u8; 16];
            stream.read_exact(&mut octets).await?;
            format!("[{}]", IpAddr::from(octets))
        }
        3 => {
            let mut len = [0u8; 1];
            stream.read_exact(&mut len).await?;
            let mut name = vec![0u8; len[0] as usize];
            stream.read_exact(&mut name).await?;
            String::from_utf8(name)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF8 SOCKS domain"))?
        }
        _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "bad SOCKS atyp")),
    };
    let mut port = [0u8; 2];
    stream.read_exact(&mut port).await?;
    let port = u16::from_be_bytes(port);
    if port == 0 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "bad SOCKS port"));
    }
    Ok((format!("{host}:{port}"), cmd))
}

pub fn normalize_target(authority: &str) -> io::Result<String> {
    let authority = authority.trim();
    if authority.is_empty()
        || authority
            .bytes()
            .any(|b| b.is_ascii_control() || b == b' ' || b == b'/')
    {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "bad authority"));
    }
    let (host, port) = split_host_port(authority)?;
    let host = match host.parse::<IpAddr>() {
        Ok(IpAddr::V6(_)) => format!("[{host}]"),
        _ => host,
    };
    Ok(format!("{host}:{port}"))
}

pub fn split_host_port(target: &str) -> io::Result<(String, u16)> {
    let (host, port) = if let Some(rest) = target.strip_prefix('[') {
        let end = rest
            .find(']')
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "bad IPv6 target"))?;
        let host = &rest[..end];
        let tail = &rest[end + 1..];
        let port = if tail.is_empty() {
            443
        } else {
            tail.strip_prefix(':')
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "bad target port"))?
                .parse::<u16>()
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "bad target port"))?
        };
        (host.to_string(), port)
    } else {
        match target.rsplit_once(':') {
            Some((host, port)) if !host.is_empty() => (
                host.to_string(),
                port.parse::<u16>()
                    .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "bad target port"))?,
            ),
            Some(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "empty target host",
                ))
            }
            None => (target.to_string(), 443),
        }
    };
    if host.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "empty target host",
        ));
    }
    Ok((host, port))
}

async fn read_head_limited<S>(stream: &mut S, max: usize) -> io::Result<(Vec<u8>, Vec<u8>)>
where
    S: AsyncRead + Unpin,
{
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 2048];
    loop {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed in protocol head",
            ));
        }
        let search_from = buf.len().saturating_sub(3);
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = find_head_end(&buf[search_from..]) {
            let end = search_from + pos + 4;
            let leftover = buf[end..].to_vec();
            buf.truncate(end);
            return Ok((buf, leftover));
        }
        if buf.len() > max {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "protocol head too large",
            ));
        }
    }
}

fn find_head_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|window| window == b"\r\n\r\n")
}

fn parse_http_status(head: &[u8]) -> io::Result<u16> {
    let text = std::str::from_utf8(head)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF8 proxy response"))?;
    let first = text.lines().next().unwrap_or_default();
    let mut parts = first.split_whitespace();
    let version = parts.next().unwrap_or_default();
    if !version.starts_with("HTTP/") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad proxy status line",
        ));
    }
    parts
        .next()
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bad proxy status code"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::driver::MockDriver;
    use crate::lane::LaneSeed;
    use crate::manager::{LaneTemplate, PoolManager, PoolOptions};
    use tokio::net::TcpStream as Client;

    async fn echo_server() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    loop {
                        match stream.read(&mut buf).await {
                            Ok(0) => break,
                            Ok(n) => {
                                if stream.write_all(&buf[..n]).await.is_err() {
                                    break;
                                }
                            }
                            Err(_) => break,
                        }
                    }
                });
            }
        });
        addr
    }

    fn mock_pool(size: usize) -> Arc<PoolManager> {
        let options = PoolOptions {
            enabled: true,
            size,
            template: Some(LaneTemplate {
                id_prefix: "lane-".into(),
                base_socks: 29000,
                base_http: 29050,
            }),
            ..PoolOptions::default()
        };
        let manager = PoolManager::new(options, Arc::new(MockDriver::new()));
        manager.start();
        manager
    }

    async fn read_head(stream: &mut Client) -> Vec<u8> {
        let (head, _) = read_head_limited(stream, MAX_HTTP_HEAD).await.unwrap();
        head
    }

    #[tokio::test]
    async fn http_connect_tunnels_bytes_and_counts() {
        let target = echo_server().await;
        let front = ProxyFront::start(
            mock_pool(2),
            Arc::new(DirectConnector::new(Duration::from_secs(30))),
            ProxyFrontConfig {
                http_listen: "127.0.0.1:0".into(),
                socks_listen: "127.0.0.1:0".into(),
                connect_timeout: Duration::from_secs(30),
                ..ProxyFrontConfig::default()
            },
        )
        .await
        .unwrap();

        let mut client = Client::connect(front.http_addr()).await.unwrap();
        let request = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n");
        client.write_all(request.as_bytes()).await.unwrap();
        let head = read_head(&mut client).await;
        assert!(head.starts_with(b"HTTP/1.1 200"), "{head:?}");

        client.write_all(b"wrouter-bytes").await.unwrap();
        let mut echoed = [0u8; 13];
        client.read_exact(&mut echoed).await.unwrap();
        assert_eq!(&echoed, b"wrouter-bytes");
        drop(client);

        tokio::time::sleep(Duration::from_millis(50)).await;
        let health = front.metrics().health();
        assert_eq!(health.requests, 1);
        assert_eq!(health.failures, 0);
        assert_eq!(health.rejected, 0);
    }

    #[tokio::test]
    async fn socks5_connect_tunnels_bytes() {
        let target = echo_server().await;
        let front = ProxyFront::start(
            mock_pool(1),
            Arc::new(DirectConnector::new(Duration::from_secs(30))),
            ProxyFrontConfig {
                http_listen: "127.0.0.1:0".into(),
                socks_listen: "127.0.0.1:0".into(),
                connect_timeout: Duration::from_secs(30),
                ..ProxyFrontConfig::default()
            },
        )
        .await
        .unwrap();

        let mut client = Client::connect(front.socks_addr()).await.unwrap();
        client.write_all(&[5, 1, 0]).await.unwrap();
        let mut greeting = [0u8; 2];
        client.read_exact(&mut greeting).await.unwrap();
        assert_eq!(greeting, [5, 0]);

        let port = target.port();
        let mut req = vec![5u8, 1, 0, 1];
        req.extend_from_slice(&[127, 0, 0, 1]);
        req.extend_from_slice(&port.to_be_bytes());
        client.write_all(&req).await.unwrap();
        let mut reply = [0u8; 10];
        client.read_exact(&mut reply).await.unwrap();
        assert_eq!(reply[1], 0);

        client.write_all(b"socks-bytes").await.unwrap();
        let mut echoed = [0u8; 11];
        client.read_exact(&mut echoed).await.unwrap();
        assert_eq!(&echoed, b"socks-bytes");
    }

    /// Static lane: the front must reach the target through the lane's
    /// upstream CONNECT proxy, not directly.
    #[tokio::test]
    async fn static_lane_forwards_through_upstream_proxy() {
        let target = echo_server().await;
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let accepted = Arc::new(AtomicBool::new(false));
        let accepted_flag = accepted.clone();
        tokio::spawn(async move {
            let (mut client, _) = upstream.accept().await.unwrap();
            let (head, leftover) = read_head_limited(&mut client, MAX_UPSTREAM_HEAD)
                .await
                .unwrap();
            assert!(parse_connect(&head).is_ok());
            accepted_flag.store(true, Ordering::SeqCst);
            let mut target = TcpStream::connect(target).await.unwrap();
            client
                .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .await
                .unwrap();
            if !leftover.is_empty() {
                target.write_all(&leftover).await.unwrap();
            }
            let _ = tokio::io::copy_bidirectional(&mut client, &mut target).await;
        });

        let lane = LaneSeed::static_lane(
            "static-0",
            upstream_addr.to_string(),
            format!("http://{upstream_addr}"),
            None,
            Some("203.0.113.7".into()),
        );
        let options = PoolOptions {
            enabled: true,
            size: 1,
            seeds: vec![lane],
            ..PoolOptions::default()
        };
        // The static seeding path is what this test exercises; a synthetic
        // driver keeps the lane up without a real egress probe.
        let manager = PoolManager::new(options, Arc::new(crate::driver::MockDriver::new()));
        manager.start();

        let front = ProxyFront::start(
            manager,
            Arc::new(UpstreamConnector::new(
                UpstreamMode::Http,
                Duration::from_secs(30),
            )),
            ProxyFrontConfig {
                http_listen: "127.0.0.1:0".into(),
                socks_listen: "127.0.0.1:0".into(),
                connect_timeout: Duration::from_secs(30),
                ..ProxyFrontConfig::default()
            },
        )
        .await
        .unwrap();

        let mut client = Client::connect(front.http_addr()).await.unwrap();
        let request = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n");
        client.write_all(request.as_bytes()).await.unwrap();
        let head = read_head(&mut client).await;
        assert!(head.starts_with(b"HTTP/1.1 200"));
        client.write_all(b"through-static").await.unwrap();
        let mut echoed = [0u8; 14];
        client.read_exact(&mut echoed).await.unwrap();
        assert_eq!(&echoed, b"through-static");
        assert!(
            accepted.load(Ordering::SeqCst),
            "upstream proxy was bypassed"
        );
    }

    const AUTH_TOKEN: &str = "0123456789abcdef0123456789abcdef";

    async fn token_front(max_conns: usize) -> ProxyFront {
        ProxyFront::start(
            mock_pool(1),
            Arc::new(DirectConnector::new(Duration::from_secs(30))),
            ProxyFrontConfig {
                http_listen: "127.0.0.1:0".into(),
                socks_listen: "127.0.0.1:0".into(),
                connect_timeout: Duration::from_secs(30),
                auth_mode: "token".into(),
                auth_token: AUTH_TOKEN.into(),
                allow_lan: false,
                max_conns,
            },
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn http_token_auth_requires_valid_basic_or_bearer() {
        let target = echo_server().await;
        let front = token_front(0).await;

        let mut client = Client::connect(front.http_addr()).await.unwrap();
        let request = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n");
        client.write_all(request.as_bytes()).await.unwrap();
        let head = read_head(&mut client).await;
        assert!(head.starts_with(b"HTTP/1.1 407"), "{head:?}");
        assert!(String::from_utf8_lossy(&head).contains("Proxy-Authenticate"));
        drop(client);

        let mut client = Client::connect(front.http_addr()).await.unwrap();
        let request = format!(
            "CONNECT {target} HTTP/1.1\r\nHost: {target}\r\nProxy-Authorization: Basic d3Jvbmc6d3Jvbmc=\r\n\r\n"
        );
        client.write_all(request.as_bytes()).await.unwrap();
        let head = read_head(&mut client).await;
        assert!(head.starts_with(b"HTTP/1.1 407"), "{head:?}");
        drop(client);

        use base64::Engine as _;
        let basic = base64::engine::general_purpose::STANDARD.encode(format!("user:{AUTH_TOKEN}"));
        let mut client = Client::connect(front.http_addr()).await.unwrap();
        let request = format!(
            "CONNECT {target} HTTP/1.1\r\nHost: {target}\r\nProxy-Authorization: Basic {basic}\r\n\r\n"
        );
        client.write_all(request.as_bytes()).await.unwrap();
        let head = read_head(&mut client).await;
        assert!(head.starts_with(b"HTTP/1.1 200"), "{head:?}");
        client.write_all(b"authed").await.unwrap();
        let mut echoed = [0u8; 6];
        client.read_exact(&mut echoed).await.unwrap();
        assert_eq!(&echoed, b"authed");
        drop(client);

        let mut client = Client::connect(front.http_addr()).await.unwrap();
        let request = format!(
            "CONNECT {target} HTTP/1.1\r\nHost: {target}\r\nProxy-Authorization: Bearer {AUTH_TOKEN}\r\n\r\n"
        );
        client.write_all(request.as_bytes()).await.unwrap();
        let head = read_head(&mut client).await;
        assert!(head.starts_with(b"HTTP/1.1 200"), "{head:?}");
    }

    #[tokio::test]
    async fn socks_token_auth_uses_rfc1929_password() {
        let target = echo_server().await;
        let front = token_front(0).await;

        let mut client = Client::connect(front.socks_addr()).await.unwrap();
        client.write_all(&[5, 2, 0, 2]).await.unwrap();
        let mut choice = [0u8; 2];
        client.read_exact(&mut choice).await.unwrap();
        assert_eq!(choice, [5, 2]);
        let mut auth = vec![1u8, 4];
        auth.extend_from_slice(b"warp");
        auth.push(AUTH_TOKEN.len() as u8);
        auth.extend_from_slice(AUTH_TOKEN.as_bytes());
        client.write_all(&auth).await.unwrap();
        let mut auth_reply = [0u8; 2];
        client.read_exact(&mut auth_reply).await.unwrap();
        assert_eq!(auth_reply, [1, 0]);

        let port = target.port();
        let mut req = vec![5u8, 1, 0, 1];
        req.extend_from_slice(&[127, 0, 0, 1]);
        req.extend_from_slice(&port.to_be_bytes());
        client.write_all(&req).await.unwrap();
        let mut reply = [0u8; 10];
        client.read_exact(&mut reply).await.unwrap();
        assert_eq!(reply[1], 0);
        client.write_all(b"socks-token").await.unwrap();
        let mut echoed = [0u8; 11];
        client.read_exact(&mut echoed).await.unwrap();
        assert_eq!(&echoed, b"socks-token");
        drop(client);

        let mut client = Client::connect(front.socks_addr()).await.unwrap();
        client.write_all(&[5, 2, 0, 2]).await.unwrap();
        client.read_exact(&mut choice).await.unwrap();
        let mut auth = vec![1u8, 4];
        auth.extend_from_slice(b"warp");
        auth.push(5);
        auth.extend_from_slice(b"wrong");
        client.write_all(&auth).await.unwrap();
        client.read_exact(&mut auth_reply).await.unwrap();
        assert_eq!(auth_reply, [1, 1]);
    }

    #[tokio::test]
    async fn max_conns_rejects_excess_connections() {
        let target = echo_server().await;
        let front = token_front(1).await;
        use base64::Engine as _;
        let basic = base64::engine::general_purpose::STANDARD.encode(format!("user:{AUTH_TOKEN}"));
        let connect = format!(
            "CONNECT {target} HTTP/1.1\r\nHost: {target}\r\nProxy-Authorization: Basic {basic}\r\n\r\n"
        );
        let mut first = Client::connect(front.http_addr()).await.unwrap();
        first.write_all(connect.as_bytes()).await.unwrap();
        let head = read_head(&mut first).await;
        assert!(head.starts_with(b"HTTP/1.1 200"), "{head:?}");

        let mut second = Client::connect(front.http_addr()).await.unwrap();
        let mut buf = [0u8; 16];
        let n = tokio::time::timeout(Duration::from_secs(2), second.read(&mut buf))
            .await
            .expect("cap must close the excess connection promptly")
            .unwrap();
        assert_eq!(n, 0);

        first.shutdown().await.unwrap();
        drop(first);
        for _ in 0..20 {
            if front.metrics().snapshot().active == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let mut admitted = false;
        for _ in 0..20 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let mut client = Client::connect(front.http_addr()).await.unwrap();
            client.write_all(connect.as_bytes()).await.unwrap();
            let mut head = [0u8; 12];
            let Ok(Ok(n)) =
                tokio::time::timeout(Duration::from_secs(2), client.read(&mut head)).await
            else {
                continue;
            };
            if n >= 12 && head.starts_with(b"HTTP/1.1 200") {
                admitted = true;
                break;
            }
        }
        assert!(
            admitted,
            "a permit must be released after the first tunnel closes"
        );
    }

    #[tokio::test]
    async fn loopback_socks_chooses_no_auth_for_any_greeting() {
        let target = echo_server().await;
        let front = ProxyFront::start(
            mock_pool(1),
            Arc::new(DirectConnector::new(Duration::from_secs(30))),
            ProxyFrontConfig {
                http_listen: "127.0.0.1:0".into(),
                socks_listen: "127.0.0.1:0".into(),
                connect_timeout: Duration::from_secs(30),
                auth_mode: "loopback".into(),
                auth_token: String::new(),
                allow_lan: false,
                max_conns: 0,
            },
        )
        .await
        .unwrap();
        let mut client = Client::connect(front.socks_addr()).await.unwrap();
        // A Go-parity loopback front does not require the no-auth method to
        // be offered; it still selects no-auth.
        client.write_all(&[5, 1, 2]).await.unwrap();
        let mut choice = [0u8; 2];
        client.read_exact(&mut choice).await.unwrap();
        assert_eq!(choice, [5, 0]);

        let port = target.port();
        let mut req = vec![5u8, 1, 0, 1];
        req.extend_from_slice(&[127, 0, 0, 1]);
        req.extend_from_slice(&port.to_be_bytes());
        client.write_all(&req).await.unwrap();
        let mut reply = [0u8; 10];
        client.read_exact(&mut reply).await.unwrap();
        assert_eq!(reply[1], 0);
        client.write_all(b"loopback").await.unwrap();
        let mut echoed = [0u8; 8];
        client.read_exact(&mut echoed).await.unwrap();
        assert_eq!(&echoed, b"loopback");
    }

    #[tokio::test]
    async fn loopback_auth_refuses_lan_and_non_loopback_listeners() {
        let err = ProxyFront::start(
            mock_pool(1),
            Arc::new(DirectConnector::new(Duration::from_secs(5))),
            ProxyFrontConfig {
                http_listen: "127.0.0.1:0".into(),
                socks_listen: "127.0.0.1:0".into(),
                connect_timeout: Duration::from_secs(5),
                auth_mode: "loopback".into(),
                auth_token: String::new(),
                allow_lan: true,
                max_conns: 0,
            },
        )
        .await
        .err()
        .expect("loopback+allow_lan must be rejected");
        assert!(err.to_string().contains("open proxy"), "{err}");

        let err = ProxyFront::start(
            mock_pool(1),
            Arc::new(DirectConnector::new(Duration::from_secs(5))),
            ProxyFrontConfig {
                http_listen: "0.0.0.0:0".into(),
                socks_listen: "127.0.0.1:0".into(),
                connect_timeout: Duration::from_secs(5),
                auth_mode: "loopback".into(),
                auth_token: String::new(),
                allow_lan: false,
                max_conns: 0,
            },
        )
        .await
        .err()
        .expect("non-loopback listener must be rejected");
        assert!(err.to_string().contains("loopback"), "{err}");
    }

    #[test]
    fn target_parsing_handles_ipv6_and_default_port() {
        assert_eq!(
            normalize_target("[2001:db8::1]:8443").unwrap(),
            "[2001:db8::1]:8443"
        );
        assert_eq!(
            split_host_port("example.com").unwrap(),
            ("example.com".into(), 443)
        );
        assert_eq!(
            split_host_port("example.com:80").unwrap(),
            ("example.com".into(), 80)
        );
        assert!(split_host_port("[::1]").is_ok());
        assert!(normalize_target("bad target").is_err());
    }
}
