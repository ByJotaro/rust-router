//! Userspace TCP/IP stack for one WARP lane.
//!
//! `smoltcp` terminates the IP packets that come out of the boringtun tunnel;
//! a single tokio task owns the interface, the socket set and the WireGuard
//! transport, so one lane costs one task and no OS process. Host-side proxy
//! code gets a full-duplex [`TunnelStream`] backed by bounded channels; the
//! stack never buffers a whole HTTP body, only per-socket windows and
//! 16 KiB relay chunks.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant as StdInstant};

use boringtun::noise::{Tunn, TunnResult};
use bytes::{Buf, Bytes, BytesMut};
use rand::Rng;
use smoltcp::iface::{Config as IfaceConfig, Interface, SocketHandle, SocketSet};
use smoltcp::phy::{Device, DeviceCapabilities, Medium, RxToken, TxToken};
use smoltcp::socket::tcp::{Socket as TcpSocket, SocketBuffer, State as TcpState};
use smoltcp::time::Instant as SmolInstant;
use smoltcp::wire::{
    HardwareAddress, IpAddress, IpCidr, IpEndpoint, IpListenEndpoint, Ipv4Address, Ipv6Address,
};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use tokio_util::sync::PollSender;
use tracing::{debug, trace, warn};

use crate::account::Identity;
use crate::masque::MasqueTunnel;
use crate::transport::PacketTransport;

const MAX_DNS_CACHE_ENTRIES: usize = 256;
const DNS_CACHE_TTL: Duration = Duration::from_secs(120);
const WRITE_CHUNK: usize = 16 * 1024;
const STREAM_CHANNEL_DEPTH: usize = 8;
/// Upper bound on configured route64 source addresses (`/56` = 256 `/64`s).
const MAX_ROUTE64_ADDRESSES: usize = 256;

/// Round-robin IPv6 source pool for the route64 lane.
///
/// smoltcp AnyIP mode accepts every configured source address without the
/// 8-entry `iface-max-addr-count` limit, so each outbound connection gets its
/// own /64 and active connections never force a burned address to be reused.
#[derive(Debug)]
pub(crate) struct SourcePool {
    addresses: Vec<Ipv6Addr>,
    active: Vec<usize>,
    cursor: usize,
}

impl SourcePool {
    pub(crate) fn new(addresses: Vec<Ipv6Addr>) -> Result<Self, String> {
        if addresses.is_empty() {
            return Err("at least one IPv6 source address is required".into());
        }
        if addresses.len() > MAX_ROUTE64_ADDRESSES {
            return Err(format!(
                "too many IPv6 source addresses ({}; max {MAX_ROUTE64_ADDRESSES})",
                addresses.len()
            ));
        }
        if addresses
            .iter()
            .any(|addr| addr.is_unspecified() || addr.is_loopback() || addr.is_multicast())
        {
            return Err("source addresses must be non-loopback IPv6 unicast".into());
        }
        let count = addresses.len();
        // Start at a time-derived offset so a process restart does not begin
        // with the same first /64s that may have been spent earlier in the day.
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as usize)
            .unwrap_or(0);
        let cursor = seed % count;
        Ok(Self {
            active: vec![0; count],
            addresses,
            cursor,
        })
    }

    /// One address to attach to the interface so AnyIP has a local prefix.
    pub(crate) fn sample_address(&self) -> Ipv6Addr {
        self.addresses[0]
    }

    #[cfg(test)]
    pub(crate) fn set_cursor(&mut self, cursor: usize) {
        self.cursor = cursor % self.addresses.len();
    }

    #[cfg(test)]
    pub(crate) fn active(&self, slot: usize) -> usize {
        self.active[slot]
    }

    /// Reserve the next idle source address for one outbound connection.
    pub(crate) fn acquire(&mut self) -> (usize, Ipv6Addr) {
        let count = self.addresses.len();
        for _ in 0..count {
            let idx = self.cursor % count;
            self.cursor = (self.cursor + 1) % count;
            if self.active[idx] == 0 {
                self.active[idx] += 1;
                return (idx, self.addresses[idx]);
            }
        }
        // More than 256 simultaneous dials: share the oldest index rather
        // than blocking; the pool is still far beyond normal concurrency.
        let idx = self.cursor % count;
        self.cursor = (self.cursor + 1) % count;
        self.active[idx] += 1;
        (idx, self.addresses[idx])
    }

    /// Release one reservation taken by [`SourcePool::acquire`].
    pub(crate) fn release(&mut self, slot: usize) {
        if let Some(active) = self.active.get_mut(slot) {
            *active = active.saturating_sub(1);
        }
    }
}

/// A stream that reads/writes through the lane's WARP tunnel.
pub(crate) struct TunnelStream {
    write_tx: mpsc::Sender<WriteMsg>,
    write_poll: PollSender<WriteMsg>,
    read_rx: mpsc::Receiver<Bytes>,
    wake_tx: mpsc::Sender<()>,
    read_buf: Bytes,
    read_off: usize,
    shutdown_sent: bool,
}

pub(crate) enum WriteMsg {
    Data(Bytes),
    Eof,
}

impl TunnelStream {
    fn new(
        write_tx: mpsc::Sender<WriteMsg>,
        read_rx: mpsc::Receiver<Bytes>,
        wake_tx: mpsc::Sender<()>,
    ) -> Self {
        let write_poll = PollSender::new(write_tx.clone());
        Self {
            write_tx,
            write_poll,
            read_rx,
            wake_tx,
            read_buf: Bytes::new(),
            read_off: 0,
            shutdown_sent: false,
        }
    }

    fn wake(&self) {
        let _ = self.wake_tx.try_send(());
    }
}

impl AsyncRead for TunnelStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        loop {
            if self.read_off < self.read_buf.len() {
                let available = &self.read_buf[self.read_off..];
                let n = available.len().min(buf.remaining());
                buf.put_slice(&available[..n]);
                self.read_off += n;
                return Poll::Ready(Ok(()));
            }
            match self.read_rx.poll_recv(cx) {
                Poll::Ready(Some(bytes)) => {
                    self.read_buf = bytes;
                    self.read_off = 0;
                }
                Poll::Ready(None) => return Poll::Ready(Ok(())),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl AsyncWrite for TunnelStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        if self.shutdown_sent {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "tunnel stream is shut down",
            )));
        }
        match self.write_poll.poll_reserve(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(_)) => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "lane stack is gone",
            ))),
            Poll::Ready(Ok(())) => {
                let n = buf.len().min(WRITE_CHUNK);
                let item = WriteMsg::Data(Bytes::copy_from_slice(&buf[..n]));
                if self.write_poll.send_item(item).is_err() {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "lane stack is gone",
                    )));
                }
                self.wake();
                Poll::Ready(Ok(n))
            }
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.shutdown_sent {
            return Poll::Ready(Ok(()));
        }
        match self.write_poll.poll_reserve(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(_)) => {
                self.shutdown_sent = true;
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Ok(())) => {
                let _ = self.write_poll.send_item(WriteMsg::Eof);
                self.shutdown_sent = true;
                self.wake();
                Poll::Ready(Ok(()))
            }
        }
    }
}

impl Drop for TunnelStream {
    fn drop(&mut self) {
        // Closing the sender also makes the stack close the TCP socket after
        // its pending bytes drain; an explicit EOF speeds that up.
        let _ = self.write_tx.try_send(WriteMsg::Eof);
        self.wake();
    }
}

/// A boxed stream used by the proxy fronts. Tests can substitute a plain
/// `TcpStream` here, which keeps the front logic independent of WARP.
pub(crate) trait AsyncStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncStream for T {}
pub(crate) type BoxStream = Box<dyn AsyncStream>;
pub(crate) type DialFuture =
    Pin<Box<dyn std::future::Future<Output = io::Result<BoxStream>> + Send>>;
pub(crate) type DialFn = Arc<dyn Fn(String, u16) -> DialFuture + Send + Sync>;

/// Hostname resolver used by the lane. The queries themselves are ordinary
/// system lookups (documented tradeoff); every TCP byte still leaves through
/// the WARP tunnel. IPv6 answers are preferred so the lane's unique WARP /128
/// is used as the source and not the shared IPv4 anycast.
struct Resolver {
    cache: Mutex<HashMap<String, (StdInstant, Vec<IpAddr>)>>,
}

impl Resolver {
    fn new() -> Self {
        Self {
            cache: Mutex::new(HashMap::new()),
        }
    }

    async fn resolve(&self, host: &str, port: u16) -> io::Result<IpAddr> {
        if let Ok(ip) = host.trim_matches(['[', ']']).parse::<IpAddr>() {
            return Ok(ip);
        }
        if let Some(found) = self.cached(host) {
            return Ok(found);
        }
        let mut addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
            .await
            .map_err(|e| io::Error::new(io::ErrorKind::NotFound, format!("resolve {host}: {e}")))?
            .collect();
        if addrs.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("no address for {host}"),
            ));
        }
        // Prefer IPv6: the lane's registered /128 is the identity the pool
        // counts, and Cloudflare's IPv4 WARP path is one shared anycast.
        addrs.sort_by_key(|a| if a.is_ipv6() { 0 } else { 1 });
        let ips: Vec<IpAddr> = addrs.iter().map(|a| a.ip()).collect();
        if let Ok(mut cache) = self.cache.lock() {
            if cache.len() >= MAX_DNS_CACHE_ENTRIES {
                cache.clear();
            }
            cache.insert(host.to_ascii_lowercase(), (StdInstant::now(), ips.clone()));
        }
        Ok(ips[0])
    }

    fn cached(&self, host: &str) -> Option<IpAddr> {
        let cache = self.cache.lock().ok()?;
        let (at, ips) = cache.get(&host.to_ascii_lowercase())?;
        if at.elapsed() > DNS_CACHE_TTL {
            return None;
        }
        ips.first().copied()
    }
}

/// Handle given to the proxy fronts and the lane probe.
#[derive(Clone)]
pub(crate) struct NetStackHandle {
    cmd_tx: mpsc::Sender<StackCmd>,
    wake_tx: mpsc::Sender<()>,
    resolver: Arc<Resolver>,
    alive: Arc<AtomicBool>,
    handshake_ms: u64,
    endpoint: String,
}

impl NetStackHandle {
    pub(crate) async fn dial(&self, host: impl Into<String>, port: u16) -> io::Result<BoxStream> {
        let host = host.into();
        let ip = self.resolver.resolve(&host, port).await?;
        self.dial_ip(ip, port).await
    }

    /// Connect to an address literal without DNS. The probe uses this so a
    /// cold or broken host resolver cannot stall a lane health check.
    pub(crate) async fn dial_ip(&self, ip: IpAddr, port: u16) -> io::Result<BoxStream> {
        if !self.alive.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "lane stack is gone",
            ));
        }
        let remote = SocketAddr::new(ip, port);
        let (reply_tx, reply_rx) = oneshot::channel();
        self.cmd_tx
            .send(StackCmd::Dial {
                remote,
                reply: reply_tx,
            })
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "lane stack is gone"))?;
        let _ = self.wake_tx.try_send(());
        match reply_rx.await {
            Ok(Ok(stream)) => Ok(Box::new(stream)),
            Ok(Err(message)) => Err(io::Error::new(io::ErrorKind::ConnectionRefused, message)),
            Err(_) => Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "lane stack stopped during dial",
            )),
        }
    }

    /// Minimal HTTP/1.1 GET over the tunnel. Used by `probe()`; responses are
    /// bounded to 64 KiB because the only caller asks for a trace page.
    pub(crate) async fn http_get(
        &self,
        host: &str,
        port: u16,
        path: &str,
        timeout: Duration,
    ) -> io::Result<Vec<u8>> {
        let fut = async {
            let stream = self.dial(host, port).await?;
            self.http_exchange(stream, host, path).await
        };
        tokio::time::timeout(timeout, fut)
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "probe HTTP timeout"))?
    }

    /// Probe helper: HTTP GET to an address literal, with a Host header.
    pub(crate) async fn http_get_addr(
        &self,
        ip: IpAddr,
        host_header: &str,
        port: u16,
        path: &str,
        timeout: Duration,
    ) -> io::Result<Vec<u8>> {
        let fut = async {
            let stream = self.dial_ip(ip, port).await?;
            self.http_exchange(stream, host_header, path).await
        };
        tokio::time::timeout(timeout, fut)
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "probe HTTP timeout"))?
    }

    async fn http_exchange(
        &self,
        mut stream: BoxStream,
        host: &str,
        path: &str,
    ) -> io::Result<Vec<u8>> {
        let request = format!(
            "GET {path} HTTP/1.1\r\nHost: {host}\r\nUser-Agent: rr-warp/0.1\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).await?;
        stream.flush().await?;
        let mut out = Vec::new();
        let mut chunk = [0u8; 8192];
        loop {
            let n = tokio::io::AsyncReadExt::read(&mut stream, &mut chunk).await?;
            if n == 0 {
                break;
            }
            out.extend_from_slice(&chunk[..n]);
            if out.len() > 64 * 1024 {
                break;
            }
            if let Some(pos) = out.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&out[..pos]);
                if let Some(len) = head.lines().find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    if name.eq_ignore_ascii_case("content-length") {
                        value.trim().parse::<usize>().ok()
                    } else {
                        None
                    }
                }) {
                    if out.len() >= pos + 4 + len {
                        break;
                    }
                }
            }
        }
        Ok(out)
    }

    pub(crate) fn handshake_ms(&self) -> u64 {
        self.handshake_ms
    }

    pub(crate) fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub(crate) fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }
}

enum StackCmd {
    Dial {
        remote: SocketAddr,
        reply: oneshot::Sender<Result<TunnelStream, String>>,
    },
}

struct PendingDial {
    reply: oneshot::Sender<Result<TunnelStream, String>>,
    write_tx: mpsc::Sender<WriteMsg>,
    read_rx: mpsc::Receiver<Bytes>,
    deadline: tokio::time::Instant,
    remote: SocketAddr,
    permit: OwnedSemaphorePermit,
}

struct Conn {
    handle: SocketHandle,
    write_rx: mpsc::Receiver<WriteMsg>,
    read_tx: mpsc::Sender<Bytes>,
    pending: BytesMut,
    eof: bool,
    dial: Option<PendingDial>,
    permit: Option<OwnedSemaphorePermit>,
    /// Source slot reserved for this connection in the route64 pool.
    source_slot: Option<usize>,
}

struct RxTok(Vec<u8>);
struct TxTok<'a> {
    queue: &'a mut VecDeque<Vec<u8>>,
}
impl RxToken for RxTok {
    fn consume<R, F: FnOnce(&[u8]) -> R>(self, f: F) -> R {
        f(&self.0)
    }
}
impl TxToken for TxTok<'_> {
    fn consume<R, F: FnOnce(&mut [u8]) -> R>(self, len: usize, f: F) -> R {
        let mut buf = vec![0u8; len];
        let result = f(&mut buf);
        self.queue.push_back(buf);
        result
    }
}

struct QueueDevice {
    rx: VecDeque<Vec<u8>>,
    tx: VecDeque<Vec<u8>>,
    mtu: usize,
}
impl Device for QueueDevice {
    type RxToken<'a> = RxTok;
    type TxToken<'a> = TxTok<'a>;

    fn receive(&mut self, _ts: SmolInstant) -> Option<(Self::RxToken<'_>, Self::TxToken<'_>)> {
        let packet = self.rx.pop_front()?;
        Some((
            RxTok(packet),
            TxTok {
                queue: &mut self.tx,
            },
        ))
    }

    fn transmit(&mut self, _ts: SmolInstant) -> Option<Self::TxToken<'_>> {
        Some(TxTok {
            queue: &mut self.tx,
        })
    }

    fn capabilities(&self) -> DeviceCapabilities {
        let mut caps = DeviceCapabilities::default();
        caps.medium = Medium::Ip;
        caps.max_transmission_unit = self.mtu;
        caps
    }
}

/// The IP tunnel under a smoltcp stack: either boringtun WireGuard or a
/// native MASQUE CONNECT-IP HTTP/2 tunnel. Both expose raw IP packets.
enum TunnelIo {
    Warp {
        tunn: Tunn,
        transport: PacketTransport,
    },
    Masque(MasqueTunnel),
}

impl TunnelIo {
    async fn recv_event(
        &mut self,
        udp_buf: &mut [u8],
        dst: &mut [u8],
        rx: &mut VecDeque<Vec<u8>>,
    ) -> io::Result<()> {
        match self {
            TunnelIo::Warp { tunn, transport } => {
                let n = transport.recv(udp_buf).await.map_err(|e| {
                    io::Error::other(format!("warp transport receive: {e}"))
                })?;
                let src_ip = transport.last_source();
                match tunn.decapsulate(src_ip, &udp_buf[..n], dst) {
                    TunnResult::WriteToTunnelV4(packet, src) => {
                        trace!(%src, len = packet.len(), "tunnel v4 ingress");
                        rx.push_back(packet.to_vec());
                    }
                    TunnResult::WriteToTunnelV6(packet, src) => {
                        trace!(%src, len = packet.len(), "tunnel v6 ingress");
                        rx.push_back(packet.to_vec());
                    }
                    TunnResult::WriteToNetwork(packet) => {
                        let n = packet.len();
                        send_datagram(transport, packet).await?;
                        trace!(n, "wireguard control egress");
                    }
                    TunnResult::Done => {}
                    TunnResult::Err(e) => debug!(error = ?e, "wireguard decapsulate"),
                }
                // Flush packets queued while the session was being set up.
                loop {
                    match tunn.decapsulate(None, &[], dst) {
                        TunnResult::WriteToNetwork(packet) => {
                            let n = packet.len();
                            send_datagram(transport, packet).await?;
                            trace!(n, "wireguard queued egress");
                        }
                        TunnResult::WriteToTunnelV4(packet, _) => {
                            rx.push_back(packet.to_vec());
                        }
                        TunnResult::WriteToTunnelV6(packet, _) => {
                            rx.push_back(packet.to_vec());
                        }
                        TunnResult::Done => break,
                        TunnResult::Err(e) => {
                            debug!(error = ?e, "wireguard queued error");
                            break;
                        }
                    }
                }
                Ok(())
            }
            TunnelIo::Masque(tunnel) => match tunnel.recv_packet().await {
                Ok(Some(packet)) => {
                    rx.push_back(packet);
                    Ok(())
                }
                Ok(None) => Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "masque tunnel closed",
                )),
                Err(e) => Err(io::Error::other(format!("masque receive: {e}"))),
            },
        }
    }

    async fn send_ip(&mut self, packet: &[u8], dst: &mut [u8]) -> io::Result<()> {
        match self {
            TunnelIo::Warp { tunn, transport } => {
                match tunn.encapsulate(packet, dst) {
                    TunnResult::WriteToNetwork(encrypted) => {
                        let n = encrypted.len();
                        send_datagram(transport, encrypted).await?;
                        trace!(n, ip = packet.len(), "wireguard egress");
                    }
                    TunnResult::WriteToTunnelV4(_, _) | TunnResult::WriteToTunnelV6(_, _) => {
                        debug!("unexpected tunnel result from encapsulate");
                    }
                    TunnResult::Done => {}
                    TunnResult::Err(e) => warn!(error = ?e, "wireguard encapsulate"),
                }
                Ok(())
            }
            TunnelIo::Masque(tunnel) => tokio::time::timeout(
                Duration::from_secs(5),
                tunnel.send_packet(packet),
            )
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    "masque send timed out after 5s",
                )
            })?
            .map_err(|e| io::Error::other(format!("masque send: {e}"))),
        }
    }

    async fn update_timers(&mut self, dst: &mut [u8]) -> io::Result<()> {
        match self {
            TunnelIo::Warp { tunn, transport } => loop {
                match tunn.update_timers(dst) {
                    TunnResult::WriteToNetwork(packet) => {
                        let n = packet.len();
                        send_datagram(transport, packet).await?;
                        trace!(n, "wireguard timer egress");
                    }
                    TunnResult::Done => break,
                    TunnResult::Err(e) => {
                        debug!(error = ?e, "wireguard timer");
                        break;
                    }
                    _ => break,
                }
            },
            TunnelIo::Masque(_) => {}
        }
        Ok(())
    }
}

/// Start the lane's stack task. The handshake has already completed; this
/// function only wires smoltcp around the established tunnel.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn(
    identity: &Identity,
    tunn: Tunn,
    transport: PacketTransport,
    mtu: usize,
    tcp_buffer: usize,
    dial_timeout: Duration,
    max_connections: usize,
    handshake_ms: u64,
    endpoint: String,
) -> io::Result<(NetStackHandle, JoinHandle<()>)> {
    let v4 = identity
        .local_v4()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, format!("identity v4: {e}")))?;
    let v6 = identity.local_v6();
    spawn_tunnel(
        Some(v4),
        v6,
        None,
        TunnelIo::Warp { tunn, transport },
        mtu,
        tcp_buffer,
        dial_timeout,
        max_connections,
        handshake_ms,
        endpoint,
        "warp lane stack stopped",
    )
}

/// Start a userspace stack around an established native MASQUE tunnel.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_masque(
    v4: Ipv4Addr,
    v6: Option<Ipv6Addr>,
    tunnel: MasqueTunnel,
    mtu: usize,
    tcp_buffer: usize,
    dial_timeout: Duration,
    max_connections: usize,
    handshake_ms: u64,
    endpoint: String,
) -> io::Result<(NetStackHandle, JoinHandle<()>)> {
    spawn_tunnel(
        Some(v4),
        v6,
        None,
        TunnelIo::Masque(tunnel),
        mtu,
        tcp_buffer,
        dial_timeout,
        max_connections,
        handshake_ms,
        endpoint,
        "masque lane stack stopped",
    )
}

/// Start an IPv6-only stack around an established standard WireGuard
/// session with rotating source `/64` addresses (route64 lane). No IPv4
/// interface address or route is installed; IPv4 dials are rejected.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_route64(
    tunn: Tunn,
    transport: PacketTransport,
    addresses: Vec<Ipv6Addr>,
    mtu: usize,
    tcp_buffer: usize,
    dial_timeout: Duration,
    max_connections: usize,
    handshake_ms: u64,
    endpoint: String,
) -> io::Result<(NetStackHandle, JoinHandle<()>)> {
    let pool = SourcePool::new(addresses)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    spawn_tunnel(
        None,
        None,
        Some(pool),
        TunnelIo::Warp { tunn, transport },
        mtu,
        tcp_buffer,
        dial_timeout,
        max_connections,
        handshake_ms,
        endpoint,
        "route64 lane stack stopped",
    )
}

#[allow(clippy::too_many_arguments)]
fn spawn_tunnel(
    v4: Option<Ipv4Addr>,
    v6: Option<Ipv6Addr>,
    source_pool: Option<SourcePool>,
    tunnel: TunnelIo,
    mtu: usize,
    tcp_buffer: usize,
    dial_timeout: Duration,
    max_connections: usize,
    handshake_ms: u64,
    endpoint: String,
    stop_label: &'static str,
) -> io::Result<(NetStackHandle, JoinHandle<()>)> {
    let (cmd_tx, cmd_rx) = mpsc::channel(64);
    let (wake_tx, wake_rx) = mpsc::channel(1);
    let alive = Arc::new(AtomicBool::new(true));
    let handle = NetStackHandle {
        cmd_tx,
        wake_tx: wake_tx.clone(),
        resolver: Arc::new(Resolver::new()),
        alive: alive.clone(),
        handshake_ms,
        endpoint,
    };
    let task = tokio::spawn(async move {
        let result = run_stack(
            v4,
            v6,
            source_pool,
            tunnel,
            mtu,
            tcp_buffer,
            dial_timeout,
            max_connections,
            cmd_rx,
            wake_rx,
            wake_tx,
        )
        .await;
        alive.store(false, Ordering::Release);
        if let Err(e) = result {
            debug!(error = %e, "{}", stop_label);
        }
    });
    Ok((handle, task))
}

async fn send_datagram(transport: &mut PacketTransport, packet: &[u8]) -> io::Result<()> {
    transport
        .send(packet)
        .await
        .map_err(|e| io::Error::other(format!("warp transport send: {e}")))
}

#[allow(clippy::too_many_arguments)]
async fn run_stack(
    v4: Option<Ipv4Addr>,
    v6: Option<Ipv6Addr>,
    mut source_pool: Option<SourcePool>,
    mut tunnel: TunnelIo,
    mtu: usize,
    tcp_buffer: usize,
    dial_timeout: Duration,
    max_connections: usize,
    mut cmd_rx: mpsc::Receiver<StackCmd>,
    mut wake_rx: mpsc::Receiver<()>,
    wake_keepalive: mpsc::Sender<()>,
) -> io::Result<()> {
    let start = StdInstant::now();
    let now_ms = |start: StdInstant| SmolInstant::from_millis(start.elapsed().as_millis() as i64);
    let mut dev = QueueDevice {
        rx: VecDeque::new(),
        tx: VecDeque::new(),
        mtu,
    };
    let mut iface = Interface::new(
        IfaceConfig::new(HardwareAddress::Ip),
        &mut dev,
        now_ms(start),
    );
    if source_pool.is_some() {
        // route64: accept and source from any address in the routed /56.
        // Without AnyIP smoltcp only knows 8 local addresses and reuses a
        // burned one under concurrency.
        iface.set_any_ip(true);
    }
    iface.update_ip_addrs(|addrs| {
        if let Some(v4) = v4 {
            let _ = addrs.push(IpCidr::new(IpAddress::Ipv4(v4), 32));
        }
        match (&source_pool, v6) {
            (Some(pool), _) => {
                let _ = addrs.push(IpCidr::new(IpAddress::Ipv6(pool.sample_address()), 128));
            }
            (None, Some(v6)) => {
                let _ = addrs.push(IpCidr::new(IpAddress::Ipv6(v6), 128));
            }
            (None, None) => {}
        }
    });
    // Medium::Ip never resolves a link-layer next hop; the default route only
    // has to exist for `Interface::route` to admit off-link destinations.
    if v4.is_some() {
        let _ = iface
            .routes_mut()
            .add_default_ipv4_route(Ipv4Address::new(10, 0, 0, 1));
    }
    if v6.is_some() || source_pool.is_some() {
        let _ = iface
            .routes_mut()
            .add_default_ipv6_route(Ipv6Address::new(0xfe80, 0, 0, 0, 0, 0, 0, 1));
    }

    let mut sockets = SocketSet::new(vec![]);
    let mut conns: HashMap<u64, Conn> = HashMap::new();
    let permits = Arc::new(Semaphore::new(max_connections));
    let next_id = AtomicU64::new(1);
    let mut rng = rand::rngs::OsRng;
    let mut udp_buf = vec![0u8; mtu + 512];
    let mut dst = vec![0u8; mtu + 256];

    loop {
        let now = now_ms(start);
        let delay = if conns.is_empty() {
            // An idle lane has no TCP sockets: waking 20x/s for every one of
            // hundreds of lanes burns CPU with nothing to do. Incoming packets
            // and dials still wake the select immediately; the timer only
            // advances WireGuard keepalive/rekey timers.
            Duration::from_secs(1)
        } else {
            iface
                .poll_delay(now, &sockets)
                .map(|d| {
                    Duration::from_micros(d.total_micros())
                        .clamp(Duration::from_millis(1), Duration::from_millis(50))
                })
                .unwrap_or(Duration::from_millis(2))
        };
        tokio::select! {
            biased;
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(StackCmd::Dial { remote, reply }) => {
                        if reply.is_closed() {
                            continue;
                        }
                        let permit = match permits.clone().try_acquire_owned() {
                            Ok(permit) => permit,
                            Err(_) => {
                                let _ = reply.send(Err(format!(
                                    "lane connection limit ({max_connections}) reached"
                                )));
                                continue;
                            }
                        };
                        let local_port: u16 = loop {
                            let p = rng.gen_range(49_152u32..=65_535) as u16;
                            if !conns.values().any(|c| match sockets.get::<TcpSocket>(c.handle).local_endpoint() {
                                Some(ep) => ep.port == p,
                                None => false,
                            }) {
                                break p;
                            }
                        };
                        let remote_ip = remote.ip();
                        if remote_ip.is_ipv4() && v4.is_none() {
                            let _ = reply.send(Err(format!(
                                "IPv4 dials are not supported on this IPv6-only lane ({remote})"
                            )));
                            continue;
                        }
                        if remote_ip.is_ipv6() && v6.is_none() && source_pool.is_none() {
                            let _ = reply.send(Err(format!(
                                "no IPv6 source address for {remote}"
                            )));
                            continue;
                        }
                        let (source_slot, source_addr) = match source_pool.as_mut() {
                            Some(pool) => {
                                let (slot, addr) = pool.acquire();
                                (Some(slot), Some(addr))
                            }
                            None => (None, None),
                        };
                        let socket = TcpSocket::new(
                            SocketBuffer::new(vec![0u8; tcp_buffer]),
                            SocketBuffer::new(vec![0u8; tcp_buffer]),
                        );
                        let handle = sockets.add(socket);
                        let local_endpoint = IpListenEndpoint {
                            addr: source_addr.map(IpAddress::Ipv6),
                            port: local_port,
                        };
                        let connect_result = {
                            let sock = sockets.get_mut::<TcpSocket>(handle);
                            sock.set_nagle_enabled(false);
                            sock.connect(
                                iface.context(),
                                IpEndpoint::new(IpAddress::from(remote_ip), remote.port()),
                                local_endpoint,
                            )
                        };
                        if let Err(e) = connect_result {
                            if let (Some(pool), Some(slot)) =
                                (source_pool.as_mut(), source_slot)
                            {
                                pool.release(slot);
                            }
                            let _ = reply.send(Err(format!("connect {remote}: {e}")));
                            sockets.remove(handle);
                            continue;
                        }
                        let id = next_id.fetch_add(1, Ordering::Relaxed);
                        let (write_tx, write_rx) = mpsc::channel(STREAM_CHANNEL_DEPTH);
                        let (read_tx, read_rx) = mpsc::channel(STREAM_CHANNEL_DEPTH);
                        conns.insert(id, Conn {
                            handle,
                            write_rx,
                            read_tx,
                            pending: BytesMut::new(),
                            eof: false,
                            source_slot,
                            dial: Some(PendingDial {
                                reply,
                                write_tx,
                                read_rx,
                                deadline: tokio::time::Instant::now() + dial_timeout,
                                remote,
                                permit,
                            }),
                            permit: None,
                        });
                        trace!(%remote, "dial started");
                    }
                    None => return Ok(()),
                }
            }
            _ = wake_rx.recv() => {}
            recv = tunnel.recv_event(&mut udp_buf, &mut dst, &mut dev.rx) => {
                recv?;
            }
            _ = tokio::time::sleep(delay) => {}
        }

        let now = now_ms(start);
        iface.poll(now, &mut dev, &mut sockets);

        while let Some(packet) = dev.tx.pop_front() {
            if let Err(err) = tunnel.send_ip(&packet, &mut dst).await {
                // A single congested send must not tear down the whole lane
                // stack; drop that packet and keep serving. Closed/dead
                // tunnels still surface as fatal errors (and through
                // recv_event on the next loop iteration).
                if err.kind() == io::ErrorKind::TimedOut {
                    debug!(error = %err, "tunnel send timed out; dropping packet");
                    continue;
                }
                return Err(err);
            }
        }
        tunnel.update_timers(&mut dst).await?;

        pump_conns(
            &mut conns,
            &mut sockets,
            &wake_keepalive,
            dial_timeout,
            &mut source_pool,
        );
    }
}

fn pump_conns(
    conns: &mut HashMap<u64, Conn>,
    sockets: &mut SocketSet<'_>,
    wake_tx: &mpsc::Sender<()>,
    _dial_timeout: Duration,
    source_pool: &mut Option<SourcePool>,
) {
    let mut remove = Vec::new();
    for (id, conn) in conns.iter_mut() {
        let sock = sockets.get_mut::<TcpSocket>(conn.handle);
        let state = sock.state();

        if conn.dial.is_some() {
            let established = sock.may_send();
            let expired = match conn.dial.as_ref() {
                Some(pending) => tokio::time::Instant::now() >= pending.deadline,
                None => false,
            };
            if established {
                let pending = conn.dial.take().expect("checked");
                if pending.reply.is_closed() {
                    remove.push(*id);
                } else {
                    let stream =
                        TunnelStream::new(pending.write_tx, pending.read_rx, wake_tx.clone());
                    conn.permit = Some(pending.permit);
                    let _ = pending.reply.send(Ok(stream));
                }
            } else if state == TcpState::Closed || state == TcpState::TimeWait || expired {
                let pending = conn.dial.take().expect("checked");
                let _ = pending
                    .reply
                    .send(Err(format!("connect to {} failed", pending.remote)));
                remove.push(*id);
            }
        }

        if state == TcpState::Closed || state == TcpState::TimeWait {
            remove.push(*id);
            continue;
        }

        // Drain queued host writes into the TCP send window.
        if !conn.pending.is_empty() && sock.can_send() {
            if let Ok(n) = sock.send_slice(&conn.pending) {
                conn.pending.advance(n);
            }
        }
        while conn.pending.is_empty() && sock.can_send() {
            match conn.write_rx.try_recv() {
                Ok(WriteMsg::Data(bytes)) => match sock.send_slice(&bytes) {
                    Ok(n) if n < bytes.len() => conn.pending.extend_from_slice(&bytes[n..]),
                    Ok(_) => {}
                    Err(_) => {
                        conn.pending.extend_from_slice(&bytes);
                        break;
                    }
                },
                Ok(WriteMsg::Eof) => {
                    conn.eof = true;
                    break;
                }
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    conn.eof = true;
                    break;
                }
            }
        }
        if conn.eof && conn.pending.is_empty() && sock.may_send() {
            sock.close();
        }

        // Forward received bytes while the host-side channel has capacity.
        while sock.can_recv() && conn.read_tx.capacity() > 0 {
            let mut chunk = [0u8; WRITE_CHUNK];
            match sock.recv_slice(&mut chunk) {
                Ok(0) => break,
                Ok(n) => {
                    if conn
                        .read_tx
                        .try_send(Bytes::copy_from_slice(&chunk[..n]))
                        .is_err()
                    {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        // Remote half closed: once the receive buffer is drained the host
        // must see EOF. Close our side and let the CLOSED/TIME-WAIT branch
        // remove the entry.
        if state == TcpState::CloseWait && !sock.can_recv() {
            sock.close();
        }
    }
    for id in remove {
        if let Some(conn) = conns.remove(&id) {
            // Free the smoltcp socket (and its two 64 KiB buffers) exactly
            // once per Conn; duplicate ids are harmless because the map
            // entry can only be removed once.
            sockets.remove(conn.handle);
            if let (Some(pool), Some(slot)) = (source_pool.as_mut(), conn.source_slot) {
                pool.release(slot);
            }
            if let Some(pending) = conn.dial {
                let _ = pending
                    .reply
                    .send(Err(format!("connect to {} failed", pending.remote)));
            }
            // Dropping `read_tx` closes the host read half; dropping
            // `write_rx` makes a future host write fail.
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pool_addr(byte: u8) -> Ipv6Addr {
        Ipv6Addr::new(0x2a11, 0x06c7, 0x1105, 0xda00 | byte as u16, 0, 0, 0, 2)
    }

    #[test]
    fn source_pool_rotates_through_the_configured_prefix() {
        let mut pool = SourcePool::new((0..10).map(pool_addr).collect()).unwrap();
        pool.set_cursor(0);
        let mut seen = Vec::new();
        for _ in 0..25 {
            let (slot, addr) = pool.acquire();
            seen.push(addr);
            pool.release(slot);
        }
        let expected: Vec<_> = (0..25).map(|i| pool_addr((i % 10) as u8)).collect();
        assert_eq!(seen, expected);
    }

    #[test]
    fn source_pool_gives_each_active_connection_a_distinct_address() {
        let mut pool = SourcePool::new((0..12).map(pool_addr).collect()).unwrap();
        pool.set_cursor(0);
        let mut held = Vec::new();
        for i in 0..12 {
            let (slot, addr) = pool.acquire();
            assert_eq!(slot, i);
            assert_eq!(addr, pool_addr(i as u8));
            held.push(slot);
        }
        // 13th concurrent dial shares an address instead of blocking.
        let (shared_slot, _) = pool.acquire();
        assert_eq!(shared_slot, 0);
        assert_eq!(pool.active(0), 2);
        pool.release(1);
        let (slot, _) = pool.acquire();
        assert_eq!(slot, 1);
        assert_eq!(pool.active(1), 1);
        let _ = held;
    }

    #[test]
    fn source_pool_rejects_empty_too_many_and_invalid_addresses() {
        assert!(SourcePool::new(Vec::new()).is_err());
        assert!(SourcePool::new(vec![pool_addr(0); 257]).is_err());
        assert!(SourcePool::new(vec![Ipv6Addr::LOCALHOST]).is_err());
        assert!(SourcePool::new(vec![Ipv6Addr::UNSPECIFIED]).is_err());
        assert!(SourcePool::new(vec!["ff02::1".parse().unwrap()]).is_err());
    }

    #[test]
    fn pump_conns_frees_socket_and_fails_pending_dial_once() {
        let mut sockets = SocketSet::new(vec![]);
        let handle = sockets.add(TcpSocket::new(
            SocketBuffer::new(vec![0u8; 2048]),
            SocketBuffer::new(vec![0u8; 2048]),
        ));
        let (write_tx, write_rx) = mpsc::channel(STREAM_CHANNEL_DEPTH);
        let (read_tx, read_rx) = mpsc::channel(STREAM_CHANNEL_DEPTH);
        let (reply_tx, mut reply_rx) = oneshot::channel();
        let permits = Arc::new(Semaphore::new(1));
        let permit = permits.clone().try_acquire_owned().unwrap();
        let mut conns = HashMap::new();
        conns.insert(
            7u64,
            Conn {
                handle,
                write_rx,
                read_tx,
                pending: BytesMut::new(),
                eof: false,
                source_slot: None,
                dial: Some(PendingDial {
                    reply: reply_tx,
                    write_tx,
                    read_rx,
                    deadline: tokio::time::Instant::now() + Duration::from_secs(5),
                    remote: "198.51.100.1:80".parse().unwrap(),
                    permit,
                }),
                permit: None,
            },
        );
        let (wake_tx, _wake_rx) = mpsc::channel(1);
        // A fresh TcpSocket is Closed while its dial is still pending, so
        // pump_conns queues the same id twice. The socket must still be
        // removed exactly once and the pending dial answered with an error.
        pump_conns(
            &mut conns,
            &mut sockets,
            &wake_tx,
            Duration::from_secs(20),
            &mut None,
        );
        assert!(conns.is_empty());
        assert_eq!(sockets.iter().count(), 0);
        let result = reply_rx
            .try_recv()
            .expect("pending dial must be answered on removal");
        assert!(result.is_err());
    }
}
