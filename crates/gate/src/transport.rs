//! TLS transport boundary and the shaped-rustls implementation.
//!
//! The gate's admission is bound to the TLS ClientHello, so the transport must
//! use a fork that can shape it. `shaped-rustls` builds on this workspace and
//! exposes `ClientHelloCustomizer`; a profile (SpikeTLS's byte oracle) is
//! installed on the `ClientConfig` and this module carries the resulting
//! connection as a plain async byte stream.
//!
//! `PlainTcp` is the test-only adapter: the same connection path without TLS,
//! so transport/body tests can run against a local mock.

use std::future::Future;
use std::io;
use std::io::{Read, Write};
use std::pin::Pin;
use std::sync::{Arc, Once};
use std::task::{ready, Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;

use rustls::client::ClientHelloCustomizer;
use rustls::{ClientConfig, ClientConnection, ProtocolVersion};

/// Anything the gate can read from and write to.
pub trait AsyncIo: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncIo for T {}

pub type BoxedStream = Box<dyn AsyncIo>;

/// What the handshake settled on. The probe reports these; the gate can log
/// them without knowing whether the stream is TLS or the test adapter.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TlsInfo {
    pub version: Option<String>,
    pub cipher_suite: Option<String>,
    pub alpn: Option<String>,
}

impl TlsInfo {
    pub fn plain() -> Self {
        Self::default()
    }
}

/// A connected stream plus its handshake facts.
pub struct TransportStream {
    pub io: BoxedStream,
    pub info: TlsInfo,
}

/// One connection attempt: an upstream and, when the lane is pooled, its
/// local HTTP CONNECT proxy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectTarget {
    pub proxy: Option<String>,
    pub host: String,
    pub port: u16,
}

impl ConnectTarget {
    pub fn direct(host: impl Into<String>, port: u16) -> Self {
        Self {
            proxy: None,
            host: host.into(),
            port,
        }
    }

    pub fn via_proxy(proxy: impl Into<String>, host: impl Into<String>, port: u16) -> Self {
        Self {
            proxy: Some(proxy.into()),
            host: host.into(),
            port,
        }
    }
}

/// The transport contract. Object-safe: callers hold `dyn TlsTransport`.
pub trait TlsTransport: Send + Sync {
    fn connect<'a>(
        &'a self,
        target: &'a ConnectTarget,
    ) -> Pin<Box<dyn Future<Output = io::Result<TransportStream>> + Send + 'a>>;
}

/// Production transport: rustls fork that accepts a ClientHello plan.
pub struct ShapedRustlsTransport {
    config: Arc<ClientConfig>,
}

impl ShapedRustlsTransport {
    /// Default configuration with the Mozilla root store and ALPN h1 only
    /// (the official CLI negotiates HTTP/1.1).
    pub fn new() -> io::Result<Self> {
        Ok(Self {
            config: Arc::new(default_config()?),
        })
    }

    /// Use a prebuilt configuration. Install
    /// `config.client_hello_customizer = Some(Arc::new(profile))` to shape the
    /// hello; this module does not guess the profile.
    pub fn from_config(config: Arc<ClientConfig>) -> Self {
        Self { config }
    }

    /// Build the default configuration and install a shape profile.
    pub fn with_customizer(customizer: Arc<dyn ClientHelloCustomizer>) -> io::Result<Self> {
        let mut config = default_config()?;
        config.client_hello_customizer = Some(customizer);
        Ok(Self {
            config: Arc::new(config),
        })
    }

    pub fn config(&self) -> &Arc<ClientConfig> {
        &self.config
    }
}

impl ShapedRustlsTransport {
    /// The production opencode transport: measured CLI hello, host pinned to
    /// the SNI the gate sees. Use this, not `new()`, for live gate traffic.
    pub fn opencode() -> io::Result<Self> {
        Self::with_cli_shape("opencode.ai")
    }

    /// Install the measured opencode CLI hello for `host`.
    pub fn with_cli_shape(host: impl Into<String>) -> io::Result<Self> {
        Self::with_customizer(Arc::new(crate::shape::CliHelloCustomizer::new(host)))
    }

    /// Same, and keep the encoded ClientHello for a proof.
    pub fn with_cli_shape_capture(
        host: impl Into<String>,
        capture: Arc<crate::shape::HelloCapture>,
    ) -> io::Result<Self> {
        Self::with_customizer(Arc::new(crate::shape::CliHelloCustomizer::with_capture(
            host, capture,
        )))
    }
}

/// Install the process-wide rustls provider. shaped-rustls enables aws-lc-rs
/// but does not pick a default; without this, the first `ClientConfig::builder`
/// panics in tests and in any process that constructs one directly.
pub(crate) fn ensure_crypto_provider() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    });
}

pub(crate) fn default_config() -> io::Result<ClientConfig> {
    ensure_crypto_provider();
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let mut config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(config)
}

impl TlsTransport for ShapedRustlsTransport {
    fn connect<'a>(
        &'a self,
        target: &'a ConnectTarget,
    ) -> Pin<Box<dyn Future<Output = io::Result<TransportStream>> + Send + 'a>> {
        let config = Arc::clone(&self.config);
        Box::pin(async move {
            let name = rustls::pki_types::ServerName::try_from(target.host.clone())
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
            let sock: BoxedStream = match &target.proxy {
                Some(proxy) => {
                    Box::new(rr_net::connect_via_proxy(proxy, &target.host, target.port).await?)
                }
                None => {
                    let tcp = TcpStream::connect((target.host.as_str(), target.port)).await?;
                    tcp.set_nodelay(true)?;
                    Box::new(tcp)
                }
            };
            let conn = ClientConnection::new(config, name).map_err(io::Error::other)?;
            let stream = TlsStream::handshake(conn, sock).await?;
            let info = stream.info();
            Ok(TransportStream {
                io: Box::new(stream) as BoxedStream,
                info,
            })
        })
    }
}

/// Async adapter over `rustls::ClientConnection`.
pub struct TlsStream<S> {
    conn: ClientConnection,
    sock: S,
    /// Ciphertext produced by rustls but not yet accepted by the socket.
    pending: Vec<u8>,
    pending_pos: usize,
}

impl<S> TlsStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    pub async fn handshake(conn: ClientConnection, sock: S) -> io::Result<Self> {
        let mut state = Self {
            conn,
            sock,
            pending: Vec::new(),
            pending_pos: 0,
        };
        loop {
            flush_async(
                &mut state.conn,
                &mut state.sock,
                &mut state.pending,
                &mut state.pending_pos,
            )
            .await?;
            if !state.conn.is_handshaking() {
                return Ok(state);
            }
            let mut buf = [0u8; 16 * 1024];
            let n = tokio::io::AsyncReadExt::read(&mut state.sock, &mut buf).await?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed during TLS handshake",
                ));
            }
            state
                .conn
                .read_tls(&mut &buf[..n])
                .map_err(io::Error::other)?;
            state.conn.process_new_packets().map_err(io::Error::other)?;
        }
    }

    /// Handshake facts for a report: TLS version, negotiated suite, ALPN.
    pub fn info(&self) -> TlsInfo {
        let version = self.conn.protocol_version().map(|v| match v {
            ProtocolVersion::TLSv1_2 => "TLS1.2".to_string(),
            ProtocolVersion::TLSv1_3 => "TLS1.3".to_string(),
            other => format!("{other:?}"),
        });
        let cipher_suite = self
            .conn
            .negotiated_cipher_suite()
            .map(|s| format!("{:?}", s.suite()));
        let alpn = self
            .conn
            .alpn_protocol()
            .map(|p| String::from_utf8_lossy(p).into_owned());
        TlsInfo {
            version,
            cipher_suite,
            alpn,
        }
    }

    fn poll_flush_tls(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        loop {
            while self.pending_pos < self.pending.len() {
                match Pin::new(&mut self.sock).poll_write(cx, &self.pending[self.pending_pos..]) {
                    Poll::Ready(Ok(0)) => {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::WriteZero,
                            "socket accepted no TLS bytes",
                        )))
                    }
                    Poll::Ready(Ok(n)) => self.pending_pos += n,
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Pending => return Poll::Pending,
                }
            }
            self.pending.clear();
            self.pending_pos = 0;
            if !self.conn.wants_write() {
                return Poll::Ready(Ok(()));
            }
            if self
                .conn
                .write_tls(&mut self.pending)
                .map_err(io::Error::other)?
                == 0
            {
                return Poll::Ready(Ok(()));
            }
        }
    }
}

async fn flush_async<S>(
    conn: &mut ClientConnection,
    sock: &mut S,
    pending: &mut Vec<u8>,
    pending_pos: &mut usize,
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    loop {
        if *pending_pos < pending.len() {
            sock.write_all(&pending[*pending_pos..]).await?;
            pending.clear();
            *pending_pos = 0;
        }
        if !conn.wants_write() {
            break;
        }
        pending.clear();
        *pending_pos = 0;
        if conn.write_tls(pending).map_err(io::Error::other)? == 0 {
            break;
        }
    }
    sock.flush().await
}

impl<S> AsyncRead for TlsStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let me = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        loop {
            match me.conn.reader().read(buf.initialize_unfilled()) {
                Ok(n) if n > 0 => {
                    buf.advance(n);
                    return Poll::Ready(Ok(()));
                }
                Ok(_) => {}
                // rustls reports "no plaintext yet" as WouldBlock; the bytes
                // that will produce plaintext are still on the socket.
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => return Poll::Ready(Err(io::Error::other(e))),
            }
            ready!(me.poll_flush_tls(cx))?;

            let mut tmp = [0u8; 16 * 1024];
            let mut rbuf = ReadBuf::new(&mut tmp);
            match Pin::new(&mut me.sock).poll_read(cx, &mut rbuf) {
                Poll::Ready(Ok(())) => {
                    let filled = rbuf.filled();
                    if filled.is_empty() {
                        return Poll::Ready(Ok(()));
                    }
                    me.conn
                        .read_tls(&mut &filled[..])
                        .map_err(io::Error::other)?;
                    me.conn.process_new_packets().map_err(io::Error::other)?;
                }
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl<S> AsyncWrite for TlsStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let me = self.get_mut();
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        ready!(me.poll_flush_tls(cx))?;
        let n = me.conn.writer().write(buf).map_err(io::Error::other)?;
        if n == 0 {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "TLS writer accepted no plaintext",
            )));
        }
        // Accept the plaintext into rustls even if the socket cannot take the
        // ciphertext yet; `pending` keeps it and flush retries it.
        match me.poll_flush_tls(cx) {
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            _ => Poll::Ready(Ok(n)),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let me = self.get_mut();
        ready!(me.poll_flush_tls(cx))?;
        Pin::new(&mut me.sock).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let me = self.get_mut();
        me.conn.send_close_notify();
        ready!(me.poll_flush_tls(cx))?;
        Pin::new(&mut me.sock).poll_shutdown(cx)
    }
}

/// Plain TCP adapter for tests and local mocks. It exercises the same proxy
/// CONNECT path, only without the TLS handshake.
#[cfg(any(test, feature = "testing"))]
pub struct PlainTcp;

#[cfg(any(test, feature = "testing"))]
impl TlsTransport for PlainTcp {
    fn connect<'a>(
        &'a self,
        target: &'a ConnectTarget,
    ) -> Pin<Box<dyn Future<Output = io::Result<TransportStream>> + Send + 'a>> {
        Box::pin(async move {
            let io: BoxedStream = match &target.proxy {
                Some(proxy) => {
                    Box::new(rr_net::connect_via_proxy(proxy, &target.host, target.port).await?)
                }
                None => {
                    let tcp = TcpStream::connect((target.host.as_str(), target.port)).await?;
                    tcp.set_nodelay(true)?;
                    Box::new(tcp)
                }
            };
            Ok(TransportStream {
                io,
                info: TlsInfo::plain(),
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::client::{ClientHelloContext, ClientHelloPlan};
    use rustls::Error;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[derive(Debug)]
    struct EmptyPlan;

    impl ClientHelloCustomizer for EmptyPlan {
        fn build_client_hello_plan(
            &self,
            _context: ClientHelloContext<'_>,
        ) -> Result<Option<ClientHelloPlan>, Error> {
            Ok(Some(ClientHelloPlan::new()))
        }
    }

    #[test]
    fn shaped_config_accepts_a_hello_plan() {
        let transport = ShapedRustlsTransport::with_customizer(Arc::new(EmptyPlan)).unwrap();
        assert!(transport.config().client_hello_customizer().is_some());
        assert_eq!(
            transport.config().alpn_protocols,
            vec![b"http/1.1".to_vec()]
        );
        assert!(
            ShapedRustlsTransport::new()
                .unwrap()
                .config()
                .alpn_protocols
                .len()
                == 1
        );
    }

    async fn bind_test_listener() -> TcpListener {
        for port in 29000..29999 {
            if let Ok(l) = TcpListener::bind(("127.0.0.1", port)).await {
                return l;
            }
        }
        panic!("no free test port in 29000-29999");
    }

    #[tokio::test]
    async fn plain_tcp_transport_connects_and_streams() {
        let listener = bind_test_listener().await;
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            sock.write_all(b"hello").await.unwrap();
            sock.shutdown().await.unwrap();
        });
        let mut stream = PlainTcp
            .connect(&ConnectTarget::direct("127.0.0.1", port))
            .await
            .unwrap();
        assert_eq!(stream.info, TlsInfo::plain());
        let mut got = Vec::new();
        stream.io.read_to_end(&mut got).await.unwrap();
        assert_eq!(&got, b"hello");
    }
}
