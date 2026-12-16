//! One streaming upstream attempt through a lane.
//!
//! The gateway hands the gate the exact request bytes it built; this module
//! owns only the wire: CONNECT, TLS, request head, then a streaming response
//! body. Nothing here buffers a successful response, reorders headers, or
//! rewrites the request.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rr_net::{body_kind, read_response_head, request_head_bytes, BodyReader, Headers};
use tokio::io::{AsyncWriteExt, BufReader};

use crate::classify::{classify_response, Classified};
use crate::transport::{BoxedStream, ConnectTarget, TlsInfo, TlsTransport};

/// Refusal bodies are small; this caps the classification peek. The bytes are
/// not discarded: they are replayed to the caller before the live stream.
pub const MAX_ERROR_PEEK: usize = 64 * 1024;

/// Absorb any body read during classification, then continue streaming.
pub struct GateBody {
    prefix: Bytes,
    inner: BodyReader<BufReader<BoxedStream>>,
    idle_timeout: Duration,
}

impl GateBody {
    /// Next body bytes, or `None` at the framed end. Idle time between chunks
    /// is bounded; total stream lifetime is not.
    pub async fn next_chunk(&mut self, max: usize) -> io::Result<Option<Bytes>> {
        if !self.prefix.is_empty() {
            let n = max.min(self.prefix.len()).max(1);
            return Ok(Some(self.prefix.split_to(n)));
        }
        match tokio::time::timeout(self.idle_timeout, self.inner.next_chunk(max)).await {
            Ok(result) => result,
            Err(_) => Err(idle_error(self.idle_timeout)),
        }
    }

    /// Test/offline helper: read the whole remaining body.
    pub async fn read_to_end(&mut self, max_chunk: usize) -> io::Result<Vec<u8>> {
        let mut out = Vec::new();
        while let Some(chunk) = self.next_chunk(max_chunk).await? {
            out.extend_from_slice(&chunk);
        }
        Ok(out)
    }

    /// Bytes already read for classification and still owed to the caller.
    pub fn buffered(&self) -> usize {
        self.prefix.len()
    }

    /// Send TLS close_notify and close the connection without draining the
    /// rest of the body. Used by bounded probes after their prefix.
    pub async fn close(self) -> io::Result<()> {
        let mut reader = self.inner.into_inner();
        reader.flush().await?;
        let mut io = reader.into_inner();
        io.shutdown().await
    }
}

/// A request as the gateway built it, plus the lane to send it through.
#[derive(Clone, Debug)]
pub struct GateRequest {
    /// `host:port` or an `http://` prefixed lane proxy; `None` means direct.
    pub proxy: Option<String>,
    pub host: String,
    pub port: u16,
    pub method: String,
    pub path: String,
    pub headers: Headers,
    pub body: Bytes,
    /// The caller's verdict that the body satisfies the measured gate shape.
    pub shape_ok: bool,
}

impl GateRequest {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        proxy: Option<String>,
        host: impl Into<String>,
        port: u16,
        method: impl Into<String>,
        path: impl Into<String>,
        headers: Headers,
        body: impl Into<Bytes>,
        shape_ok: bool,
    ) -> Self {
        Self {
            proxy,
            host: host.into(),
            port,
            method: method.into(),
            path: path.into(),
            headers,
            body: body.into(),
            shape_ok,
        }
    }
}

/// One completed response head plus its still-streaming body.
pub struct GateResponse {
    pub status: u16,
    pub reason: String,
    pub headers: Headers,
    /// Present when the status can carry a refusal (>= 400).
    pub classification: Option<Classified>,
    pub tls: TlsInfo,
    pub body: GateBody,
}

/// Timeouts for one attempt. The body itself has no total deadline, only an
/// idle deadline between chunks, because SSE turns can stay open for minutes.
#[derive(Clone, Copy, Debug)]
pub struct GateTimeouts {
    pub connect: Duration,
    pub write: Duration,
    pub response_head: Duration,
    pub body_idle: Duration,
}

impl Default for GateTimeouts {
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(10),
            write: Duration::from_secs(60),
            response_head: Duration::from_secs(60),
            body_idle: Duration::from_secs(90),
        }
    }
}

/// The streaming client. Holds a transport so tests can inject the plain TCP
/// adapter, while production uses shaped rustls.
pub struct GateClient {
    transport: Arc<dyn TlsTransport>,
    timeouts: GateTimeouts,
}

impl GateClient {
    pub fn new(transport: Arc<dyn TlsTransport>) -> Self {
        Self {
            transport,
            timeouts: GateTimeouts::default(),
        }
    }

    pub fn with_timeouts(transport: Arc<dyn TlsTransport>, timeouts: GateTimeouts) -> Self {
        Self {
            transport,
            timeouts,
        }
    }

    pub fn timeouts(&self) -> GateTimeouts {
        self.timeouts
    }

    pub async fn execute(&self, req: GateRequest) -> io::Result<GateResponse> {
        self.execute_with_timeouts(req, self.timeouts).await
    }

    /// One attempt with an explicit dial budget. The sweep uses this to cut
    /// CONNECT/TLS to 3 s after the first day-scale refusal, exactly like the
    /// Go transport (`dialBudget = 3 s`): a silent lane must not eat the
    /// whole sweep once the fleet is known walled. The response phase keeps
    /// its own generous deadline.
    pub async fn execute_with_timeouts(
        &self,
        req: GateRequest,
        timeouts: GateTimeouts,
    ) -> io::Result<GateResponse> {
        let target = match &req.proxy {
            Some(proxy) => ConnectTarget::via_proxy(proxy.clone(), req.host.clone(), req.port),
            None => ConnectTarget::direct(req.host.clone(), req.port),
        };

        let connected = match tokio::time::timeout(
            timeouts.connect,
            self.transport.connect(&target),
        )
        .await
        {
            Ok(Ok(stream)) => stream,
            Ok(Err(e)) => return Err(e),
            Err(_) => {
                return Err(timeout_error(
                    "CONNECT/TLS handshake",
                    timeouts.connect,
                ))
            }
        };
        let mut io = connected.io;
        let head = request_head_bytes(&req.method, &req.path, &req.headers)?;

        let write = async {
            io.write_all(&head).await?;
            if !req.body.is_empty() {
                io.write_all(&req.body).await?;
            }
            io.flush().await
        };
        match tokio::time::timeout(timeouts.write, write).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return Err(e),
            Err(_) => return Err(timeout_error("request write", timeouts.write)),
        }

        let mut reader = BufReader::new(io);
        let head = match tokio::time::timeout(
            timeouts.response_head,
            read_response_head(&mut reader),
        )
        .await
        {
            Ok(Ok(head)) => head,
            Ok(Err(e)) => return Err(e),
            Err(_) => return Err(timeout_error("response head", timeouts.response_head)),
        };

        let kind = body_kind(&head)?;
        let mut body = GateBody {
            prefix: Bytes::new(),
            inner: BodyReader::new(reader, kind),
            idle_timeout: timeouts.body_idle,
        };

        let classification = if head.status >= 400 {
            let mut peek = Vec::new();
            while peek.len() < MAX_ERROR_PEEK {
                let want = MAX_ERROR_PEEK - peek.len();
                match body.next_chunk(want).await {
                    Ok(Some(chunk)) => peek.extend_from_slice(&chunk),
                    Ok(None) => break,
                    Err(e) => return Err(e),
                }
            }
            let classified = classify_response(&head, &peek, req.shape_ok);
            body.prefix = Bytes::from(peek);
            classified
        } else {
            None
        };

        Ok(GateResponse {
            status: head.status,
            reason: head.reason,
            headers: head.headers,
            classification,
            tls: connected.info,
            body,
        })
    }
}

fn timeout_error(what: &str, duration: Duration) -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        format!("{what} timed out after {duration:?}"),
    )
}

fn idle_error(duration: Duration) -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        format!("response body idle for {duration:?}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    use rcgen::generate_simple_self_signed;
    use rr_common::GateErrorKind;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
    use rustls::{ClientConfig, RootCertStore, ServerConfig, ServerConnection, StreamOwned};

    use crate::classify::Refusal;
    use crate::probe::{probe_with, PROBE_PEEK_BYTES};
    use crate::shape::{CliHelloCustomizer, HelloCapture};
    use crate::transport::ShapedRustlsTransport;

    fn test_cert() -> (CertificateDer<'static>, Vec<u8>) {
        let key = generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let cert = key.cert.der().clone();
        let key_der = key.key_pair.serialize_der();
        (cert, key_der)
    }

    fn server_config(cert: CertificateDer<'static>, key_der: Vec<u8>) -> Arc<ServerConfig> {
        crate::transport::ensure_crypto_provider();
        let mut cfg = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_der)),
            )
            .unwrap();
        cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
        Arc::new(cfg)
    }

    fn client_config(cert: CertificateDer<'static>) -> ClientConfig {
        crate::transport::ensure_crypto_provider();
        let mut roots = RootCertStore::empty();
        roots.add(cert).unwrap();
        let mut cfg = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
        cfg
    }

    fn header_value(req: &[u8], name: &str) -> Option<String> {
        String::from_utf8_lossy(req).split("\r\n").find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.eq_ignore_ascii_case(name).then(|| v.trim().to_string())
        })
    }

    /// Accept one TLS client, capture the exact request bytes, send `response`.
    fn start_tls_server(
        config: Arc<ServerConfig>,
        response: Vec<u8>,
    ) -> (u16, std::thread::JoinHandle<Vec<u8>>) {
        start_tls_server_mode(config, response, false)
    }

    /// Same server, but a client is expected to close before the response is
    /// fully written (bounded probe test).
    fn start_tls_server_tolerant(
        config: Arc<ServerConfig>,
        response: Vec<u8>,
    ) -> (u16, std::thread::JoinHandle<Vec<u8>>) {
        start_tls_server_mode(config, response, true)
    }

    fn start_tls_server_mode(
        config: Arc<ServerConfig>,
        response: Vec<u8>,
        tolerant: bool,
    ) -> (u16, std::thread::JoinHandle<Vec<u8>>) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = std::thread::spawn(move || {
            let (tcp, _) = listener.accept().unwrap();
            tcp.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
            tcp.set_write_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let conn = ServerConnection::new(config).unwrap();
            let mut stream = StreamOwned::new(conn, tcp);
            let mut req = Vec::new();
            let mut one = [0u8; 1];
            while !req.ends_with(b"\r\n\r\n") {
                stream.read_exact(&mut one).unwrap();
                req.push(one[0]);
            }
            let body_len = header_value(&req, "content-length")
                .map(|v| v.parse::<usize>().unwrap())
                .unwrap_or(0);
            let mut body = vec![0u8; body_len];
            stream.read_exact(&mut body).unwrap();
            req.extend_from_slice(&body);
            if tolerant {
                let _ = stream.write_all(&response);
                let _ = stream.flush();
            } else {
                stream.write_all(&response).unwrap();
                stream.flush().unwrap();
            }
            req
        });
        (port, handle)
    }

    fn chunked_200(body: &[u8]) -> Vec<u8> {
        let mut out = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
        for part in body.chunks(6) {
            out.extend_from_slice(format!("{:x}\r\n", part.len()).as_bytes());
            out.extend_from_slice(part);
            out.extend_from_slice(b"\r\n");
        }
        out.extend_from_slice(b"0\r\n\r\n");
        out
    }

    fn timeouts() -> GateTimeouts {
        GateTimeouts {
            connect: Duration::from_secs(30),
            write: Duration::from_secs(30),
            response_head: Duration::from_secs(30),
            body_idle: Duration::from_secs(30),
        }
    }

    #[tokio::test]
    async fn tls_exchange_streams_and_request_bytes_are_exact() {
        let (cert, key_der) = test_cert();
        let server = server_config(cert.clone(), key_der);
        let sse = b"data: one\n\ndata: two\n\n";
        let (port, handle) = start_tls_server(server, chunked_200(sse));

        let capture = Arc::new(HelloCapture::default());
        let mut cfg = client_config(cert);
        cfg.client_hello_customizer = Some(Arc::new(CliHelloCustomizer::with_capture(
            "localhost",
            capture.clone(),
        )));
        let transport = Arc::new(ShapedRustlsTransport::from_config(Arc::new(cfg)));
        let client = GateClient::with_timeouts(transport, timeouts());

        let mut headers = Headers::new();
        headers.push("Host", format!("localhost:{port}"));
        headers.push("Content-Type", "application/json");
        headers.push("Content-Length", "7");
        headers.push("X-Order", "a");
        headers.push("x-order", "b");
        let req = GateRequest::new(
            None,
            "localhost",
            port,
            "POST",
            "/v1/chat/completions",
            headers,
            b"{\"x\":1}".as_slice(),
            true,
        );
        let mut resp = client.execute(req).await.unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(resp.tls.version.as_deref(), Some("TLS1.3"));
        assert_eq!(resp.tls.alpn.as_deref(), Some("http/1.1"));
        assert!(resp
            .tls
            .cipher_suite
            .as_deref()
            .is_some_and(|s| s.contains("TLS13")));

        let mut got = Vec::new();
        while let Some(chunk) = resp.body.next_chunk(1024).await.unwrap() {
            got.extend_from_slice(&chunk);
        }
        assert_eq!(got, sse);

        let received = handle.join().unwrap();
        let head_end = received.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        let expected = format!(
            "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost:{port}\r\nContent-Type: application/json\r\nContent-Length: 7\r\nX-Order: a\r\nx-order: b\r\n\r\n"
        );
        assert_eq!(
            &received[..head_end],
            expected.as_bytes(),
            "request head changed"
        );
        assert_eq!(&received[head_end..], b"{\"x\":1}");

        let hello = capture.take().expect("no shaped hello captured");
        assert!(
            hello.windows("localhost".len()).any(|w| w == b"localhost"),
            "SNI missing from the shaped hello"
        );
    }

    #[tokio::test]
    async fn refusal_peek_classifies_and_replays_the_whole_body() {
        let (cert, key_der) = test_cert();
        let server = server_config(cert.clone(), key_der);
        let refusal = br#"{"type":"error","error":{"type":"FreeUsageLimitError","message":"Free usage limit reached"}}"#;
        let mut response = format!(
            "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nRetry-After: 21877\r\nContent-Length: {}\r\n\r\n",
            refusal.len()
        )
        .into_bytes();
        response.extend_from_slice(refusal);
        let (port, handle) = start_tls_server(server, response);

        let cfg = client_config(cert);
        let transport = Arc::new(ShapedRustlsTransport::from_config(Arc::new(cfg)));
        let client = GateClient::with_timeouts(transport, timeouts());
        let mut headers = Headers::new();
        headers.push("Host", format!("localhost:{port}"));
        headers.push("Content-Length", "2");
        let req = GateRequest::new(
            None,
            "localhost",
            port,
            "POST",
            "/inference",
            headers,
            b"{}".as_slice(),
            true,
        );
        let mut resp = client.execute(req).await.unwrap();
        assert_eq!(resp.status, 429);
        let class = resp.classification.as_ref().expect("unclassified 429");
        assert_eq!(class.refusal, Refusal::DayScale);
        assert_eq!(class.kind, GateErrorKind::Session);
        assert_eq!(class.retry_after_s, Some(21877));
        assert_eq!(resp.body.buffered(), refusal.len());
        let body = resp.body.read_to_end(1024).await.unwrap();
        assert_eq!(body, refusal);
        handle.join().unwrap();
    }

    #[tokio::test]
    async fn probe_api_200_reads_only_a_bounded_prefix() {
        let (cert, key_der) = test_cert();
        let server = server_config(cert.clone(), key_der);
        let full = vec![b'x'; 3000];
        let (port, handle) = start_tls_server_tolerant(server, chunked_200(&full));
        let cfg = client_config(cert);
        let transport = Arc::new(ShapedRustlsTransport::from_config(Arc::new(cfg)));

        let probe = probe_with(
            None,
            "localhost",
            port,
            "x-free",
            Duration::from_secs(30),
            transport,
        )
        .await
        .unwrap();
        assert_eq!(probe.status, 200);
        assert!(probe.classification.is_none());
        assert!(!probe.body_peek.is_empty());
        assert!(probe.body_peek.len() <= PROBE_PEEK_BYTES);
        assert!(
            probe.body_peek.len() < full.len(),
            "whole stream was drained"
        );
        assert!(probe.elapsed_ms < 30_000);
        handle.join().unwrap();
    }

    #[tokio::test]
    async fn probe_api_429_carries_classification_and_retry_after() {
        let (cert, key_der) = test_cert();
        let server = server_config(cert.clone(), key_der);
        let refusal = br#"{"type":"error","error":{"type":"FreeUsageLimitError","message":"Free usage limit reached"}}"#;
        let mut response = format!(
            "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nRetry-After: 21877\r\nContent-Length: {}\r\n\r\n",
            refusal.len()
        )
        .into_bytes();
        response.extend_from_slice(refusal);
        let (port, handle) = start_tls_server(server, response);
        let cfg = client_config(cert);
        let transport = Arc::new(ShapedRustlsTransport::from_config(Arc::new(cfg)));

        let probe = probe_with(
            None,
            "localhost",
            port,
            "x-free",
            Duration::from_secs(30),
            transport,
        )
        .await
        .unwrap();
        assert_eq!(probe.status, 429);
        let class = probe.classification.expect("unclassified 429");
        assert_eq!(class.refusal, Refusal::DayScale);
        assert_eq!(probe.retry_after, Some(21877));
        assert!(probe
            .body_peek
            .windows(b"FreeUsageLimitError".len())
            .any(|w| w == b"FreeUsageLimitError"));
        handle.join().unwrap();
    }
}
