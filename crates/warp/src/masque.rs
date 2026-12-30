//! Native Cloudflare MASQUE (CONNECT-IP over HTTP/2) client.
//!
//! A [`MasqueTunnel`] owns one TLS + HTTP/2 session to a Cloudflare MASQUE
//! endpoint (the same transport the official WARP client and mihomo use when
//! `network: h2` is configured). IP packets travel as RFC 9297 DATAGRAM
//! capsules (capsule type 0) on a single `CONNECT` stream:
//!
//! * outbound: `type=0` varint, length varint, raw IP packet;
//! * inbound: the same framing, with non-DATAGRAM capsules ignored.
//!
//! The caller supplies raw IP packets (typically bridged through a userspace
//! TCP/IP stack such as the crate's `smoltcp` netstack) and receives raw IP
//! packets. TLS uses mutual authentication: the account's SEC1 P-256 private
//! key becomes a self-signed client certificate, and the server leaf
//! certificate is pinned to the account's registered SPKI public key.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use base64::Engine as _;
use bytes::Bytes;
use std_rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use std_rustls::pki_types::{
    CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime,
};
use std_rustls::{
    CertificateError, DigitallySignedStruct, Error as TlsError, OtherError, SignatureScheme,
};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, oneshot};

/// HTTP/2 `:authority`/`:path` target of the CONNECT-IP request. This is the
/// value used by the official client and by usque/mihomo; the TCP connection
/// still goes to [`MasqueConfig::server_host`].
const CONNECT_URI: &str = "https://cloudflareaccess.com:443";
/// `cf-connect-proto` value selecting CONNECT-IP.
const CONNECT_PROTO: &str = "cf-connect-ip";
/// RFC 9297 DATAGRAM capsule type carrying an IP packet.
const DATAGRAM_CAPSULE_TYPE: u64 = 0;
/// Upper bound for one inbound capsule payload; protects the read buffer from
/// a malformed or hostile length prefix.
const MAX_CAPSULE_PAYLOAD: usize = 1 << 20;
/// Default SNI for the consumer MASQUE endpoint.
const DEFAULT_SNI: &str = "consumer-masque.cloudflareclient.com";
/// Default TCP port for the consumer MASQUE endpoint.
const DEFAULT_PORT: u16 = 443;

/// Everything needed to open one MASQUE tunnel.
#[derive(Debug, Clone)]
pub struct MasqueConfig {
    /// Endpoint host or IP, e.g. `162.159.198.2`.
    pub server_host: String,
    /// Endpoint TCP port, usually 443.
    pub server_port: u16,
    /// Account private key: SEC1 DER, as stored (base64-decoded) in mihomo's
    /// `private-key` field.
    pub private_key_der: Vec<u8>,
    /// Account public key: SPKI DER, as stored (base64-decoded) in mihomo's
    /// `public-key` field. The server leaf certificate must carry exactly this
    /// SubjectPublicKeyInfo.
    pub server_pubkey_spki: Vec<u8>,
    /// TLS SNI, e.g. `consumer-masque.cloudflareclient.com`.
    pub sni: String,
    /// Address assigned to this tunnel's IPv4 side (from mihomo `ip`).
    pub ipv4: std::net::Ipv4Addr,
    /// Address assigned to this tunnel's IPv6 side (from mihomo `ipv6`).
    pub ipv6: std::net::Ipv6Addr,
}

impl MasqueConfig {
    /// Build a config from a mihomo/clash YAML document by proxy name.
    ///
    /// The proxy must be `type: masque` and carry `server`, `port`,
    /// `private-key`, `public-key`, `sni`, `ip` and `ipv6`; missing address
    /// fields default to the unspecified address so IPv4-only or IPv6-only
    /// accounts still load.
    pub fn from_mihomo_yaml(yaml: &str, masque_name: &str) -> Result<Self, String> {
        let doc: MihomoDoc =
            serde_yaml::from_str(yaml).map_err(|e| format!("parse mihomo yaml: {e}"))?;
        let proxies = doc
            .proxies
            .ok_or_else(|| "mihomo yaml has no `proxies` list".to_string())?;
        let proxy = proxies
            .into_iter()
            .find(|p| p.name.as_deref() == Some(masque_name))
            .ok_or_else(|| format!("masque proxy `{masque_name}` not found in yaml"))?;

        if let Some(kind) = proxy.proxy_type.as_deref() {
            if !kind.eq_ignore_ascii_case("masque") {
                return Err(format!(
                    "proxy `{masque_name}` is type `{kind}`, expected `masque`"
                ));
            }
        }

        let server_host = proxy
            .server
            .ok_or_else(|| format!("masque proxy `{masque_name}` has no `server`"))?;
        let server_port = proxy.port.unwrap_or(DEFAULT_PORT);
        let private_key = proxy
            .private_key
            .ok_or_else(|| format!("masque proxy `{masque_name}` has no `private-key`"))?;
        let public_key = proxy
            .public_key
            .ok_or_else(|| format!("masque proxy `{masque_name}` has no `public-key`"))?;
        let sni = proxy
            .sni
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_SNI.to_string());
        let private_key_der = decode_base64(&private_key)?;
        let server_pubkey_spki = decode_base64(&public_key)?;
        if private_key_der.is_empty() {
            return Err(format!(
                "masque proxy `{masque_name}` has an empty private key"
            ));
        }
        if server_pubkey_spki.is_empty() {
            return Err(format!(
                "masque proxy `{masque_name}` has an empty public key"
            ));
        }

        Ok(Self {
            server_host,
            server_port,
            private_key_der,
            server_pubkey_spki,
            sni,
            ipv4: parse_ipv4(proxy.ip.as_deref())?,
            ipv6: parse_ipv6(proxy.ipv6.as_deref())?,
        })
    }
}

#[derive(serde::Deserialize)]
struct MihomoDoc {
    proxies: Option<Vec<MihomoProxy>>,
}

#[derive(serde::Deserialize)]
struct MihomoProxy {
    name: Option<String>,
    #[serde(rename = "type")]
    proxy_type: Option<String>,
    server: Option<String>,
    port: Option<u16>,
    #[serde(rename = "private-key")]
    private_key: Option<String>,
    #[serde(rename = "public-key")]
    public_key: Option<String>,
    sni: Option<String>,
    ip: Option<String>,
    ipv6: Option<String>,
}

pub(crate) fn decode_base64(value: &str) -> Result<Vec<u8>, String> {
    let compact: String = value
        .lines()
        .filter(|line| !line.trim_start().starts_with("-----"))
        .flat_map(|line| line.chars())
        .filter(|c| !c.is_whitespace())
        .collect();
    base64::engine::general_purpose::STANDARD
        .decode(&compact)
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(&compact))
        .map_err(|e| format!("base64 decode: {e}"))
}

pub(crate) fn parse_ipv4(raw: Option<&str>) -> Result<std::net::Ipv4Addr, String> {
    match raw {
        None => Ok(std::net::Ipv4Addr::UNSPECIFIED),
        Some(value) => value
            .split('/')
            .next()
            .unwrap_or(value)
            .trim()
            .parse()
            .map_err(|e| format!("invalid ipv4 address `{value}`: {e}")),
    }
}

pub(crate) fn parse_ipv6(raw: Option<&str>) -> Result<std::net::Ipv6Addr, String> {
    match raw {
        None => Ok(std::net::Ipv6Addr::UNSPECIFIED),
        Some(value) => value
            .split('/')
            .next()
            .unwrap_or(value)
            .trim()
            .parse()
            .map_err(|e| format!("invalid ipv6 address `{value}`: {e}")),
    }
}

/// One live MASQUE tunnel. Cheap to poll: [`send_packet`](Self::send_packet)
/// and [`recv_packet`](Self::recv_packet) talk to background h2 bridge tasks.
pub struct MasqueTunnel {
    send_tx: mpsc::Sender<OutboundFrame>,
    recv_rx: mpsc::Receiver<Result<Vec<u8>, String>>,
    tasks: [tokio::task::JoinHandle<()>; 3],
    closed: Arc<AtomicBool>,
}

type OutboundFrame = (Vec<u8>, oneshot::Sender<Result<(), String>>);

impl MasqueTunnel {
    /// Open a TLS 1.3 + HTTP/2 CONNECT-IP tunnel over an already-connected
    /// byte stream (usually `TcpStream::connect((server_host, server_port))`).
    ///
    /// The handshake proves the server leaf certificate carries the pinned
    /// account SPKI and that ALPN negotiated `h2`, then issues a CONNECT
    /// request with `cf-connect-proto: cf-connect-ip`. A non-200 response is
    /// an error. On success the connection driver and the two packet bridge
    /// tasks are running.
    pub async fn connect<S>(cfg: &MasqueConfig, io: S) -> Result<Self, String>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (certs, key) = build_client_identity(cfg)?;

        // classically-keyed provider matches `pq-enabled: false`.
        #[allow(deprecated)]
        let provider = std_rustls::crypto::ring::default_provider();
        let sig_algs = provider.signature_verification_algorithms;
        let verifier = Arc::new(PinnedServerSpki {
            expected_spki: cfg.server_pubkey_spki.clone(),
            sig_algs,
        });
        let mut tls_config = std_rustls::ClientConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()
            .map_err(|e| format!("tls protocol versions: {e}"))?
            .dangerous()
            .with_custom_certificate_verifier(verifier)
            .with_client_auth_cert(certs, key)
            .map_err(|e| format!("tls client certificate: {e}"))?;
        tls_config.alpn_protocols = vec![b"h2".to_vec()];

        let connector = tokio_rustls::TlsConnector::from(Arc::new(tls_config));
        let server_name = ServerName::try_from(cfg.sni.clone())
            .map_err(|e| format!("invalid masque sni `{}`: {e}", cfg.sni))?;
        let tls = connector
            .connect(server_name, io)
            .await
            .map_err(|e| format!("masque tls handshake: {e}"))?;

        let alpn = tls.get_ref().1.alpn_protocol().map(|p| p.to_vec());
        if alpn.as_deref() != Some(b"h2".as_slice()) {
            return Err(format!(
                "masque tls: expected ALPN h2, got {:?}",
                alpn.as_deref().map(String::from_utf8_lossy)
            ));
        }

        let (mut send_request, connection) = h2::client::handshake(tls)
            .await
            .map_err(|e| format!("masque h2 handshake: {e}"))?;
        let conn_task = tokio::spawn(async move {
            let _ = connection.await;
        });

        let request = match http::Request::builder()
            .method(http::Method::CONNECT)
            .uri(CONNECT_URI)
            .header("cf-connect-proto", CONNECT_PROTO)
            .header("pq-enabled", "false")
            .body(())
        {
            Ok(request) => request,
            Err(e) => {
                conn_task.abort();
                return Err(format!("masque connect request: {e}"));
            }
        };

        let (response_future, send_stream) = match send_request.send_request(request, false) {
            Ok(pair) => pair,
            Err(e) => {
                conn_task.abort();
                return Err(format!("masque send CONNECT: {e}"));
            }
        };
        let response = match response_future.await {
            Ok(response) => response,
            Err(e) => {
                conn_task.abort();
                return Err(format!("masque CONNECT response: {e}"));
            }
        };
        let status = response.status();
        if status != http::StatusCode::OK {
            conn_task.abort();
            return Err(format!("masque CONNECT rejected: HTTP {status}"));
        }
        let recv_stream = response.into_body();

        let closed = Arc::new(AtomicBool::new(false));
        let (send_tx, send_rx) = mpsc::channel::<OutboundFrame>(64);
        let (recv_tx, recv_rx) = mpsc::channel::<Result<Vec<u8>, String>>(64);

        let writer = tokio::spawn(writer_task(send_stream, send_rx));
        let reader = tokio::spawn(reader_task(recv_stream, recv_tx));

        Ok(Self {
            send_tx,
            recv_rx,
            tasks: [conn_task, writer, reader],
            closed,
        })
    }

    /// Queue one raw IP packet as a DATAGRAM capsule and wait until the h2
    /// stream accepted it (flow-control capacity was granted and the DATA
    /// frame was buffered) or the tunnel is gone.
    pub async fn send_packet(&self, packet: &[u8]) -> Result<(), String> {
        if packet.is_empty() {
            return Err("masque: refusing to send an empty packet".to_string());
        }
        if self.closed.load(Ordering::Acquire) {
            return Err("masque tunnel closed".to_string());
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        self.send_tx
            .send((packet.to_vec(), ack_tx))
            .await
            .map_err(|_| "masque tunnel closed".to_string())?;
        match ack_rx.await {
            Ok(result) => result,
            Err(_) => Err("masque tunnel closed".to_string()),
        }
    }

    /// Receive the next raw IP packet from an inbound DATAGRAM capsule.
    ///
    /// Non-DATAGRAM capsules and stream control are skipped. `Ok(None)` means
    /// the peer closed the CONNECT stream / connection.
    pub async fn recv_packet(&mut self) -> Result<Option<Vec<u8>>, String> {
        match self.recv_rx.recv().await {
            Some(Ok(packet)) => Ok(Some(packet)),
            Some(Err(e)) => Err(e),
            None => Ok(None),
        }
    }

    /// Abort the connection driver and both bridge tasks. Safe to call more
    /// than once; subsequent sends fail immediately and receives end.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl Drop for MasqueTunnel {
    fn drop(&mut self) {
        self.close();
    }
}

async fn writer_task(
    mut send_stream: h2::SendStream<Bytes>,
    mut rx: mpsc::Receiver<OutboundFrame>,
) {
    while let Some((packet, ack)) = rx.recv().await {
        let frame = encode_datagram_capsule(&packet);
        let frame_len = frame.len();

        send_stream.reserve_capacity(frame_len);
        let capacity = loop {
            match std::future::poll_fn(|cx| send_stream.poll_capacity(cx)).await {
                Some(Ok(capacity)) if capacity >= frame_len => break Ok(()),
                Some(Ok(_)) => continue,
                Some(Err(e)) => break Err(format!("masque h2 send capacity: {e}")),
                None => break Err("masque tunnel closed".to_string()),
            }
        };

        let result = match capacity {
            Ok(()) => send_stream
                .send_data(Bytes::from(frame), false)
                .map_err(|e| format!("masque h2 send data: {e}")),
            Err(e) => Err(e),
        };
        let failed = result.is_err();
        let _ = ack.send(result);
        if failed {
            break;
        }
    }
}

async fn reader_task(mut recv_stream: h2::RecvStream, tx: mpsc::Sender<Result<Vec<u8>, String>>) {
    let mut buf: Vec<u8> = Vec::with_capacity(4096);
    loop {
        match recv_stream.data().await {
            Some(Ok(chunk)) => {
                if let Err(e) = recv_stream.flow_control().release_capacity(chunk.len()) {
                    let _ = tx
                        .send(Err(format!("masque h2 release capacity: {e}")))
                        .await;
                    return;
                }
                buf.extend_from_slice(&chunk);
                loop {
                    match parse_datagram_capsule(&mut buf) {
                        Ok(Some(packet)) => {
                            if tx.send(Ok(packet)).await.is_err() {
                                return;
                            }
                        }
                        Ok(None) => break,
                        Err(e) => {
                            let _ = tx.send(Err(e)).await;
                            return;
                        }
                    }
                }
            }
            Some(Err(e)) => {
                let _ = tx.send(Err(format!("masque h2 recv: {e}"))).await;
                return;
            }
            None => return,
        }
    }
}

/// Build `[type=0][length][packet]` using QUIC variable-length integers.
fn encode_datagram_capsule(packet: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(packet.len() + 3);
    encode_varint(DATAGRAM_CAPSULE_TYPE, &mut out);
    encode_varint(packet.len() as u64, &mut out);
    out.extend_from_slice(packet);
    out
}

/// Extract the next DATAGRAM capsule payload from `buf`, consuming it.
///
/// Returns `Ok(None)` when the buffer holds only a partial capsule; other
/// capsule types are consumed and skipped.
fn parse_datagram_capsule(buf: &mut Vec<u8>) -> Result<Option<Vec<u8>>, String> {
    loop {
        let (capsule_type, type_len) = match read_varint(buf) {
            Some(parsed) => parsed,
            None => return Ok(None),
        };
        let (payload_len, len_len) = match read_varint(&buf[type_len..]) {
            Some(parsed) => parsed,
            None => return Ok(None),
        };
        let header_len = type_len + len_len;
        let payload_len = usize::try_from(payload_len)
            .map_err(|_| "masque capsule length does not fit usize".to_string())?;
        if payload_len > MAX_CAPSULE_PAYLOAD {
            return Err(format!("masque capsule too large: {payload_len} bytes"));
        }
        let total_len = header_len
            .checked_add(payload_len)
            .ok_or_else(|| "masque capsule length overflow".to_string())?;
        if buf.len() < total_len {
            return Ok(None);
        }
        if capsule_type == DATAGRAM_CAPSULE_TYPE {
            let packet = buf[header_len..total_len].to_vec();
            buf.drain(..total_len);
            if packet.is_empty() {
                continue;
            }
            return Ok(Some(packet));
        }
        buf.drain(..total_len);
    }
}

fn encode_varint(value: u64, out: &mut Vec<u8>) {
    if value < 0x40 {
        out.push(value as u8);
    } else if value < 0x4000 {
        out.push(0x40 | (value >> 8) as u8);
        out.push(value as u8);
    } else if value < 0x4000_0000 {
        out.push(0x80 | (value >> 24) as u8);
        out.push((value >> 16) as u8);
        out.push((value >> 8) as u8);
        out.push(value as u8);
    } else {
        out.push(0xc0 | (value >> 56) as u8);
        out.push((value >> 48) as u8);
        out.push((value >> 40) as u8);
        out.push((value >> 32) as u8);
        out.push((value >> 24) as u8);
        out.push((value >> 16) as u8);
        out.push((value >> 8) as u8);
        out.push(value as u8);
    }
}

fn read_varint(buf: &[u8]) -> Option<(u64, usize)> {
    let first = *buf.first()?;
    let len = 1usize << (first >> 6);
    if buf.len() < len {
        return None;
    }
    let mut value = u64::from(first & 0x3f);
    for byte in &buf[1..len] {
        value = (value << 8) | u64::from(*byte);
    }
    Some((value, len))
}

/// Wrap a SEC1 `ECPrivateKey` DER in a PKCS#8 v1 `PrivateKeyInfo`.
///
/// PKCS#8 v1 for P-256:
/// `SEQUENCE { INTEGER 0, SEQUENCE { OID ecPublicKey, OID prime256v1 },
/// OCTET STRING { sec1_der } }`.
fn sec1_to_pkcs8(sec1: &[u8]) -> Vec<u8> {
    let mut inner = Vec::with_capacity(sec1.len() + 32);
    // version INTEGER 0
    inner.extend_from_slice(&[0x02, 0x01, 0x00]);
    // AlgorithmIdentifier: id-ecPublicKey + prime256v1
    inner.extend_from_slice(&[
        0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01, 0x06, 0x08, 0x2a, 0x86,
        0x48, 0xce, 0x3d, 0x03, 0x01, 0x07,
    ]);
    // privateKey OCTET STRING
    inner.push(0x04);
    encode_der_length(sec1.len(), &mut inner);
    inner.extend_from_slice(sec1);

    let mut out = Vec::with_capacity(inner.len() + 4);
    out.push(0x30);
    encode_der_length(inner.len(), &mut out);
    out.extend_from_slice(&inner);
    out
}

fn encode_der_length(len: usize, out: &mut Vec<u8>) {
    if len < 0x80 {
        out.push(len as u8);
    } else if len <= 0xff {
        out.push(0x81);
        out.push(len as u8);
    } else if len <= 0xffff {
        out.push(0x82);
        out.push((len >> 8) as u8);
        out.push(len as u8);
    } else {
        out.push(0x83);
        out.push((len >> 16) as u8);
        out.push((len >> 8) as u8);
        out.push(len as u8);
    }
}

/// Build the self-signed mTLS client certificate from the account key.
fn build_client_identity(
    cfg: &MasqueConfig,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), String> {
    let pkcs8 = sec1_to_pkcs8(&cfg.private_key_der);
    let key = rcgen::KeyPair::try_from(pkcs8.as_slice())
        .map_err(|e| format!("load masque client private key: {e}"))?;
    if key.algorithm() != &rcgen::PKCS_ECDSA_P256_SHA256 {
        return Err("masque client private key is not an ECDSA P-256 key".to_string());
    }

    let mut params = rcgen::CertificateParams::default();
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "cloudflare-warp-masque");
    let cert = params
        .self_signed(&key)
        .map_err(|e| format!("self-sign masque client certificate: {e}"))?;

    let cert_der = cert.der().clone();
    let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(pkcs8));
    Ok((vec![cert_der], key_der))
}

/// Verifies the server certificate by pinning its SubjectPublicKeyInfo to the
/// account's registered public key, then delegates handshake signature
/// verification to the configured crypto provider.
struct PinnedServerSpki {
    expected_spki: Vec<u8>,
    sig_algs: std_rustls::crypto::WebPkiSupportedAlgorithms,
}

impl fmt::Debug for PinnedServerSpki {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PinnedServerSpki")
            .field("expected_spki_len", &self.expected_spki.len())
            .finish()
    }
}

impl ServerCertVerifier for PinnedServerSpki {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        let (_, cert) = x509_parser::parse_x509_certificate(end_entity.as_ref())
            .map_err(|e| pin_error(format!("parse masque server certificate: {e}")))?;
        if cert.public_key().raw == self.expected_spki.as_slice() {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(pin_error(
                "masque server certificate SPKI does not match the pinned public key",
            ))
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        std_rustls::crypto::verify_tls12_signature(message, cert, dss, &self.sig_algs)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        std_rustls::crypto::verify_tls13_signature(message, cert, dss, &self.sig_algs)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.sig_algs.supported_schemes()
    }
}

fn pin_error(message: impl Into<String>) -> TlsError {
    let message = message.into();
    TlsError::InvalidCertificate(CertificateError::Other(OtherError(Arc::new(
        std::io::Error::other(message),
    ))))
}
