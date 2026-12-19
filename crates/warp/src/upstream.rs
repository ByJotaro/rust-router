//! Async upstream proxy dialers used by the Rust warp-router.
//!
//! The fleet ships with a mihomo YAML of `ss`, `trojan` and `vless` proxies
//! that carry traffic to the Cloudflare MASQUE endpoints. This module dials
//! those proxies natively (no mihomo process) and returns a plain
//! `AsyncRead + AsyncWrite` stream whose payload is the proxied TCP
//! connection to `target_host:target_port`.
//!
//! Supported upstream specs:
//! - [`UpstreamSpec::Direct`]
//! - [`UpstreamSpec::Shadowsocks`]: SIP004 AEAD (`aes-128-gcm`, `aes-256-gcm`,
//!   `chacha20-ietf-poly1305`) with EVP_BytesToKey key derivation, HKDF-SHA1
//!   subkeys, little-endian 96-bit nonce counters and 0x3FFF-byte chunks;
//!   plus the legacy stream cipher `aes-128-cfb` / `aes-256-cfb` (EVP key and
//!   a 16-byte random IV prefix, CFB128).
//! - [`UpstreamSpec::Trojan`]: TLS (SNI defaults to the server) and the
//!   trojan-gfw request: `hex(SHA224(password)) CRLF` followed by a
//!   SOCKS5-like binary `CONNECT` request (`CMD ATYP ADDR PORT CRLF`).
//! - [`UpstreamSpec::Vless`]: `network: tcp` or `network: ws`, optional TLS;
//!   the VLESS request header is sent on connect and the VLESS response
//!   header is stripped lazily on first read. WebSocket transport speaks
//!   RFC 6455 binary frames (masked client -> server, unmasked/ping/close
//!   handling on the server -> client direction).
//!
//! Deliberately unsupported (returns a clear error):
//! - Shadowsocks `rc4-md5` and `2022-blake3-*` ciphers, and SS plugins.
//! - VLESS `network: grpc` and VLESS `flow` (XTLS Vision/RPRX) variants.
//! - mihomo proxy types other than `ss` / `trojan` / `vless` (e.g. `masque`).

use std::fmt;
use std::io;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use aes_gcm::aead::generic_array::GenericArray;
use aes_gcm::aead::Aead as _;
use aes_gcm::aes::cipher::{BlockEncrypt, KeyInit};
use aes_gcm::aes::{Aes128, Aes256, Block};
use aes_gcm::{Aes128Gcm, Aes256Gcm};
use base64::Engine as _;
use chacha20poly1305::ChaCha20Poly1305;
use hkdf::Hkdf;
use md5::Md5;
use rand::RngCore;
use sha1::Sha1;
use sha2::{Digest, Sha224};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;

/// Any boxed bidirectional async stream (TCP, TLS, proxy-wrapped).
pub trait AsyncIo: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncIo for T {}

/// One upstream proxy hop in front of the MASQUE target.
#[derive(Clone, Debug)]
pub enum UpstreamSpec {
    Direct,
    Shadowsocks {
        server: String,
        port: u16,
        cipher: String,
        password: String,
    },
    Trojan {
        server: String,
        port: u16,
        password: String,
        sni: Option<String>,
        skip_cert_verify: bool,
    },
    Vless {
        server: String,
        port: u16,
        uuid: String,
        network: String,
        tls: bool,
        sni: Option<String>,
        skip_cert_verify: bool,
        ws_path: Option<String>,
        ws_host: Option<String>,
    },
}

/// Dial `target_host:target_port` through `spec` and return a stream carrying
/// the proxied TCP payload.
pub async fn connect(
    spec: &UpstreamSpec,
    target_host: &str,
    target_port: u16,
) -> Result<Box<dyn AsyncIo>, String> {
    match spec {
        UpstreamSpec::Direct => {
            let stream = tcp_connect(target_host, target_port)
                .await
                .map_err(|e| format!("direct: connect {target_host}:{target_port}: {e}"))?;
            Ok(Box::new(stream))
        }
        UpstreamSpec::Shadowsocks {
            server,
            port,
            cipher,
            password,
        } => {
            connect_shadowsocks(server, *port, cipher, password, target_host, target_port).await
        }
        UpstreamSpec::Trojan {
            server,
            port,
            password,
            sni,
            skip_cert_verify,
        } => {
            connect_trojan(
                server,
                *port,
                password,
                sni.as_deref(),
                *skip_cert_verify,
                target_host,
                target_port,
            )
            .await
        }
        UpstreamSpec::Vless {
            server,
            port,
            uuid,
            network,
            tls,
            sni,
            skip_cert_verify,
            ws_path,
            ws_host,
        } => {
            connect_vless(
                server,
                *port,
                uuid,
                network,
                *tls,
                sni.as_deref(),
                *skip_cert_verify,
                ws_path.as_deref(),
                ws_host.as_deref(),
                target_host,
                target_port,
            )
            .await
        }
    }
}

/// Parse one proxy entry map from mihomo YAML (`type: ss|trojan|vless`) into
/// an [`UpstreamSpec`]. Unsupported types (`masque`, ...) and transports
/// (`vless` grpc, VLESS flow) are rejected with a clear error.
pub fn spec_from_mihomo(proxy: &serde_yaml::Value) -> Result<UpstreamSpec, String> {
    let map = proxy
        .as_mapping()
        .ok_or_else(|| "mihomo proxy entry is not a mapping".to_string())?;
    let ty = map
        .get("type")
        .and_then(serde_yaml::Value::as_str)
        .ok_or_else(|| "mihomo proxy entry missing string `type`".to_string())?;
    let ty_lower = ty.trim().to_ascii_lowercase();
    let server = map
        .get("server")
        .and_then(yaml_str)
        .ok_or_else(|| format!("{ty_lower} proxy entry missing `server`"))?;
    let port_u64 = map
        .get("port")
        .and_then(serde_yaml::Value::as_u64)
        .ok_or_else(|| format!("{ty_lower} proxy entry missing `port`"))?;
    let port = u16::try_from(port_u64)
        .map_err(|_| format!("{ty_lower} proxy entry has invalid port {port_u64}"))?;

    match ty_lower.as_str() {
        "ss" => {
            if map
                .get("plugin")
                .and_then(yaml_str)
                .map(|p| !p.is_empty())
                .unwrap_or(false)
            {
                return Err("ss plugin unsupported".to_string());
            }
            let cipher = map
                .get("cipher")
                .and_then(yaml_str)
                .ok_or_else(|| "ss proxy entry missing `cipher`".to_string())?;
            SsMethod::parse(&cipher).map_err(|e| format!("ss proxy: {e}"))?;
            let password = map
                .get("password")
                .and_then(yaml_str)
                .ok_or_else(|| "ss proxy entry missing `password`".to_string())?;
            Ok(UpstreamSpec::Shadowsocks {
                server,
                port,
                cipher,
                password,
            })
        }
        "trojan" => {
            let password = map
                .get("password")
                .and_then(yaml_str)
                .ok_or_else(|| "trojan proxy entry missing `password`".to_string())?;
            let sni = map
                .get("sni")
                .or_else(|| map.get("servername"))
                .and_then(yaml_str)
                .filter(|s| !s.is_empty());
            let skip_cert_verify = yaml_bool(map.get("skip-cert-verify"));
            Ok(UpstreamSpec::Trojan {
                server,
                port,
                password,
                sni,
                skip_cert_verify,
            })
        }
        "vless" => {
            let uuid = map
                .get("uuid")
                .and_then(yaml_str)
                .ok_or_else(|| "vless proxy entry missing `uuid`".to_string())?;
            parse_uuid(&uuid).map_err(|e| format!("vless proxy: {e}"))?;
            if let Some(flow) = map
                .get("flow")
                .and_then(yaml_str)
                .filter(|s| !s.is_empty())
            {
                return Err(format!("vless flow {flow:?} unsupported"));
            }
            let network = map
                .get("network")
                .and_then(yaml_str)
                .unwrap_or_else(|| "tcp".to_string())
                .trim()
                .to_ascii_lowercase();
            match network.as_str() {
                "tcp" | "ws" => {}
                "grpc" => return Err("vless grpc unsupported".to_string()),
                other => return Err(format!("vless network {other:?} unsupported")),
            }
            let tls = yaml_bool(map.get("tls"));
            let sni = map
                .get("servername")
                .or_else(|| map.get("sni"))
                .and_then(yaml_str)
                .filter(|s| !s.is_empty());
            let skip_cert_verify = yaml_bool(map.get("skip-cert-verify"));

            let mut ws_path = None;
            let mut ws_host = None;
            if network == "ws" {
                if let Some(opts) = map.get("ws-opts").and_then(|v| v.as_mapping()) {
                    ws_path = opts
                        .get("path")
                        .and_then(yaml_str)
                        .filter(|s| !s.is_empty());
                    if let Some(headers) = opts.get("headers").and_then(|v| v.as_mapping()) {
                        for (k, v) in headers {
                            if k.as_str()
                                .map(|n| n.eq_ignore_ascii_case("host"))
                                .unwrap_or(false)
                            {
                                ws_host = yaml_str(v).filter(|s| !s.is_empty());
                            }
                        }
                    }
                }
                if ws_path.is_none() {
                    ws_path = map
                        .get("ws-path")
                        .and_then(yaml_str)
                        .filter(|s| !s.is_empty());
                }
                if ws_host.is_none() {
                    if let Some(headers) = map.get("ws-headers").and_then(|v| v.as_mapping()) {
                        for (k, v) in headers {
                            if k.as_str()
                                .map(|n| n.eq_ignore_ascii_case("host"))
                                .unwrap_or(false)
                            {
                                ws_host = yaml_str(v).filter(|s| !s.is_empty());
                            }
                        }
                    }
                }
            }

            Ok(UpstreamSpec::Vless {
                server,
                port,
                uuid,
                network,
                tls,
                sni,
                skip_cert_verify,
                ws_path,
                ws_host,
            })
        }
        other => Err(format!("unsupported proxy type {other:?}")),
    }
}

fn yaml_str(value: &serde_yaml::Value) -> Option<String> {
    match value {
        serde_yaml::Value::String(s) => Some(s.clone()),
        serde_yaml::Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn yaml_bool(value: Option<&serde_yaml::Value>) -> bool {
    value.and_then(serde_yaml::Value::as_bool).unwrap_or(false)
}

async fn tcp_connect(host: &str, port: u16) -> io::Result<TcpStream> {
    let stream = TcpStream::connect((host, port)).await?;
    let _ = stream.set_nodelay(true);
    Ok(stream)
}

fn proto_err(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn hex_encode(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

// ---------------------------------------------------------------------------
// TLS (shared by Trojan and VLESS)
// ---------------------------------------------------------------------------

struct NoCertVerifier {
    provider: Arc<std_rustls::crypto::CryptoProvider>,
}

impl fmt::Debug for NoCertVerifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("NoCertVerifier")
    }
}

impl std_rustls::client::danger::ServerCertVerifier for NoCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &std_rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[std_rustls::pki_types::CertificateDer<'_>],
        _server_name: &std_rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: std_rustls::pki_types::UnixTime,
    ) -> Result<std_rustls::client::danger::ServerCertVerified, std_rustls::Error> {
        Ok(std_rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &std_rustls::pki_types::CertificateDer<'_>,
        dss: &std_rustls::DigitallySignedStruct,
    ) -> Result<std_rustls::client::danger::HandshakeSignatureValid, std_rustls::Error> {
        std_rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &std_rustls::pki_types::CertificateDer<'_>,
        dss: &std_rustls::DigitallySignedStruct,
    ) -> Result<std_rustls::client::danger::HandshakeSignatureValid, std_rustls::Error> {
        std_rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<std_rustls::SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[allow(deprecated)] // ring::default_provider is the provider the crate already links
async fn tls_handshake(
    tcp: TcpStream,
    server_name: &str,
    skip_cert_verify: bool,
    alpn: &[&[u8]],
) -> Result<tokio_rustls::client::TlsStream<TcpStream>, String> {
    let provider = Arc::new(std_rustls::crypto::ring::default_provider());
    let mut config = if skip_cert_verify {
        std_rustls::ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| format!("TLS protocol versions: {e}"))?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertVerifier {
                provider: provider.clone(),
            }))
            .with_no_client_auth()
    } else {
        let mut roots = std_rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        std_rustls::ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| format!("TLS protocol versions: {e}"))?
            .with_root_certificates(roots)
            .with_no_client_auth()
    };
    if !alpn.is_empty() {
        config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
    }
    let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
    let domain = std_rustls::pki_types::ServerName::try_from(server_name.to_string())
        .map_err(|e| format!("invalid TLS server name {server_name:?}: {e}"))?;
    connector
        .connect(domain, tcp)
        .await
        .map_err(|e| format!("TLS handshake with {server_name}: {e}"))
}

// ---------------------------------------------------------------------------
// Shadowsocks: EVP key derivation, AEAD (SIP004) and legacy CFB128 stream
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SsMethod {
    Aes128Gcm,
    Aes256Gcm,
    ChaCha20IetfPoly1305,
    Aes128Cfb,
    Aes256Cfb,
}

impl SsMethod {
    fn parse(name: &str) -> Result<Self, String> {
        match name.trim().to_ascii_lowercase().as_str() {
            "aes-128-gcm" => Ok(Self::Aes128Gcm),
            "aes-256-gcm" => Ok(Self::Aes256Gcm),
            "chacha20-ietf-poly1305" => Ok(Self::ChaCha20IetfPoly1305),
            "aes-128-cfb" => Ok(Self::Aes128Cfb),
            "aes-256-cfb" => Ok(Self::Aes256Cfb),
            other => Err(format!(
                "unsupported shadowsocks cipher {other:?} (supported: aes-128-gcm, \
                 aes-256-gcm, chacha20-ietf-poly1305, aes-128-cfb, aes-256-cfb; \
                 rc4-md5 and 2022-blake3-* are not supported)"
            )),
        }
    }

    fn key_len(self) -> usize {
        match self {
            Self::Aes128Gcm | Self::Aes128Cfb => 16,
            Self::Aes256Gcm | Self::ChaCha20IetfPoly1305 | Self::Aes256Cfb => 32,
        }
    }

    fn aead(self) -> Option<AeadAlg> {
        match self {
            Self::Aes128Gcm => Some(AeadAlg::Aes128Gcm),
            Self::Aes256Gcm => Some(AeadAlg::Aes256Gcm),
            Self::ChaCha20IetfPoly1305 => Some(AeadAlg::ChaCha20Poly1305),
            Self::Aes128Cfb | Self::Aes256Cfb => None,
        }
    }
}

/// OpenSSL `EVP_BytesToKey` with MD5, no salt, one iteration (legacy SS KDF).
fn evp_bytes_to_key(password: &[u8], key_len: usize) -> Vec<u8> {
    let mut key = Vec::with_capacity(key_len + 16);
    let mut prev: Vec<u8> = Vec::new();
    while key.len() < key_len {
        let mut hasher = Md5::new();
        hasher.update(&prev);
        hasher.update(password);
        prev = hasher.finalize().to_vec();
        key.extend_from_slice(&prev);
    }
    key.truncate(key_len);
    key
}

/// SIP004 subkey derivation: HKDF-SHA1(master key, salt, "ss-subkey").
fn derive_ss_subkey(master: &[u8], salt: &[u8], out_len: usize) -> Result<Vec<u8>, String> {
    let hkdf = Hkdf::<Sha1>::new(Some(salt), master);
    let mut out = vec![0u8; out_len];
    hkdf.expand(b"ss-subkey", &mut out)
        .map_err(|_| "shadowsocks: HKDF expand failed".to_string())?;
    Ok(out)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AeadAlg {
    Aes128Gcm,
    Aes256Gcm,
    ChaCha20Poly1305,
}

impl AeadAlg {
    fn key_len(self) -> usize {
        match self {
            Self::Aes128Gcm => 16,
            Self::Aes256Gcm | Self::ChaCha20Poly1305 => 32,
        }
    }
}

/// One direction's AEAD state: subkey plus little-endian 96-bit nonce counter.
#[derive(Clone)]
struct AeadCtx {
    alg: AeadAlg,
    key: [u8; 32],
    nonce: [u8; 12],
}

impl AeadCtx {
    fn new(alg: AeadAlg, subkey: &[u8]) -> Result<Self, String> {
        let need = alg.key_len();
        if subkey.len() != need {
            return Err(format!(
                "shadowsocks: bad subkey length {} (expected {need})",
                subkey.len()
            ));
        }
        let mut key = [0u8; 32];
        key[..need].copy_from_slice(subkey);
        Ok(Self {
            alg,
            key,
            nonce: [0u8; 12],
        })
    }

    fn bump_nonce(&mut self) {
        for byte in self.nonce.iter_mut() {
            let (v, carry) = byte.overflowing_add(1);
            *byte = v;
            if !carry {
                break;
            }
        }
    }

    fn seal(&mut self, plaintext: &[u8]) -> Result<Vec<u8>, String> {
        let nonce = self.nonce;
        self.bump_nonce();
        self.apply(nonce, plaintext, true)
    }

    fn open(&mut self, ciphertext: &[u8]) -> Result<Vec<u8>, String> {
        let nonce = self.nonce;
        self.bump_nonce();
        self.apply(nonce, ciphertext, false)
    }

    /// Decrypt with the current nonce without advancing it.
    fn open_peek(&self, ciphertext: &[u8]) -> Result<Vec<u8>, String> {
        self.apply(self.nonce, ciphertext, false)
    }

    fn apply(&self, nonce: [u8; 12], data: &[u8], encrypt: bool) -> Result<Vec<u8>, String> {
        let nonce = GenericArray::from_slice(&nonce);
        let result = match self.alg {
            AeadAlg::Aes128Gcm => Aes128Gcm::new_from_slice(&self.key[..16])
                .map_err(|_| "shadowsocks: bad aes-128-gcm key".to_string())
                .map(|c| {
                    if encrypt {
                        c.encrypt(nonce, data)
                    } else {
                        c.decrypt(nonce, data)
                    }
                }),
            AeadAlg::Aes256Gcm => Aes256Gcm::new_from_slice(&self.key[..32])
                .map_err(|_| "shadowsocks: bad aes-256-gcm key".to_string())
                .map(|c| {
                    if encrypt {
                        c.encrypt(nonce, data)
                    } else {
                        c.decrypt(nonce, data)
                    }
                }),
            AeadAlg::ChaCha20Poly1305 => ChaCha20Poly1305::new_from_slice(&self.key[..32])
                .map_err(|_| "shadowsocks: bad chacha20-poly1305 key".to_string())
                .map(|c| {
                    if encrypt {
                        c.encrypt(nonce, data)
                    } else {
                        c.decrypt(nonce, data)
                    }
                }),
        };
        result
            .and_then(|r| r.map_err(|_| "shadowsocks: AEAD authentication failed".to_string()))
    }
}

/// Small read cursor over a growable byte vector.
#[derive(Default)]
struct Buf {
    data: Vec<u8>,
    pos: usize,
}

impl Buf {
    fn len(&self) -> usize {
        self.data.len().saturating_sub(self.pos)
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn slice(&self) -> &[u8] {
        &self.data[self.pos..]
    }

    fn append(&mut self, bytes: &[u8]) {
        if self.is_empty() {
            self.data.clear();
            self.pos = 0;
        }
        self.data.extend_from_slice(bytes);
    }

    fn consume(&mut self, n: usize) {
        debug_assert!(n <= self.len());
        self.pos += n;
        if self.pos >= self.data.len() {
            self.data.clear();
            self.pos = 0;
        } else if self.pos >= 4096 {
            self.data.drain(..self.pos);
            self.pos = 0;
        }
    }

    fn take(&mut self, n: usize) -> Vec<u8> {
        debug_assert!(n <= self.len());
        let out = self.data[self.pos..self.pos + n].to_vec();
        self.consume(n);
        out
    }
}

const SS_MAX_CHUNK: usize = 0x3fff;
const SS_AEAD_TAG: usize = 16;

struct SsAeadStream<S> {
    inner: S,
    alg: AeadAlg,
    master_key: Vec<u8>,
    read_cipher: Option<AeadCtx>,
    read_raw: Buf,
    read_plain: Buf,
    read_eof: bool,
    write_cipher: Option<AeadCtx>,
    write_pending: Buf,
}

impl<S: AsyncRead + AsyncWrite + Unpin> SsAeadStream<S> {
    fn new(inner: S, alg: AeadAlg, master_key: Vec<u8>) -> Self {
        Self {
            inner,
            alg,
            master_key,
            read_cipher: None,
            read_raw: Buf::default(),
            read_plain: Buf::default(),
            read_eof: false,
            write_cipher: None,
            write_pending: Buf::default(),
        }
    }

    fn poll_drain_write(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while !self.write_pending.is_empty() {
            let written = {
                let slice = self.write_pending.slice();
                match Pin::new(&mut self.inner).poll_write(cx, slice) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Ready(Ok(n)) => n,
                }
            };
            if written == 0 {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "shadowsocks: underlying stream closed while writing",
                )));
            }
            self.write_pending.consume(written);
        }
        Poll::Ready(Ok(()))
    }

    /// Decrypt as many complete framed chunks as `read_raw` holds.
    /// Returns `true` when at least one chunk was decoded.
    fn decode_read(&mut self) -> io::Result<bool> {
        let salt_len = self.master_key.len();
        if self.read_cipher.is_none() {
            if self.read_raw.len() < salt_len {
                return Ok(false);
            }
            let salt = self.read_raw.take(salt_len);
            let subkey =
                derive_ss_subkey(&self.master_key, &salt, salt_len).map_err(proto_err)?;
            self.read_cipher = Some(AeadCtx::new(self.alg, &subkey).map_err(proto_err)?);
        }
        if self.read_raw.len() < 2 + SS_AEAD_TAG {
            return Ok(false);
        }
        // Peek the encrypted chunk length without consuming or advancing the nonce.
        let header_ct = self.read_raw.slice()[..2 + SS_AEAD_TAG].to_vec();
        let header_pt = self
            .read_cipher
            .as_ref()
            .expect("cipher initialized above")
            .open_peek(&header_ct)
            .map_err(proto_err)?;
        if header_pt.len() != 2 {
            return Err(proto_err("shadowsocks: bad chunk length header"));
        }
        let chunk_len = u16::from_be_bytes([header_pt[0], header_pt[1]]) as usize;
        if chunk_len == 0 || chunk_len > SS_MAX_CHUNK {
            return Err(proto_err(format!(
                "shadowsocks: invalid chunk length {chunk_len}"
            )));
        }
        let need = 2 + SS_AEAD_TAG + chunk_len + SS_AEAD_TAG;
        if self.read_raw.len() < need {
            return Ok(false);
        }
        // Consume length frame (bumps nonce), then payload frame.
        let header_ct = self.read_raw.take(2 + SS_AEAD_TAG);
        let cipher = self.read_cipher.as_mut().expect("cipher initialized above");
        let _ = cipher.open(&header_ct).map_err(proto_err)?;
        let payload_ct = self.read_raw.take(chunk_len + SS_AEAD_TAG);
        let payload = cipher.open(&payload_ct).map_err(proto_err)?;
        if payload.len() != chunk_len {
            return Err(proto_err("shadowsocks: decrypted chunk length mismatch"));
        }
        self.read_plain.append(&payload);
        Ok(true)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for SsAeadStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        loop {
            if !this.read_plain.is_empty() {
                let n = {
                    let slice = this.read_plain.slice();
                    let n = slice.len().min(buf.remaining());
                    buf.put_slice(&slice[..n]);
                    n
                };
                this.read_plain.consume(n);
                return Poll::Ready(Ok(()));
            }
            match this.decode_read() {
                Ok(true) => continue,
                Ok(false) => {}
                Err(e) => return Poll::Ready(Err(e)),
            }
            if this.read_eof {
                if this.read_raw.is_empty() {
                    return Poll::Ready(Ok(()));
                }
                return Poll::Ready(Err(proto_err("shadowsocks: truncated stream")));
            }
            let mut tmp = [0u8; 8192];
            let mut rb = ReadBuf::new(&mut tmp);
            match Pin::new(&mut this.inner).poll_read(cx, &mut rb) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Ready(Ok(())) => {
                    let filled = rb.filled();
                    if filled.is_empty() {
                        this.read_eof = true;
                    } else {
                        this.read_raw.append(filled);
                    }
                }
            }
        }
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for SsAeadStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        match this.poll_drain_write(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let n = buf.len().min(SS_MAX_CHUNK);
        if this.write_cipher.is_none() {
            let key_len = this.master_key.len();
            let mut salt = vec![0u8; key_len];
            rand::thread_rng().fill_bytes(&mut salt);
            let subkey = derive_ss_subkey(&this.master_key, &salt, key_len)
                .map_err(|e| proto_err(e))?;
            let cipher = AeadCtx::new(this.alg, &subkey).map_err(proto_err)?;
            this.write_pending.append(&salt);
            this.write_cipher = Some(cipher);
        }
        let cipher = this.write_cipher.as_mut().expect("write cipher ready");
        let len_ct = cipher
            .seal(&(n as u16).to_be_bytes())
            .map_err(proto_err)?;
        let payload_ct = cipher.seal(&buf[..n]).map_err(proto_err)?;
        this.write_pending.append(&len_ct);
        this.write_pending.append(&payload_ct);
        match this.poll_drain_write(cx) {
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            // Pending is fine: the bytes are buffered and accounted for.
            Poll::Pending | Poll::Ready(Ok(())) => {}
        }
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match this.poll_drain_write(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match this.poll_drain_write(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }
        Pin::new(&mut this.inner).poll_shutdown(cx)
    }
}

// --- Legacy Shadowsocks stream cipher (AES-CFB128) ---

enum AesBlock {
    Aes128(Box<Aes128>),
    Aes256(Box<Aes256>),
}

impl AesBlock {
    fn new(key: &[u8]) -> Result<Self, String> {
        match key.len() {
            16 => Ok(Self::Aes128(Box::new(
                Aes128::new_from_slice(key).map_err(|_| "shadowsocks: bad aes-128 key".to_string())?,
            ))),
            32 => Ok(Self::Aes256(Box::new(
                Aes256::new_from_slice(key).map_err(|_| "shadowsocks: bad aes-256 key".to_string())?,
            ))),
            n => Err(format!("shadowsocks: bad AES key length {n}")),
        }
    }

    fn encrypt_block(&self, input: &[u8; 16]) -> [u8; 16] {
        let mut block = Block::clone_from_slice(input);
        match self {
            Self::Aes128(cipher) => cipher.encrypt_block(&mut block),
            Self::Aes256(cipher) => cipher.encrypt_block(&mut block),
        }
        let mut out = [0u8; 16];
        out.copy_from_slice(&block);
        out
    }
}

struct CfbState {
    cipher: AesBlock,
    feedback: [u8; 16],
    keystream: [u8; 16],
    pos: usize,
}

impl CfbState {
    fn new(cipher: AesBlock, iv: [u8; 16]) -> Self {
        Self {
            cipher,
            feedback: iv,
            keystream: [0u8; 16],
            pos: 0,
        }
    }

    fn apply(&mut self, byte: u8, encrypt: bool) -> u8 {
        if self.pos == 0 {
            self.keystream = self.cipher.encrypt_block(&self.feedback);
        }
        let out = byte ^ self.keystream[self.pos];
        // CFB128 feedback is the ciphertext block in both directions.
        self.feedback[self.pos] = if encrypt { out } else { byte };
        self.pos = (self.pos + 1) & 0x0f;
        out
    }

    fn encrypt_byte(&mut self, plaintext: u8) -> u8 {
        self.apply(plaintext, true)
    }

    fn decrypt_byte(&mut self, ciphertext: u8) -> u8 {
        self.apply(ciphertext, false)
    }
}

const SS_CFB_IV_LEN: usize = 16;

struct SsCfbStream<S> {
    inner: S,
    key: Vec<u8>,
    read_cipher: Option<CfbState>,
    read_raw: Buf,
    read_plain: Buf,
    read_eof: bool,
    write_cipher: Option<CfbState>,
    write_pending: Buf,
}

impl<S: AsyncRead + AsyncWrite + Unpin> SsCfbStream<S> {
    fn new(inner: S, key: Vec<u8>) -> Self {
        Self {
            inner,
            key,
            read_cipher: None,
            read_raw: Buf::default(),
            read_plain: Buf::default(),
            read_eof: false,
            write_cipher: None,
            write_pending: Buf::default(),
        }
    }

    fn poll_drain_write(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while !self.write_pending.is_empty() {
            let written = {
                let slice = self.write_pending.slice();
                match Pin::new(&mut self.inner).poll_write(cx, slice) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Ready(Ok(n)) => n,
                }
            };
            if written == 0 {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "shadowsocks: underlying stream closed while writing",
                )));
            }
            self.write_pending.consume(written);
        }
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for SsCfbStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        loop {
            if !this.read_plain.is_empty() {
                let n = {
                    let slice = this.read_plain.slice();
                    let n = slice.len().min(buf.remaining());
                    buf.put_slice(&slice[..n]);
                    n
                };
                this.read_plain.consume(n);
                return Poll::Ready(Ok(()));
            }
            if this.read_cipher.is_none() {
                if this.read_raw.len() < SS_CFB_IV_LEN {
                    if this.read_eof {
                        if this.read_raw.is_empty() {
                            return Poll::Ready(Ok(()));
                        }
                        return Poll::Ready(Err(proto_err("shadowsocks: truncated IV")));
                    }
                } else {
                    let iv_bytes = this.read_raw.take(SS_CFB_IV_LEN);
                    let mut iv = [0u8; 16];
                    iv.copy_from_slice(&iv_bytes);
                    let block = AesBlock::new(&this.key).map_err(proto_err)?;
                    this.read_cipher = Some(CfbState::new(block, iv));
                    continue;
                }
            } else if !this.read_raw.is_empty() {
                let raw = this.read_raw.take(this.read_raw.len());
                let cipher = this.read_cipher.as_mut().expect("cipher ready");
                let mut plain = Vec::with_capacity(raw.len());
                for b in raw {
                    plain.push(cipher.decrypt_byte(b));
                }
                this.read_plain.append(&plain);
                continue;
            } else if this.read_eof {
                return Poll::Ready(Ok(()));
            }

            let mut tmp = [0u8; 8192];
            let mut rb = ReadBuf::new(&mut tmp);
            match Pin::new(&mut this.inner).poll_read(cx, &mut rb) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Ready(Ok(())) => {
                    let filled = rb.filled();
                    if filled.is_empty() {
                        this.read_eof = true;
                    } else {
                        this.read_raw.append(filled);
                    }
                }
            }
        }
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for SsCfbStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        match this.poll_drain_write(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        if this.write_cipher.is_none() {
            let mut iv = [0u8; SS_CFB_IV_LEN];
            rand::thread_rng().fill_bytes(&mut iv);
            let block = AesBlock::new(&this.key).map_err(proto_err)?;
            this.write_pending.append(&iv);
            this.write_cipher = Some(CfbState::new(block, iv));
        }
        let n = buf.len().min(16 * 1024);
        let cipher = this.write_cipher.as_mut().expect("write cipher ready");
        let mut enc = Vec::with_capacity(n);
        for &b in &buf[..n] {
            enc.push(cipher.encrypt_byte(b));
        }
        this.write_pending.append(&enc);
        match this.poll_drain_write(cx) {
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Pending | Poll::Ready(Ok(())) => {}
        }
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match this.poll_drain_write(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match this.poll_drain_write(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }
        Pin::new(&mut this.inner).poll_shutdown(cx)
    }
}

/// SOCKS5-style address header used by Shadowsocks (ATYP 1/3/4 + addr + port BE).
fn encode_socks5_addr(host: &str, port: u16) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(host.len() + 8);
    match host.parse::<IpAddr>() {
        Ok(IpAddr::V4(v4)) => {
            out.push(0x01);
            out.extend_from_slice(&v4.octets());
        }
        Ok(IpAddr::V6(v6)) => {
            out.push(0x04);
            out.extend_from_slice(&v6.octets());
        }
        Err(_) => {
            let bytes = host.as_bytes();
            if bytes.is_empty() || bytes.len() > 255 {
                return Err(format!(
                    "shadowsocks: invalid target host length {}",
                    bytes.len()
                ));
            }
            out.push(0x03);
            out.push(bytes.len() as u8);
            out.extend_from_slice(bytes);
        }
    }
    out.extend_from_slice(&port.to_be_bytes());
    Ok(out)
}

async fn connect_shadowsocks(
    server: &str,
    port: u16,
    cipher: &str,
    password: &str,
    target_host: &str,
    target_port: u16,
) -> Result<Box<dyn AsyncIo>, String> {
    let method = SsMethod::parse(cipher)?;
    let key = evp_bytes_to_key(password.as_bytes(), method.key_len());
    let tcp = tcp_connect(server, port)
        .await
        .map_err(|e| format!("shadowsocks: connect {server}:{port}: {e}"))?;
    let addr = encode_socks5_addr(target_host, target_port)?;
    if let Some(alg) = method.aead() {
        let mut stream = SsAeadStream::new(tcp, alg, key);
        stream
            .write_all(&addr)
            .await
            .map_err(|e| format!("shadowsocks: write request: {e}"))?;
        Ok(Box::new(stream))
    } else {
        let mut stream = SsCfbStream::new(tcp, key);
        stream
            .write_all(&addr)
            .await
            .map_err(|e| format!("shadowsocks: write request: {e}"))?;
        Ok(Box::new(stream))
    }
}

// ---------------------------------------------------------------------------
// Trojan
// ---------------------------------------------------------------------------

async fn connect_trojan(
    server: &str,
    port: u16,
    password: &str,
    sni: Option<&str>,
    skip_cert_verify: bool,
    target_host: &str,
    target_port: u16,
) -> Result<Box<dyn AsyncIo>, String> {
    let tcp = tcp_connect(server, port)
        .await
        .map_err(|e| format!("trojan: connect {server}:{port}: {e}"))?;
    let server_name = sni.filter(|s| !s.is_empty()).unwrap_or(server);
    let mut stream = tls_handshake(tcp, server_name, skip_cert_verify, &[])
        .await
        .map_err(|e| format!("trojan: {e}"))?;
    let request = encode_trojan_request(password, target_host, target_port)?;
    stream
        .write_all(&request)
        .await
        .map_err(|e| format!("trojan: write request: {e}"))?;
    Ok(Box::new(stream))
}

/// Trojan request per the trojan-gfw protocol:
/// `hex(SHA224(password)) CRLF CMD ATYP DST.ADDR DST.PORT CRLF`
/// where the request body is a SOCKS5-like CONNECT request (binary, not a
/// textual `CONNECT host:port` line; real servers treat anything else as a
/// probe and hand the stream to their fallback HTTP server).
fn encode_trojan_request(
    password: &str,
    target_host: &str,
    target_port: u16,
) -> Result<Vec<u8>, String> {
    let hash = hex_encode(&Sha224::digest(password.as_bytes()));
    let mut out = Vec::with_capacity(56 + 2 + 1 + target_host.len() + 8);
    out.extend_from_slice(hash.as_bytes());
    out.extend_from_slice(b"\r\n");
    out.push(0x01); // CMD: CONNECT
    out.extend_from_slice(&encode_socks5_addr(target_host, target_port)?);
    out.extend_from_slice(b"\r\n");
    Ok(out)
}

// ---------------------------------------------------------------------------
// VLESS (tcp / ws, optional TLS)
// ---------------------------------------------------------------------------

fn parse_uuid(text: &str) -> Result<[u8; 16], String> {
    let compact: String = text.chars().filter(|c| *c != '-').collect();
    if compact.len() != 32 || !compact.is_ascii() {
        return Err(format!("invalid UUID {text:?}"));
    }
    let mut out = [0u8; 16];
    for (i, slot) in out.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&compact[i * 2..i * 2 + 2], 16)
            .map_err(|_| format!("invalid UUID {text:?}"))?;
    }
    Ok(out)
}

fn encode_vless_request(
    uuid: &str,
    target_host: &str,
    target_port: u16,
) -> Result<Vec<u8>, String> {
    let uuid = parse_uuid(uuid)?;
    let mut out = Vec::with_capacity(1 + 16 + 1 + 1 + 2 + 1 + target_host.len());
    out.push(0x00); // version
    out.extend_from_slice(&uuid);
    out.push(0x00); // addons length
    out.push(0x01); // command: TCP
    out.extend_from_slice(&target_port.to_be_bytes());
    match target_host.parse::<IpAddr>() {
        Ok(IpAddr::V4(v4)) => {
            out.push(1); // VLESS address type: IPv4
            out.extend_from_slice(&v4.octets());
        }
        Ok(IpAddr::V6(v6)) => {
            out.push(3); // VLESS address type: IPv6
            out.extend_from_slice(&v6.octets());
        }
        Err(_) => {
            let bytes = target_host.as_bytes();
            if bytes.is_empty() || bytes.len() > 255 {
                return Err(format!(
                    "vless: invalid target host length {}",
                    bytes.len()
                ));
            }
            out.push(2); // VLESS address type: domain
            out.push(bytes.len() as u8);
            out.extend_from_slice(bytes);
        }
    }
    Ok(out)
}

async fn connect_vless(
    server: &str,
    port: u16,
    uuid: &str,
    network: &str,
    tls: bool,
    sni: Option<&str>,
    skip_cert_verify: bool,
    ws_path: Option<&str>,
    ws_host: Option<&str>,
    target_host: &str,
    target_port: u16,
) -> Result<Box<dyn AsyncIo>, String> {
    let network = network.trim().to_ascii_lowercase();
    if network == "grpc" {
        return Err("vless grpc unsupported".to_string());
    }
    if network != "tcp" && network != "ws" {
        return Err(format!("vless network {network:?} unsupported"));
    }
    let request = encode_vless_request(uuid, target_host, target_port)?;
    let tcp = tcp_connect(server, port)
        .await
        .map_err(|e| format!("vless: connect {server}:{port}: {e}"))?;
    let server_name = sni.filter(|s| !s.is_empty()).unwrap_or(server);
    let inner: Box<dyn AsyncIo> = if tls {
        let alpn: &[&[u8]] = if network == "ws" {
            &[&b"http/1.1"[..]]
        } else {
            &[]
        };
        Box::new(
            tls_handshake(tcp, server_name, skip_cert_verify, alpn)
                .await
                .map_err(|e| format!("vless: {e}"))?,
        )
    } else {
        Box::new(tcp)
    };

    if network == "tcp" {
        let mut inner = inner;
        inner
            .write_all(&request)
            .await
            .map_err(|e| format!("vless: write request: {e}"))?;
        Ok(Box::new(VlessResponseStream::new(inner)))
    } else {
        let mut ws = WsStream::connect(inner, server, ws_host, ws_path.unwrap_or("/")).await?;
        ws.write_all(&request)
            .await
            .map_err(|e| format!("vless ws: write request: {e}"))?;
        ws.flush()
            .await
            .map_err(|e| format!("vless ws: flush request: {e}"))?;
        Ok(Box::new(VlessResponseStream::new(Box::new(ws))))
    }
}

/// Strips the VLESS response prefix (`version`, `addons_len`, `addons`) from
/// the server stream before exposing payload bytes.
struct VlessResponseStream {
    inner: Box<dyn AsyncIo>,
    header_done: bool,
    buffered: Buf,
}

impl VlessResponseStream {
    fn new(inner: Box<dyn AsyncIo>) -> Self {
        Self {
            inner,
            header_done: false,
            buffered: Buf::default(),
        }
    }
}

impl AsyncRead for VlessResponseStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        loop {
            if !this.header_done {
                let header = {
                    let slice = this.buffered.slice();
                    if slice.len() >= 2 {
                        let addons = slice[1] as usize;
                        if slice.len() >= 2 + addons {
                            Some((slice[0], addons))
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                };
                if let Some((version, addons)) = header {
                    if version != 0 {
                        return Poll::Ready(Err(proto_err(format!(
                            "vless: unexpected response version {version}"
                        ))));
                    }
                    this.buffered.consume(2 + addons);
                    this.header_done = true;
                    continue;
                }
                let mut tmp = [0u8; 4096];
                let mut rb = ReadBuf::new(&mut tmp);
                match Pin::new(&mut this.inner).poll_read(cx, &mut rb) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Ready(Ok(())) => {
                        if rb.filled().is_empty() {
                            return Poll::Ready(Err(proto_err(
                                "vless: EOF before response header",
                            )));
                        }
                        this.buffered.append(rb.filled());
                    }
                }
                continue;
            }
            if !this.buffered.is_empty() {
                let n = {
                    let slice = this.buffered.slice();
                    let n = slice.len().min(buf.remaining());
                    buf.put_slice(&slice[..n]);
                    n
                };
                this.buffered.consume(n);
                return Poll::Ready(Ok(()));
            }
            return Pin::new(&mut this.inner).poll_read(cx, buf);
        }
    }
}

impl AsyncWrite for VlessResponseStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

// ---------------------------------------------------------------------------
// WebSocket client transport (VLESS network: ws)
// ---------------------------------------------------------------------------

const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_WS_FRAME: usize = 16 * 1024 * 1024;
const WS_MAX_CLIENT_FRAME: usize = 65535;

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn build_ws_frame(opcode: u8, payload: &[u8], mask: bool) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 14);
    out.push(0x80 | (opcode & 0x0f));
    let len = payload.len();
    let mask_bit = if mask { 0x80u8 } else { 0x00 };
    if len < 126 {
        out.push(mask_bit | len as u8);
    } else if len <= 0xffff {
        out.push(mask_bit | 126);
        out.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        out.push(mask_bit | 127);
        out.extend_from_slice(&(len as u64).to_be_bytes());
    }
    if mask {
        let mut key = [0u8; 4];
        rand::thread_rng().fill_bytes(&mut key);
        out.extend_from_slice(&key);
        let start = out.len();
        out.extend_from_slice(payload);
        for (i, b) in out[start..].iter_mut().enumerate() {
            *b ^= key[i & 3];
        }
    } else {
        out.extend_from_slice(payload);
    }
    out
}

struct WsStream {
    inner: Box<dyn AsyncIo>,
    raw: Buf,
    plain: Buf,
    write_pending: Buf,
    eof: bool,
}

impl WsStream {
    async fn connect(
        mut inner: Box<dyn AsyncIo>,
        server: &str,
        ws_host: Option<&str>,
        ws_path: &str,
    ) -> Result<Self, String> {
        let mut key_bytes = [0u8; 16];
        rand::thread_rng().fill_bytes(&mut key_bytes);
        let key = base64::engine::general_purpose::STANDARD.encode(key_bytes);
        let ws_path = ws_path.trim();
        let path = if ws_path.is_empty() {
            "/".to_string()
        } else if ws_path.starts_with('/') {
            ws_path.to_string()
        } else {
            format!("/{ws_path}")
        };
        let host_header = ws_host
            .filter(|h| !h.is_empty())
            .unwrap_or(server);
        let request = format!(
            "GET {path} HTTP/1.1\r\n\
             Host: {host_header}\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Key: {key}\r\n\
             Sec-WebSocket-Version: 13\r\n\r\n"
        );
        inner
            .write_all(request.as_bytes())
            .await
            .map_err(|e| format!("ws: write upgrade request: {e}"))?;
        inner
            .flush()
            .await
            .map_err(|e| format!("ws: flush upgrade request: {e}"))?;

        let mut raw = Buf::default();
        let head_end = loop {
            if let Some(pos) = find_bytes(raw.slice(), b"\r\n\r\n") {
                break pos + 4;
            }
            if raw.len() > 64 * 1024 {
                return Err("ws: upgrade response header too large".to_string());
            }
            let mut tmp = [0u8; 4096];
            let n = inner
                .read(&mut tmp)
                .await
                .map_err(|e| format!("ws: read upgrade response: {e}"))?;
            if n == 0 {
                return Err("ws: EOF during upgrade response".to_string());
            }
            raw.append(&tmp[..n]);
        };
        let head = raw.take(head_end);
        let head_text = String::from_utf8_lossy(&head);
        let mut lines = head_text.split("\r\n");
        let status_line = lines.next().unwrap_or("");
        let mut parts = status_line.split_whitespace();
        let _http_version = parts.next();
        let status = parts
            .next()
            .ok_or_else(|| format!("ws: malformed status line {status_line:?}"))?;
        if status != "101" {
            return Err(format!("ws: upgrade rejected: {status_line}"));
        }
        let mut accept_header: Option<String> = None;
        for line in lines {
            if let Some((name, value)) = line.split_once(':') {
                if name.trim().eq_ignore_ascii_case("sec-websocket-accept") {
                    accept_header = Some(value.trim().to_string());
                }
            }
        }
        let expected = {
            let mut hasher = Sha1::new();
            hasher.update(key.as_bytes());
            hasher.update(WS_GUID.as_bytes());
            base64::engine::general_purpose::STANDARD.encode(hasher.finalize())
        };
        match &accept_header {
            Some(got) if got == &expected => {}
            Some(got) => {
                return Err(format!(
                    "ws: bad Sec-WebSocket-Accept {got:?} (expected {expected:?})"
                ))
            }
            None => return Err("ws: missing Sec-WebSocket-Accept header".to_string()),
        }
        Ok(Self {
            inner,
            raw,
            plain: Buf::default(),
            write_pending: Buf::default(),
            eof: false,
        })
    }

    fn poll_drain_write(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while !self.write_pending.is_empty() {
            let written = {
                let slice = self.write_pending.slice();
                match Pin::new(&mut self.inner).poll_write(cx, slice) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Ready(Ok(n)) => n,
                }
            };
            if written == 0 {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "ws: underlying stream closed while writing",
                )));
            }
            self.write_pending.consume(written);
        }
        Poll::Ready(Ok(()))
    }

    /// Parse at most one complete frame from `raw`. Returns `Ok(false)` when
    /// more bytes are needed.
    fn parse_frame(&mut self, cx: &mut Context<'_>) -> io::Result<bool> {
        let parsed = {
            let s = self.raw.slice();
            if s.len() < 2 {
                return Ok(false);
            }
            let opcode = s[0] & 0x0f;
            let masked = s[1] & 0x80 != 0;
            let len7 = (s[1] & 0x7f) as usize;
            let (mut header_len, payload_len) = if len7 == 126 {
                if s.len() < 4 {
                    return Ok(false);
                }
                (4usize, u16::from_be_bytes([s[2], s[3]]) as usize)
            } else if len7 == 127 {
                if s.len() < 10 {
                    return Ok(false);
                }
                let mut be = [0u8; 8];
                be.copy_from_slice(&s[2..10]);
                let v = u64::from_be_bytes(be);
                if v > MAX_WS_FRAME as u64 {
                    return Err(proto_err(format!("ws: frame too large ({v} bytes)")));
                }
                (10usize, v as usize)
            } else {
                (2usize, len7)
            };
            if payload_len > MAX_WS_FRAME {
                return Err(proto_err(format!(
                    "ws: frame too large ({payload_len} bytes)"
                )));
            }
            let mask = if masked {
                if s.len() < header_len + 4 {
                    return Ok(false);
                }
                let mut m = [0u8; 4];
                m.copy_from_slice(&s[header_len..header_len + 4]);
                header_len += 4;
                Some(m)
            } else {
                None
            };
            let total = header_len + payload_len;
            if s.len() < total {
                return Ok(false);
            }
            Some((opcode, header_len, total, mask))
        };
        let Some((opcode, header_len, total, mask)) = parsed else {
            return Ok(false);
        };
        let frame = self.raw.take(total);
        let mut payload = frame[header_len..].to_vec();
        if let Some(m) = mask {
            for (i, b) in payload.iter_mut().enumerate() {
                *b ^= m[i & 3];
            }
        }
        match opcode {
            0x0 | 0x1 | 0x2 => {
                self.plain.append(&payload);
                Ok(true)
            }
            0x8 => {
                self.eof = true;
                Ok(true)
            }
            0x9 => {
                // Ping: reply with a masked pong carrying the same payload.
                self.write_pending
                    .append(&build_ws_frame(0xA, &payload, true));
                let _ = self.poll_drain_write(cx);
                Ok(true)
            }
            0xA => Ok(true), // Pong: ignore
            other => Err(proto_err(format!("ws: unsupported opcode 0x{other:x}"))),
        }
    }
}

impl AsyncRead for WsStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        loop {
            if !this.plain.is_empty() {
                let n = {
                    let slice = this.plain.slice();
                    let n = slice.len().min(buf.remaining());
                    buf.put_slice(&slice[..n]);
                    n
                };
                this.plain.consume(n);
                return Poll::Ready(Ok(()));
            }
            if this.eof {
                return Poll::Ready(Ok(()));
            }
            match this.parse_frame(cx) {
                Ok(true) => continue,
                Ok(false) => {}
                Err(e) => return Poll::Ready(Err(e)),
            }
            if this.eof {
                continue;
            }
            let mut tmp = [0u8; 8192];
            let mut rb = ReadBuf::new(&mut tmp);
            match Pin::new(&mut this.inner).poll_read(cx, &mut rb) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Ready(Ok(())) => {
                    if rb.filled().is_empty() {
                        this.eof = true;
                        if !this.raw.is_empty() {
                            return Poll::Ready(Err(proto_err("ws: truncated frame")));
                        }
                    } else {
                        this.raw.append(rb.filled());
                    }
                }
            }
        }
    }
}

impl AsyncWrite for WsStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        match this.poll_drain_write(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let n = buf.len().min(WS_MAX_CLIENT_FRAME);
        let frame = build_ws_frame(0x2, &buf[..n], true);
        this.write_pending.append(&frame);
        match this.poll_drain_write(cx) {
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Pending | Poll::Ready(Ok(())) => {}
        }
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match this.poll_drain_write(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match this.poll_drain_write(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }
        Pin::new(&mut this.inner).poll_shutdown(cx)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{duplex, AsyncReadExt, AsyncWriteExt};

    fn hex_decode(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn evp_bytes_to_key_matches_reference_vector() {
        // python: MD5 chain over b"password", 32 bytes.
        let key = evp_bytes_to_key(b"password", 32);
        assert_eq!(
            hex_encode(&key),
            "5f4dcc3b5aa765d61d8327deb882cf992b95990a9151374abd8ff8c5a7a0fe08"
        );
        let key16 = evp_bytes_to_key(b"password", 16);
        assert_eq!(hex_encode(&key16), "5f4dcc3b5aa765d61d8327deb882cf99");
    }

    #[test]
    fn hkdf_ss_subkey_matches_reference_vector() {
        let master: Vec<u8> = (0u8..32).collect();
        let salt: Vec<u8> = (16u8..48).collect();
        let subkey = derive_ss_subkey(&master, &salt, 32).unwrap();
        assert_eq!(
            hex_encode(&subkey),
            "6468bb2ad1ec9453fc24484275578f86675aedc00f3072e4be9197f2069f2703"
        );
    }

    #[test]
    fn aead_ctx_matches_reference_vectors_and_nonce_sequence() {
        let master: Vec<u8> = (0u8..32).collect();
        let salt: Vec<u8> = (16u8..48).collect();
        let subkey = derive_ss_subkey(&master, &salt, 32).unwrap();

        // AES-256-GCM, nonce 0 then nonce 1 (little-endian counter).
        let mut ctx = AeadCtx::new(AeadAlg::Aes256Gcm, &subkey).unwrap();
        let ct0 = ctx.seal(b"hello ss").unwrap();
        assert_eq!(hex_encode(&ct0), "aa5923221ef45863071537896ee6233a089cf68afcaf102e");
        assert_eq!(ctx.nonce, [1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
        let ct1 = ctx.seal(b"second").unwrap();
        assert_eq!(hex_encode(&ct1), "71b4f614c8aafadb41d515fc4696a31f46b0ebbd9008");
        assert_eq!(ctx.nonce, [2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);

        // Decrypt in order with a fresh context; out-of-order fails auth.
        let mut dec = AeadCtx::new(AeadAlg::Aes256Gcm, &subkey).unwrap();
        assert_eq!(dec.open(&ct0).unwrap(), b"hello ss");
        assert_eq!(dec.open(&ct1).unwrap(), b"second");
        let mut wrong = AeadCtx::new(AeadAlg::Aes256Gcm, &subkey).unwrap();
        assert!(wrong.open(&ct1).is_err());

        // ChaCha20-Poly1305 vector, nonce 0.
        let mut chacha = AeadCtx::new(AeadAlg::ChaCha20Poly1305, &subkey).unwrap();
        let cc0 = chacha.seal(b"hello ss").unwrap();
        assert_eq!(hex_encode(&cc0), "7274abfadff532e206f3c41e807fc6850e5ff7bc147b0722");

        // Nonce carries across all 12 little-endian bytes.
        let mut wrap = AeadCtx::new(AeadAlg::Aes128Gcm, &subkey[..16]).unwrap();
        wrap.nonce = [0xff; 12];
        wrap.bump_nonce();
        assert_eq!(wrap.nonce, [0u8; 12]);
    }

    #[test]
    fn cfb_state_matches_nist_vectors() {
        let iv = hex_decode("000102030405060708090a0b0c0d0e0f");
        let mut iv16 = [0u8; 16];
        iv16.copy_from_slice(&iv);
        let plaintext = hex_decode("6bc1bee22e409f96e93d7e117393172a");

        // AES-128-CFB128 (NIST SP 800-38A F.3.13).
        let key128 = hex_decode("2b7e151628aed2a6abf7158809cf4f3c");
        let mut enc = CfbState::new(AesBlock::new(&key128).unwrap(), iv16);
        let ct: Vec<u8> = plaintext.iter().map(|&b| enc.encrypt_byte(b)).collect();
        assert_eq!(hex_encode(&ct), "3b3fd92eb72dad20333449f8e83cfb4a");
        let mut dec = CfbState::new(AesBlock::new(&key128).unwrap(), iv16);
        let back: Vec<u8> = ct.iter().map(|&b| dec.decrypt_byte(b)).collect();
        assert_eq!(back, plaintext);

        // AES-256-CFB128 (NIST SP 800-38A F.3.17).
        let key256 = hex_decode(
            "603deb1015ca71be2b73aef0857d77811f352c073b6108d72d9810a30914dff4",
        );
        let mut enc = CfbState::new(AesBlock::new(&key256).unwrap(), iv16);
        let ct: Vec<u8> = plaintext.iter().map(|&b| enc.encrypt_byte(b)).collect();
        assert_eq!(hex_encode(&ct), "dc7e84bfda79164b7ecd8486985d3860");
        let mut dec = CfbState::new(AesBlock::new(&key256).unwrap(), iv16);
        let back: Vec<u8> = ct.iter().map(|&b| dec.decrypt_byte(b)).collect();
        assert_eq!(back, plaintext);
    }

    #[tokio::test]
    async fn ss_aead_framing_roundtrip_over_duplex() {
        for (alg, cipher_name) in [
            (AeadAlg::Aes128Gcm, "aes-128-gcm"),
            (AeadAlg::Aes256Gcm, "aes-256-gcm"),
            (AeadAlg::ChaCha20Poly1305, "chacha20-ietf-poly1305"),
        ] {
            let method = SsMethod::parse(cipher_name).unwrap();
            assert_eq!(method.aead(), Some(alg));
            let password = "ZRpgaBeGxtENIXgvhpkZBKz9GnWRS2dYcx9O+a2iwN4=";
            let key = evp_bytes_to_key(password.as_bytes(), method.key_len());
            let key_len = key.len();

            let addr = encode_socks5_addr("162.159.198.2", 443).unwrap();
            // Domain form is checked too.
            assert_eq!(
                encode_socks5_addr("example.com", 80).unwrap(),
                [0x03, 11, b'e', b'x', b'a', b'm', b'p', b'l', b'e', b'.', b'c', b'o', b'm', 0x00, 0x50]
            );
            // Large payload forces multiple 0x3FFF chunks.
            let data: Vec<u8> = (0..70_000).map(|i| (i % 251) as u8).collect();
            let mut expected_plain = addr.clone();
            expected_plain.extend_from_slice(&data);
            let response: Vec<u8> = (0..25_000).map(|i| (i % 239) as u8).collect();

            let (client, mut server) = duplex(16 * 1024);
            let server_key = key.clone();
            let expected_len = expected_plain.len();
            let expected_plain_server = expected_plain.clone();
            let response_server = response.clone();

            let server_task = tokio::spawn(async move {
                let mut salt = vec![0u8; key_len];
                server.read_exact(&mut salt).await.unwrap();
                let subkey = derive_ss_subkey(&server_key, &salt, key_len).unwrap();
                let mut dec = AeadCtx::new(alg, &subkey).unwrap();
                let mut decoded = Vec::new();
                let mut chunk_lens = Vec::new();
                while decoded.len() < expected_len {
                    let mut len_ct = vec![0u8; 2 + SS_AEAD_TAG];
                    server.read_exact(&mut len_ct).await.unwrap();
                    let len_pt = dec.open(&len_ct).unwrap();
                    assert_eq!(len_pt.len(), 2);
                    let len = u16::from_be_bytes([len_pt[0], len_pt[1]]) as usize;
                    assert!(len > 0 && len <= SS_MAX_CHUNK);
                    chunk_lens.push(len);
                    let mut payload_ct = vec![0u8; len + SS_AEAD_TAG];
                    server.read_exact(&mut payload_ct).await.unwrap();
                    let payload = dec.open(&payload_ct).unwrap();
                    assert_eq!(payload.len(), len);
                    decoded.extend_from_slice(&payload);
                }
                assert_eq!(decoded, expected_plain_server);
                assert!(chunk_lens.len() >= 2, "expected multiple chunks: {chunk_lens:?}");
                assert!(chunk_lens.iter().all(|&l| l <= SS_MAX_CHUNK));
                assert_eq!(chunk_lens[0], SS_MAX_CHUNK);

                // Reply with our own salt and three chunks of varying size.
                let mut salt = vec![0u8; key_len];
                rand::thread_rng().fill_bytes(&mut salt);
                let subkey = derive_ss_subkey(&server_key, &salt, key_len).unwrap();
                let mut enc = AeadCtx::new(alg, &subkey).unwrap();
                let mut wire = salt;
                for chunk in response_server.chunks(9000) {
                    assert!(chunk.len() <= SS_MAX_CHUNK);
                    wire.extend_from_slice(&enc.seal(&(chunk.len() as u16).to_be_bytes()).unwrap());
                    wire.extend_from_slice(&enc.seal(chunk).unwrap());
                }
                server.write_all(&wire).await.unwrap();
                server.shutdown().await.unwrap();
            });

            let mut client_stream = SsAeadStream::new(client, alg, key);
            client_stream.write_all(&expected_plain).await.unwrap();
            client_stream.flush().await.unwrap();
            let mut got = vec![0u8; response.len()];
            client_stream.read_exact(&mut got).await.unwrap();
            assert_eq!(got, response);
            let mut eof = [0u8; 1];
            let n = client_stream.read(&mut eof).await.unwrap();
            assert_eq!(n, 0);
            server_task.await.unwrap();
        }
    }

    #[tokio::test]
    async fn ss_aead_rejects_tampered_chunk() {
        let key = evp_bytes_to_key(b"secret", 16);
        let alg = AeadAlg::Aes128Gcm;
        let (client, mut server) = duplex(1024);
        let server_key = key.clone();
        let task = tokio::spawn(async move {
            // The server response salt is independent of the client request;
            // write the tampered chunk without waiting for client bytes.
            let mut salt = vec![0u8; 16];
            rand::thread_rng().fill_bytes(&mut salt);
            let subkey = derive_ss_subkey(&server_key, &salt, 16).unwrap();
            let mut enc = AeadCtx::new(alg, &subkey).unwrap();
            let mut wire = salt;
            wire.extend_from_slice(&enc.seal(&[0x00, 0x05]).unwrap());
            let mut payload = enc.seal(b"hello").unwrap();
            payload[0] ^= 0xff;
            wire.extend_from_slice(&payload);
            server.write_all(&wire).await.unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        });
        let mut stream = SsAeadStream::new(client, alg, key);
        let mut out = [0u8; 5];
        let err = stream.read_exact(&mut out).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        task.await.unwrap();
    }

    #[tokio::test]
    async fn ss_cfb_roundtrip_over_duplex() {
        for (cipher, key_len) in [("aes-128-cfb", 16usize), ("aes-256-cfb", 32usize)] {
            let method = SsMethod::parse(cipher).unwrap();
            assert!(method.aead().is_none());
            assert_eq!(method.key_len(), key_len);
            let key = evp_bytes_to_key(b"legacy-pass", key_len);
            let addr = encode_socks5_addr("162.159.198.2", 443).unwrap();
            let data: Vec<u8> = (0..5000).map(|i| (i % 251) as u8).collect();
            let mut expected_plain = addr.clone();
            expected_plain.extend_from_slice(&data);
            let response: Vec<u8> = (0..3000).map(|i| (i % 233) as u8).collect();

            let (client, mut server) = duplex(16 * 1024);
            let server_key = key.clone();
            let expected_len = expected_plain.len();
            let expected_plain_server = expected_plain.clone();
            let response_server = response.clone();

            let server_task = tokio::spawn(async move {
                let mut iv = [0u8; 16];
                server.read_exact(&mut iv).await.unwrap();
                let mut dec =
                    CfbState::new(AesBlock::new(&server_key).unwrap(), iv);
                let mut decoded = Vec::new();
                let mut chunk = vec![0u8; expected_len];
                server.read_exact(&mut chunk).await.unwrap();
                for b in chunk {
                    decoded.push(dec.decrypt_byte(b));
                }
                assert_eq!(decoded, expected_plain_server);

                let mut iv = [0u8; 16];
                rand::thread_rng().fill_bytes(&mut iv);
                let mut enc = CfbState::new(AesBlock::new(&server_key).unwrap(), iv);
                let mut wire = iv.to_vec();
                for b in &response_server {
                    wire.push(enc.encrypt_byte(*b));
                }
                server.write_all(&wire).await.unwrap();
                server.shutdown().await.unwrap();
            });

            let mut client_stream = SsCfbStream::new(client, key);
            client_stream.write_all(&expected_plain).await.unwrap();
            let mut got = vec![0u8; response.len()];
            client_stream.read_exact(&mut got).await.unwrap();
            assert_eq!(got, response);
            let mut eof = [0u8; 1];
            assert_eq!(client_stream.read(&mut eof).await.unwrap(), 0);
            server_task.await.unwrap();
        }
    }

    #[test]
    fn trojan_request_encoding_matches_protocol() {
        let req = encode_trojan_request(
            "0ab6c98dae3b48e8b9c4a776b6c9c19a",
            "example.com",
            80,
        )
        .unwrap();
        // sha224(password) as lowercase hex ASCII + CRLF + CONNECT(0x01) +
        // domain ATYP + addr + port + CRLF.
        assert_eq!(
            &req[..56],
            b"5d2bba0094aff993adfd4b3c3484909214e0afbc82e3f530e3fa1e9a"
        );
        assert_eq!(
            hex_encode(&req[56..]),
            "0d0a01030b6578616d706c652e636f6d00500d0a"
        );
        let ipv4 = encode_trojan_request("pw", "162.159.198.2", 443).unwrap();
        assert_eq!(ipv4[58], 0x01); // CONNECT
        assert_eq!(ipv4[59], 0x01); // IPv4 ATYP
        assert_eq!(&ipv4[60..64], &[162, 159, 198, 2]);
        assert_eq!(&ipv4[64..66], &[0x01, 0xbb]);
        assert_eq!(&ipv4[66..68], b"\r\n");
        let ipv6 = encode_trojan_request("pw", "2606:4700:4700::1111", 443).unwrap();
        assert_eq!(ipv6[59], 0x04); // IPv6 ATYP
        assert_eq!(ipv6.len(), 56 + 2 + 1 + 1 + 16 + 2 + 2);
    }

    #[test]
    fn vless_request_encoding_matches_protocol() {
        let uuid = "03fcc618-b93d-6796-6aed-8a38c975d581";
        let parsed = parse_uuid(uuid).unwrap();
        assert_eq!(
            hex_encode(&parsed),
            "03fcc618b93d67966aed8a38c975d581"
        );

        let req = encode_vless_request(uuid, "162.159.198.2", 443).unwrap();
        assert_eq!(req[0], 0x00);
        assert_eq!(&req[1..17], &parsed);
        assert_eq!(req[17], 0x00); // addons length
        assert_eq!(req[18], 0x01); // TCP command
        assert_eq!(&req[19..21], &[0x01, 0xbb]); // port 443 BE
        assert_eq!(req[21], 1); // IPv4
        assert_eq!(&req[22..26], &[162, 159, 198, 2]);
        assert_eq!(req.len(), 26);

        let dom = encode_vless_request(uuid, "example.com", 80).unwrap();
        assert_eq!(&dom[19..21], &[0x00, 0x50]); // port 80 BE
        assert_eq!(dom[21], 2); // domain
        assert_eq!(dom[22], 11);
        assert_eq!(&dom[23..34], b"example.com");
        assert_eq!(dom.len(), 34);

        let v6 = encode_vless_request(uuid, "2606:4700:4700::1111", 443).unwrap();
        assert_eq!(v6[21], 3); // IPv6
        assert_eq!(v6.len(), 21 + 1 + 16);

        assert!(parse_uuid("not-a-uuid").is_err());
    }

    #[test]
    fn mihomo_parse_ss_trojan_vless_and_rejects_unsupported() {
        let ss_yaml = r#"
type: ss
name: f0
server: 185.215.132.18
port: 19999
cipher: aes-256-gcm
password: ZRpgaBeGxtENIXgvhpkZBKz9GnWRS2dYcx9O+a2iwN4=
udp: true
"#;
        let value: serde_yaml::Value = serde_yaml::from_str(ss_yaml).unwrap();
        match spec_from_mihomo(&value).unwrap() {
            UpstreamSpec::Shadowsocks {
                server,
                port,
                cipher,
                password,
            } => {
                assert_eq!(server, "185.215.132.18");
                assert_eq!(port, 19999);
                assert_eq!(cipher, "aes-256-gcm");
                assert_eq!(password, "ZRpgaBeGxtENIXgvhpkZBKz9GnWRS2dYcx9O+a2iwN4=");
            }
            other => panic!("unexpected spec {other:?}"),
        }

        // CFB SS also parses.
        let ss_cfb = r#"
type: ss
server: 217.30.10.44
port: 9095
cipher: aes-256-cfb
password: N7j3pdTYkKmsy8CR
"#;
        let value: serde_yaml::Value = serde_yaml::from_str(ss_cfb).unwrap();
        assert!(matches!(
            spec_from_mihomo(&value).unwrap(),
            UpstreamSpec::Shadowsocks { .. }
        ));

        let trojan_yaml = r#"
type: trojan
name: f183
server: 139.84.231.142
port: 443
password: 0ab6c98dae3b48e8b9c4a776b6c9c19a
sni: explorecareerpathsandunlockprofessionalsuccesstoday.com
skip-cert-verify: true
udp: true
"#;
        let value: serde_yaml::Value = serde_yaml::from_str(trojan_yaml).unwrap();
        match spec_from_mihomo(&value).unwrap() {
            UpstreamSpec::Trojan {
                server,
                port,
                password,
                sni,
                skip_cert_verify,
            } => {
                assert_eq!(server, "139.84.231.142");
                assert_eq!(port, 443);
                assert_eq!(password, "0ab6c98dae3b48e8b9c4a776b6c9c19a");
                assert_eq!(
                    sni.as_deref(),
                    Some("explorecareerpathsandunlockprofessionalsuccesstoday.com")
                );
                assert!(skip_cert_verify);
            }
            other => panic!("unexpected spec {other:?}"),
        }

        let vless_tcp = r#"
type: vless
name: f16
server: kuruish.org
port: 443
uuid: 03fcc618-b93d-6796-6aed-8a38c975d581
network: tcp
tls: true
udp: true
skip-cert-verify: true
servername: kuruish.org
"#;
        let value: serde_yaml::Value = serde_yaml::from_str(vless_tcp).unwrap();
        match spec_from_mihomo(&value).unwrap() {
            UpstreamSpec::Vless {
                server,
                port,
                uuid,
                network,
                tls,
                sni,
                skip_cert_verify,
                ws_path,
                ws_host,
            } => {
                assert_eq!(server, "kuruish.org");
                assert_eq!(port, 443);
                assert_eq!(uuid, "03fcc618-b93d-6796-6aed-8a38c975d581");
                assert_eq!(network, "tcp");
                assert!(tls);
                assert_eq!(sni.as_deref(), Some("kuruish.org"));
                assert!(skip_cert_verify);
                assert!(ws_path.is_none());
                assert!(ws_host.is_none());
            }
            other => panic!("unexpected spec {other:?}"),
        }

        let vless_ws = r#"
type: vless
name: f252
server: xray-dmr3b3hy-calm-maple-7.cloady.io
port: 443
uuid: 06a5afa1-2bbc-a5d1-1770-becd1089c636
network: ws
tls: true
udp: true
skip-cert-verify: true
servername: xray-dmr3b3hy-calm-maple-7.cloady.io
ws-opts:
  path: /0175469f14317d82
  headers:
    Host: xray-dmr3b3hy-calm-maple-7.cloady.io
"#;
        let value: serde_yaml::Value = serde_yaml::from_str(vless_ws).unwrap();
        match spec_from_mihomo(&value).unwrap() {
            UpstreamSpec::Vless {
                network,
                ws_path,
                ws_host,
                ..
            } => {
                assert_eq!(network, "ws");
                assert_eq!(ws_path.as_deref(), Some("/0175469f14317d82"));
                assert_eq!(
                    ws_host.as_deref(),
                    Some("xray-dmr3b3hy-calm-maple-7.cloady.io")
                );
            }
            other => panic!("unexpected spec {other:?}"),
        }

        // Unsupported proxy types / transports / ciphers return clear errors.
        let masque: serde_yaml::Value = serde_yaml::from_str(
            "type: masque\nserver: 162.159.198.2\nport: 443\nnetwork: h2\n",
        )
        .unwrap();
        let err = spec_from_mihomo(&masque).unwrap_err();
        assert!(err.contains("unsupported proxy type"), "{err}");

        let vless_grpc: serde_yaml::Value = serde_yaml::from_str(
            "type: vless\nserver: example.com\nport: 443\nuuid: 03fcc618-b93d-6796-6aed-8a38c975d581\nnetwork: grpc\n",
        )
        .unwrap();
        let err = spec_from_mihomo(&vless_grpc).unwrap_err();
        assert_eq!(err, "vless grpc unsupported");

        for bad_cipher in ["rc4-md5", "2022-blake3-aes-256-gcm", "2022-blake3-chacha20-poly1305"] {
            let yaml = format!(
                "type: ss\nserver: 1.2.3.4\nport: 8388\ncipher: {bad_cipher}\npassword: x\n"
            );
            let value: serde_yaml::Value = serde_yaml::from_str(&yaml).unwrap();
            let err = spec_from_mihomo(&value).unwrap_err();
            assert!(err.contains("unsupported shadowsocks cipher"), "{err}");
        }
    }

    #[tokio::test]
    async fn ws_stream_decodes_frames_ping_and_close() {
        let (client, mut server) = duplex(16 * 1024);
        let mut wire = Vec::new();
        wire.extend(build_ws_frame(0x9, b"pi", false)); // ping
        wire.extend(build_ws_frame(0x2, b"hello", false)); // binary
        wire.extend_from_slice(&[0x02, 0x02, b'w', b'o']); // fragmented binary, FIN=0
        wire.extend_from_slice(&[0x80, 0x05, b'r', b'l', b'd', b'!', b'!']); // continuation, FIN=1
        wire.extend(build_ws_frame(0x2, b"", false)); // empty binary frame
        wire.extend(build_ws_frame(0x8, &[], false)); // close
        server.write_all(&wire).await.unwrap();

        let mut ws = WsStream {
            inner: Box::new(client),
            raw: Buf::default(),
            plain: Buf::default(),
            write_pending: Buf::default(),
            eof: false,
        };
        let mut got = Vec::new();
        ws.read_to_end(&mut got).await.unwrap();
        assert_eq!(got, b"helloworld!!");

        // Client must have answered the ping with a masked pong frame.
        let mut pong = [0u8; 8];
        server.read_exact(&mut pong).await.unwrap();
        assert_eq!(pong[0], 0x8a); // FIN + pong
        assert_eq!(pong[1] & 0x80, 0x80); // masked
        assert_eq!(pong[1] & 0x7f, 2);
        let mask = &pong[2..6];
        assert_eq!(pong[6] ^ mask[0], b'p');
        assert_eq!(pong[7] ^ mask[1], b'i');
    }

    #[tokio::test]
    async fn ws_client_frames_are_masked() {
        let (client, mut server) = duplex(1024);
        let mut ws = WsStream {
            inner: Box::new(client),
            raw: Buf::default(),
            plain: Buf::default(),
            write_pending: Buf::default(),
            eof: false,
        };
        ws.write_all(b"abc").await.unwrap();
        let mut frame = [0u8; 9]; // 2 header + 4 mask + 3 payload
        server.read_exact(&mut frame).await.unwrap();
        assert_eq!(frame[0], 0x82); // FIN + binary
        assert_eq!(frame[1], 0x80 | 3); // masked, len 3
        let mask = &frame[2..6];
        let payload: Vec<u8> = (0..3).map(|i| frame[6 + i] ^ mask[i & 3]).collect();
        assert_eq!(payload, b"abc");
    }

    #[tokio::test]
    async fn vless_response_stream_strips_header() {
        let (mut server, client) = duplex(1024);
        let server_task = tokio::spawn(async move {
            // version 0, addons_len 2, addons 0xaa 0xbb, payload "hi"
            server
                .write_all(&[0x00, 0x02, 0xaa, 0xbb, b'h', b'i'])
                .await
                .unwrap();
            server.shutdown().await.unwrap();
        });
        let mut stream = VlessResponseStream::new(Box::new(client));
        let mut got = Vec::new();
        stream.read_to_end(&mut got).await.unwrap();
        assert_eq!(got, b"hi");
        server_task.await.unwrap();
    }
}
