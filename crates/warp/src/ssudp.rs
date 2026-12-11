//! Shadowsocks AEAD UDP transport (SIP004).
//!
//! A lane's WireGuard datagrams are sealed as Shadowsocks UDP packets and
//! sent to one relay node. 174 of the Go fleet's 175 public transport nodes
//! are `aes-256-gcm` Shadowsocks, so speaking this one protocol removes the
//! separate mihomo process the old stand needed (`cmd/warp-router/ssbind.go`).
//!
//! Packet format:
//!
//! ```text
//! salt (keyLen bytes) || AEAD(key = HKDF-SHA1(master, salt, "ss-subkey"),
//!                            nonce = 0)[ ATYP ADDR PORT || payload ]
//! ```
//!
//! The master key is `EVP_BytesToKey(MD5, password)`. SIP004 fixes the UDP
//! nonce at zero; replay safety comes from a fresh salt per packet, and the
//! process-local counter folded into the salt tail removes the (negligible)
//! chance of a repeated salt even if the RNG ever repeats. No cipher other
//! than the three the fleet uses is accepted, matching the Go node parser.

use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use aes_gcm::aead::generic_array::GenericArray;
use aes_gcm::aead::{AeadInPlace, KeyInit};
use hkdf::Hkdf;
use md5::{Digest as Md5Digest, Md5};
use rand::RngCore;
use sha1::Sha1;
use tokio::net::UdpSocket;

use crate::error::{Result, WarpError};
use crate::path::{EndpointTarget, SsMethod, SsPath};
use crate::socks5udp::{append_addr, parse_addr, resolve_addr, ParsedAddr};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_DATAGRAM: usize = 65_535;

enum PacketCipher {
    Aes128(Box<aes_gcm::Aes128Gcm>),
    Aes256(Box<aes_gcm::Aes256Gcm>),
    ChaCha(Box<chacha20poly1305::ChaCha20Poly1305>),
}

impl PacketCipher {
    fn new(method: SsMethod, key: &[u8]) -> Result<Self> {
        let cipher = match method {
            SsMethod::Aes128Gcm => aes_gcm::Aes128Gcm::new_from_slice(key)
                .map(|c| Self::Aes128(Box::new(c)))
                .map_err(|_| WarpError::Transport("ss: invalid aes-128-gcm key".into()))?,
            SsMethod::Aes256Gcm => aes_gcm::Aes256Gcm::new_from_slice(key)
                .map(|c| Self::Aes256(Box::new(c)))
                .map_err(|_| WarpError::Transport("ss: invalid aes-256-gcm key".into()))?,
            SsMethod::Chacha20IetfPoly1305 => {
                chacha20poly1305::ChaCha20Poly1305::new_from_slice(key)
                    .map(|c| Self::ChaCha(Box::new(c)))
                    .map_err(|_| {
                        WarpError::Transport("ss: invalid chacha20-ietf-poly1305 key".into())
                    })?
            }
        };
        Ok(cipher)
    }

    fn encrypt_in_place(&self, nonce: &[u8; 12], data: &mut [u8]) -> Result<[u8; 16]> {
        let nonce = GenericArray::from_slice(nonce);
        let tag = match self {
            Self::Aes128(cipher) => cipher.encrypt_in_place_detached(nonce, &[], data),
            Self::Aes256(cipher) => cipher.encrypt_in_place_detached(nonce, &[], data),
            Self::ChaCha(cipher) => cipher.encrypt_in_place_detached(nonce, &[], data),
        }
        .map_err(|_| WarpError::Transport("ss: encrypt failed".into()))?;
        let mut out = [0u8; 16];
        out.copy_from_slice(&tag);
        Ok(out)
    }

    fn decrypt_in_place(&self, nonce: &[u8; 12], data: &mut [u8], tag: &[u8]) -> Result<()> {
        if tag.len() != 16 {
            return Err(WarpError::Transport("ss: truncated auth tag".into()));
        }
        let nonce = GenericArray::from_slice(nonce);
        let tag = GenericArray::from_slice(tag);
        match self {
            Self::Aes128(cipher) => cipher.decrypt_in_place_detached(nonce, &[], data, tag),
            Self::Aes256(cipher) => cipher.decrypt_in_place_detached(nonce, &[], data, tag),
            Self::ChaCha(cipher) => cipher.decrypt_in_place_detached(nonce, &[], data, tag),
        }
        .map_err(|_| WarpError::Transport("ss: decrypt failed".into()))
    }
}

/// OpenSSL's `EVP_BytesToKey(MD5, password)`, the Shadowsocks master key.
fn evp_bytes_to_key(password: &[u8], key_len: usize) -> Vec<u8> {
    let mut prev: Vec<u8> = Vec::new();
    let mut out = Vec::with_capacity(key_len + 16);
    while out.len() < key_len {
        let mut hasher = Md5::new();
        hasher.update(&prev);
        hasher.update(password);
        prev = hasher.finalize().to_vec();
        out.extend_from_slice(&prev);
    }
    out.truncate(key_len);
    out
}

fn derive_subkey(master: &[u8], salt: &[u8], out: &mut [u8; 32]) -> Result<()> {
    let hkdf = Hkdf::<Sha1>::new(Some(salt), master);
    let okm = &mut out[..master.len()];
    hkdf.expand(b"ss-subkey", okm)
        .map_err(|_| WarpError::Transport("ss: hkdf-sha1 expand failed".into()))
}

fn fill_salt(out: &mut [u8], counter: &mut u64) {
    rand::rngs::OsRng.fill_bytes(out);
    *counter = counter.wrapping_add(1);
    // Fold the counter into the salt tail: salts stay statistically random,
    // and two packets cannot share one even if the RNG repeated.
    let seq = counter.to_be_bytes();
    let len = out.len();
    let n = len.min(seq.len());
    for index in 0..n {
        out[len - n + index] ^= seq[seq.len() - n + index];
    }
}

/// Seal one packet into `out`. `out` is reused between packets.
fn seal_into(
    method: SsMethod,
    master: &[u8],
    counter: &mut u64,
    target: &EndpointTarget,
    payload: &[u8],
    out: &mut Vec<u8>,
) -> Result<()> {
    let salt_len = master.len();
    out.clear();
    out.resize(salt_len, 0);
    fill_salt(&mut out[..salt_len], counter);
    append_addr(out, target)?;
    out.extend_from_slice(payload);

    let (salt, data) = out.split_at_mut(salt_len);
    let mut subkey = [0u8; 32];
    derive_subkey(master, salt, &mut subkey)?;
    let cipher = PacketCipher::new(method, &subkey[..salt_len])?;
    let tag = cipher.encrypt_in_place(&[0u8; 12], data)?;
    out.extend_from_slice(&tag);
    Ok(())
}

/// Decrypt one packet in place. Returns the sender address and the payload
/// location within the packet.
fn open_into(
    method: SsMethod,
    master: &[u8],
    packet: &mut [u8],
) -> Result<(ParsedAddr, usize, usize)> {
    let salt_len = master.len();
    if packet.len() < salt_len + 16 {
        return Err(WarpError::Transport("ss: short packet".into()));
    }
    let (salt, rest) = packet.split_at_mut(salt_len);
    let mut subkey = [0u8; 32];
    derive_subkey(master, salt, &mut subkey)?;
    let cipher = PacketCipher::new(method, &subkey[..salt_len])?;
    let (data, tag) = rest.split_at_mut(rest.len() - 16);
    cipher.decrypt_in_place(&[0u8; 12], data, tag)?;
    let (addr, consumed) = parse_addr(data)?;
    if consumed > data.len() {
        return Err(WarpError::Transport("ss: header exceeds packet".into()));
    }
    Ok((addr, salt_len + consumed, data.len() - consumed))
}

#[cfg(test)]
fn seal_packet(
    method: SsMethod,
    master: &[u8],
    counter: &mut u64,
    target: &EndpointTarget,
    payload: &[u8],
) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(master.len() + payload.len() + 32);
    seal_into(method, master, counter, target, payload, &mut out)?;
    Ok(out)
}

#[cfg(test)]
fn open_packet(
    method: SsMethod,
    master: &[u8],
    mut packet: Vec<u8>,
) -> Result<(ParsedAddr, Vec<u8>)> {
    let (addr, start, len) = open_into(method, master, &mut packet)?;
    Ok((addr, packet[start..start + len].to_vec()))
}

/// UDP relay transport to one WARP endpoint through one Shadowsocks node.
pub struct SsTransport {
    path: SsPath,
    master: Vec<u8>,
    target: EndpointTarget,
    udp: UdpSocket,
    salt_counter: u64,
    send_buf: Vec<u8>,
    recv_buf: Vec<u8>,
    last_source: Option<IpAddr>,
}

impl SsTransport {
    pub async fn open(path: &SsPath, target: EndpointTarget, timeout: Duration) -> Result<Self> {
        let timeout = if timeout.is_zero() {
            DEFAULT_TIMEOUT
        } else {
            timeout
        };
        let server = resolve_addr(&path.server, path.port).await?;
        let bind = if server.is_ipv4() {
            SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)
        } else {
            SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0)
        };
        let udp = timed(timeout, "ss connect", async {
            let socket = UdpSocket::bind(bind).await.map_err(WarpError::Io)?;
            socket.connect(server).await.map_err(WarpError::Io)?;
            Ok(socket)
        })
        .await?;
        let master = evp_bytes_to_key(path.password.as_bytes(), path.method.key_len());
        Ok(Self {
            path: path.clone(),
            master,
            target,
            udp,
            salt_counter: 0,
            send_buf: Vec::with_capacity(path.method.key_len() + 2048),
            recv_buf: vec![0u8; MAX_DATAGRAM],
            last_source: None,
        })
    }

    pub async fn send(&mut self, payload: &[u8]) -> Result<()> {
        seal_into(
            self.path.method,
            &self.master,
            &mut self.salt_counter,
            &self.target,
            payload,
            &mut self.send_buf,
        )?;
        self.udp.send(&self.send_buf).await.map_err(WarpError::Io)?;
        Ok(())
    }

    pub async fn recv(&mut self, buf: &mut [u8]) -> Result<usize> {
        let n = self
            .udp
            .recv(&mut self.recv_buf)
            .await
            .map_err(WarpError::Io)?;
        let (addr, start, len) =
            open_into(self.path.method, &self.master, &mut self.recv_buf[..n])?;
        if buf.len() < len {
            return Err(WarpError::Transport(format!(
                "ss: receive buffer {} smaller than packet payload {len}",
                buf.len()
            )));
        }
        buf[..len].copy_from_slice(&self.recv_buf[start..start + len]);
        self.last_source = addr.ip;
        Ok(len)
    }

    pub fn last_source(&self) -> Option<IpAddr> {
        self.last_source
    }

    /// Destination (WARP endpoint) every packet is addressed to.
    pub fn target(&self) -> &EndpointTarget {
        &self.target
    }
}

async fn timed<T>(
    timeout: Duration,
    what: &str,
    future: impl Future<Output = Result<T>>,
) -> Result<T> {
    match tokio::time::timeout(timeout, future).await {
        Ok(result) => result,
        Err(_) => Err(WarpError::Transport(format!(
            "{what} timed out after {timeout:?}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;

    // Independently produced with Python's hashlib/hmac + cryptography:
    // password "test-password-2026", salt 0x00..0x1f (or ..0x0f for AES-128),
    // wireguard payload 00010203040506070809.
    const KAT_AES256_PACKET: &str = concat!(
        "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
        "345e2a45c78db306d83f2038cab4e6af6d9ffdb2d0117a4e61547878e9c57912ab"
    );
    const KAT_AES128_PACKET: &str = concat!(
        "000102030405060708090a0b0c0d0e0f",
        "7f5dfd9be796953f8de1e325b007d1bae549e0ad9111f2c94ca50e8105d93d41a4"
    );
    const KAT_CHACHA_PACKET: &str = concat!(
        "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
        "7553be7bcf24af0d861046c9bfd6109aa5c6f3893047860a2af250ab11582ba6ad"
    );

    fn hex(text: &str) -> Vec<u8> {
        text.as_bytes()
            .chunks(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }

    #[test]
    fn master_key_and_known_answers_match_reference() {
        let master = evp_bytes_to_key(b"test-password-2026", 32);
        assert_eq!(
            master,
            hex("35db30679701a269dcb13c0c04bc3b88a9cd2a0a633429b4decc56e64af09f1f")
        );
        let mut subkey = [0u8; 32];
        derive_subkey(&master, &(0u8..32).collect::<Vec<_>>(), &mut subkey).unwrap();
        assert_eq!(
            &subkey[..],
            hex("6615d38fdbf1542ec9f90e385d5ab261ddc7f68f7057c3dde65a76c29c92e914").as_slice()
        );
        let cases = [
            (SsMethod::Aes256Gcm, KAT_AES256_PACKET),
            (SsMethod::Aes128Gcm, KAT_AES128_PACKET),
            (SsMethod::Chacha20IetfPoly1305, KAT_CHACHA_PACKET),
        ];
        for (method, packet) in cases {
            let master = evp_bytes_to_key(b"test-password-2026", method.key_len());
            let (addr, payload) = open_packet(method, &master, hex(packet)).unwrap();
            assert_eq!(addr.ip, Some("162.159.192.10".parse().unwrap()));
            assert_eq!(addr.port, 2408, "{method:?}");
            assert_eq!(payload, hex("00010203040506070809"), "{method:?}");
        }
    }

    #[test]
    fn seal_is_decryptable_for_every_supported_cipher() {
        let target = EndpointTarget::Host {
            host: "engage.cloudflareclient.com".into(),
            port: 2408,
        };
        for method in [
            SsMethod::Aes128Gcm,
            SsMethod::Aes256Gcm,
            SsMethod::Chacha20IetfPoly1305,
        ] {
            let master = evp_bytes_to_key(b"pw", method.key_len());
            let mut counter = 0u64;
            let first = seal_packet(method, &master, &mut counter, &target, b"one").unwrap();
            let second = seal_packet(method, &master, &mut counter, &target, b"two").unwrap();
            assert_ne!(first[..method.key_len()], second[..method.key_len()]);
            let (addr, payload) = open_packet(method, &master, first).unwrap();
            assert_eq!(addr.port, 2408);
            assert_eq!(payload, b"one");
        }
    }

    async fn mock_relay(path: SsPath) -> SocketAddr {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = socket.local_addr().unwrap();
        let master = evp_bytes_to_key(path.password.as_bytes(), path.method.key_len());
        let method = path.method;
        let counter = Arc::new(AtomicU64::new(0));
        tokio::spawn(async move {
            let mut buf = vec![0u8; MAX_DATAGRAM];
            loop {
                let Ok((n, from)) = socket.recv_from(&mut buf).await else {
                    return;
                };
                let packet = buf[..n].to_vec();
                let Ok((source, mut payload)) = open_packet(method, &master, packet) else {
                    continue;
                };
                assert_eq!(source.port, 2408);
                payload.extend_from_slice(b"-reply");
                let target = EndpointTarget::Ip(SocketAddr::new(
                    source.ip.unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST)),
                    source.port,
                ));
                let mut seq = counter.fetch_add(1, Ordering::SeqCst);
                if let Ok(reply) = seal_packet(method, &master, &mut seq, &target, &payload) {
                    let _ = socket.send_to(&reply, from).await;
                }
            }
        });
        addr
    }

    #[tokio::test]
    async fn round_trips_through_a_udp_relay() {
        let base = SsPath {
            server: "127.0.0.1".into(),
            port: 0,
            method: SsMethod::Aes256Gcm,
            password: "test-password-2026".into(),
        };
        let relay = mock_relay(base.clone()).await;
        let path = SsPath {
            port: relay.port(),
            ..base
        };
        let target = EndpointTarget::parse("[2606:4700:110::1]:2408").unwrap();
        let mut transport = SsTransport::open(&path, target, Duration::from_secs(2))
            .await
            .unwrap();
        // WireGuard handshake initiation shape: 148 bytes, type 1 in front.
        let mut handshake = [0u8; 148];
        handshake[0] = 1;
        for (i, byte) in handshake.iter_mut().enumerate().skip(1) {
            *byte = (i % 251) as u8;
        }
        transport.send(&handshake).await.unwrap();
        let mut buf = [0u8; 512];
        let n = tokio::time::timeout(Duration::from_secs(2), transport.recv(&mut buf))
            .await
            .expect("recv timed out")
            .expect("recv");
        assert_eq!(&buf[..n - b"-reply".len()], handshake);
        assert_eq!(&buf[n - b"-reply".len()..n], b"-reply");
        assert_eq!(
            transport.last_source(),
            Some(IpAddr::V6(Ipv6Addr::new(
                0x2606, 0x4700, 0x110, 0, 0, 0, 0, 1
            )))
        );
    }
}
