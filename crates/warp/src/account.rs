//! WARP device registration and the on-disk identity contract.
//!
//! The files match the Go stand exactly so both implementations can share an
//! accounts directory:
//!
//! ```text
//! accounts/<id>/reg.json   {"registration_id","token","private_key"}
//! accounts/<id>/conf.json  {"account":{...},"config":{"peers":[...],"interface":{...}}}
//! accounts/<id>/meta.json  {"id","created_at","virtual_ip"}
//! ```

use std::fs;
use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, Ipv6Addr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{Result, WarpError};

const API_HOST: &str = "api.cloudflareclient.com";
const API_PATH: &str = "/v0a1922/reg";
const API_UA: &str = "okhttp/3.12.1";
const API_CLIENT_VERSION: &str = "a-6.30-3596";
const MAX_RESPONSE: usize = 4 * 1024 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RegFile {
    pub registration_id: String,
    pub token: String,
    pub private_key: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ConfFile {
    pub account: Value,
    pub config: WarpConfig,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MetaFile {
    pub id: String,
    pub created_at: String,
    pub virtual_ip: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WarpConfig {
    #[serde(default)]
    pub client_id: Option<String>,
    pub peers: Vec<Peer>,
    pub interface: InterfaceConfig,
    #[serde(default)]
    pub services: Option<Services>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Peer {
    pub public_key: String,
    #[serde(default)]
    pub endpoint: Option<PeerEndpoint>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PeerEndpoint {
    #[serde(default)]
    pub v4: Option<String>,
    #[serde(default)]
    pub v6: Option<String>,
    #[serde(default)]
    pub host: Option<String>,
    #[serde(default)]
    pub ports: Vec<u16>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InterfaceConfig {
    pub addresses: InterfaceAddresses,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InterfaceAddresses {
    #[serde(default)]
    pub v4: String,
    #[serde(default)]
    pub v6: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Services {
    #[serde(default)]
    pub http_proxy: Option<String>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, Value>,
}

/// A registered WARP device plus its WireGuard keys.
#[derive(Clone, Debug)]
pub struct Identity {
    pub id: String,
    pub token: String,
    pub private_key: String,
    pub account: Value,
    pub config: WarpConfig,
}

#[derive(Debug, Deserialize)]
struct RegisterResponse {
    id: String,
    token: String,
    #[serde(default)]
    account: Value,
    config: WarpConfig,
}

#[derive(Clone, Debug, Serialize)]
pub struct AccountInfo {
    pub id: String,
    pub path: PathBuf,
    pub virtual_ip: Option<String>,
    pub modified_secs: u64,
}

impl Identity {
    /// Load `accounts/<id>` (reg.json + conf.json).
    pub fn load(dir: impl AsRef<Path>) -> Result<Self> {
        let dir = dir.as_ref();
        let reg_path = dir.join("reg.json");
        let conf_path = dir.join("conf.json");
        let reg_raw = fs::read(&reg_path)
            .map_err(|e| WarpError::Identity(format!("read {}: {e}", reg_path.display())))?;
        let conf_raw = fs::read(&conf_path)
            .map_err(|e| WarpError::Identity(format!("read {}: {e}", conf_path.display())))?;
        let reg: RegFile = serde_json::from_slice(&reg_raw)
            .map_err(|e| WarpError::Identity(format!("parse reg.json: {e}")))?;
        let conf: ConfFile = serde_json::from_slice(&conf_raw)
            .map_err(|e| WarpError::Identity(format!("parse conf.json: {e}")))?;
        if conf.config.peers.is_empty() {
            return Err(WarpError::Identity("identity has no peers".into()));
        }
        Ok(Identity {
            id: reg.registration_id,
            token: reg.token,
            private_key: reg.private_key,
            account: conf.account,
            config: conf.config,
        })
    }

    /// Persist the identity using the Go file layout. Writes are staged and
    /// renamed so a crash cannot leave a half-written key pair.
    pub fn save(&self, dir: impl AsRef<Path>) -> Result<()> {
        let dir = dir.as_ref();
        fs::create_dir_all(dir)?;
        let reg = RegFile {
            registration_id: self.id.clone(),
            token: self.token.clone(),
            private_key: self.private_key.clone(),
        };
        let conf = ConfFile {
            account: self.account.clone(),
            config: self.config.clone(),
        };
        write_json_atomic(&dir.join("reg.json"), &reg)?;
        write_json_atomic(&dir.join("conf.json"), &conf)?;
        let meta = MetaFile {
            id: self.id.clone(),
            created_at: rfc3339_now(),
            virtual_ip: self.local_v4().map(|v| v.to_string()).unwrap_or_default(),
        };
        write_json_atomic(&dir.join("meta.json"), &meta)?;
        Ok(())
    }

    pub fn private_key_bytes(&self) -> Result<[u8; 32]> {
        decode_key32(&self.private_key)
            .map_err(|e| WarpError::Identity(format!("private key: {e}")))
    }

    pub fn peer_public_key_bytes(&self) -> Result<[u8; 32]> {
        let peer = self
            .config
            .peers
            .first()
            .ok_or_else(|| WarpError::Identity("identity has no peers".into()))?;
        decode_key32(&peer.public_key)
            .map_err(|e| WarpError::Identity(format!("peer public key: {e}")))
    }

    pub fn local_v4(&self) -> Result<Ipv4Addr> {
        self.config
            .interface
            .addresses
            .v4
            .parse()
            .map_err(|e| WarpError::Identity(format!("interface v4: {e}")))
    }

    pub fn local_v6(&self) -> Option<Ipv6Addr> {
        if self.config.interface.addresses.v6.is_empty() {
            None
        } else {
            self.config.interface.addresses.v6.parse().ok()
        }
    }

    /// Endpoint candidate from the registration (host:port when valid).
    pub fn peer_endpoint(&self) -> Option<String> {
        let ep = self.config.peers.first()?.endpoint.as_ref()?;
        if let Some(v4) = ep.v4.as_deref() {
            let v4 = v4.trim();
            if let Ok(addr) = v4.parse::<std::net::SocketAddr>() {
                let port = if addr.port() == 0 { 2408 } else { addr.port() };
                return Some(format!("{}:{port}", addr.ip()));
            }
            if let Ok(ip) = v4.parse::<std::net::IpAddr>() {
                let port = ep.ports.first().copied().unwrap_or(2408);
                return Some(format!("{ip}:{port}"));
            }
        }
        ep.host.clone().filter(|h| !h.is_empty())
    }
}

/// List usable account directories, freshest first (same order the Go stand
/// uses for its initial lane picks).
pub fn list_accounts(dir: impl AsRef<Path>) -> io::Result<Vec<AccountInfo>> {
    let dir = dir.as_ref();
    let mut out = Vec::new();
    let entries = match fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(out),
        Err(e) => return Err(e),
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() || !path.join("reg.json").is_file() || !path.join("conf.json").is_file() {
            continue;
        }
        // Skip poisoned/abandoned directories: a key that is not a raw 32-byte
        // X25519 secret (for example a `.broken-cli-format` leftover with an
        // EC public key) used to be picked as a free account on every retry
        // and failed the whole lane start. Validate before publishing it.
        let Ok(reg_raw) = fs::read(path.join("reg.json")) else {
            continue;
        };
        let Ok(reg) = serde_json::from_slice::<RegFile>(&reg_raw) else {
            continue;
        };
        if decode_key32(&reg.private_key).is_err() {
            continue;
        }
        let Ok(conf_raw) = fs::read(path.join("conf.json")) else {
            continue;
        };
        let Ok(conf) = serde_json::from_slice::<ConfFile>(&conf_raw) else {
            continue;
        };
        if conf.config.peers.is_empty() {
            continue;
        }
        let id = path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or_default()
            .to_string();
        let virtual_ip = fs::read(path.join("meta.json"))
            .ok()
            .and_then(|raw| serde_json::from_slice::<MetaFile>(&raw).ok())
            .map(|m| m.virtual_ip);
        let modified = entry
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_secs())
            .unwrap_or(0);
        out.push(AccountInfo {
            id,
            path,
            virtual_ip,
            modified_secs: modified,
        });
    }
    out.sort_by_key(|a| std::cmp::Reverse(a.modified_secs));
    Ok(out)
}

/// Register a brand-new WARP device against Cloudflare and store it under
/// `accounts_dir/<id>`. One registration per lane keeps egress identities
/// distinct; the Rust pool can therefore rotate accounts by directory.
pub async fn register(accounts_dir: impl AsRef<Path>) -> Result<Identity> {
    let accounts_dir = accounts_dir.as_ref().to_path_buf();
    tokio::task::spawn_blocking(move || register_sync(accounts_dir))
        .await
        .map_err(|e| WarpError::Registration(format!("join: {e}")))?
}

/// Blocking registration used by background account-pool jobs. Same wire
/// request and on-disk layout as [`register`]; callers own the thread.
pub fn register_sync(accounts_dir: impl AsRef<Path>) -> Result<Identity> {
    let accounts_dir = accounts_dir.as_ref().to_path_buf();
    let mut rng = rand::rngs::OsRng;
    let mut private = [0u8; 32];
    rng.fill_bytes(&mut private);
    let secret = boringtun::x25519::StaticSecret::from(private);
    let public = boringtun::x25519::PublicKey::from(&secret);
    let public_b64 = base64::engine::general_purpose::STANDARD.encode(public.to_bytes());

    let identity = blocking_register(&public_b64)?;
    let identity = Identity {
        private_key: base64::engine::general_purpose::STANDARD.encode(private),
        ..identity
    };
    if identity.id.is_empty()
        || identity.id.contains('/')
        || identity.id.contains('\\')
        || identity.id.contains("..")
    {
        return Err(WarpError::Registration(
            "API returned an unsafe device id".into(),
        ));
    }
    let dir = accounts_dir.join(&identity.id);
    identity.save(&dir)?;
    Ok(identity)
}

fn blocking_register(public_key: &str) -> Result<Identity> {
    let body = serde_json::json!({
        "install_id": "",
        "fcm_token": "",
        "tos": rfc3339_now(),
        "key": public_key,
        "type": "Android",
        "model": "PC",
        "locale": "en_US",
        "warp_enabled": true,
    });
    let body = serde_json::to_vec(&body)
        .map_err(|e| WarpError::Registration(format!("serialize: {e}")))?;

    let mut stream = tls_connect()?;
    let request = format!(
        "POST {API_PATH} HTTP/1.1\r\n\
         Host: {API_HOST}\r\n\
         Content-Type: application/json; charset=UTF-8\r\n\
         User-Agent: {API_UA}\r\n\
         CF-Client-Version: {API_CLIENT_VERSION}\r\n\
         Accept: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n",
        body.len()
    );
    stream
        .write_all(request.as_bytes())
        .and_then(|_| stream.write_all(&body))
        .and_then(|_| stream.flush())
        .map_err(|e| WarpError::Registration(format!("TLS write: {e}")))?;

    let mut raw = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                raw.extend_from_slice(&chunk[..n]);
                if raw.len() > MAX_RESPONSE {
                    return Err(WarpError::Registration("response too large".into()));
                }
            }
            Err(e) if e.kind() == io::ErrorKind::TimedOut => break,
            Err(e) => return Err(WarpError::Registration(format!("TLS read: {e}"))),
        }
    }
    let (status, body) = parse_http_response(&raw)?;
    if !(200..300).contains(&status) {
        let text = String::from_utf8_lossy(&body);
        return Err(WarpError::Registration(format!(
            "API status {status}: {}",
            text.chars().take(400).collect::<String>()
        )));
    }
    let response: RegisterResponse = serde_json::from_slice(&body)
        .map_err(|e| WarpError::Registration(format!("parse response: {e}")))?;
    if response.config.peers.is_empty() {
        return Err(WarpError::Registration(
            "API response has no WireGuard peer".into(),
        ));
    }
    Ok(Identity {
        id: response.id,
        token: response.token,
        private_key: String::new(),
        account: response.account,
        config: response.config,
    })
}

fn tls_connect() -> Result<rustls::StreamOwned<rustls::ClientConnection, std::net::TcpStream>> {
    let addr = (API_HOST, 443);
    let tcp = std::net::TcpStream::connect(addr)
        .map_err(|e| WarpError::Registration(format!("TCP connect: {e}")))?;
    tcp.set_read_timeout(Some(Duration::from_secs(30)))?;
    tcp.set_write_timeout(Some(Duration::from_secs(30)))?;
    tcp.set_nodelay(true).ok();

    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| WarpError::Registration(format!("TLS versions: {e}")))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let server_name = rustls::pki_types::ServerName::try_from(API_HOST.to_string())
        .map_err(|e| WarpError::Registration(format!("server name: {e}")))?;
    let conn = rustls::ClientConnection::new(Arc::new(config), server_name)
        .map_err(|e| WarpError::Registration(format!("TLS client: {e}")))?;
    Ok(rustls::StreamOwned::new(conn, tcp))
}

fn parse_http_response(raw: &[u8]) -> Result<(u16, Vec<u8>)> {
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| WarpError::Registration("incomplete HTTP response".into()))?;
    let (head, body) = raw.split_at(split + 4);
    let head = String::from_utf8_lossy(head);
    let mut lines = head.lines();
    let status_line = lines
        .next()
        .ok_or_else(|| WarpError::Registration("empty HTTP response".into()))?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| WarpError::Registration("missing HTTP status".into()))?
        .parse()
        .map_err(|e| WarpError::Registration(format!("bad HTTP status: {e}")))?;

    let mut chunked = false;
    let mut content_length = None;
    for line in lines {
        if line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim().to_ascii_lowercase();
            let value = value.trim();
            if name == "transfer-encoding" && value.eq_ignore_ascii_case("chunked") {
                chunked = true;
            } else if name == "content-length" {
                content_length = value.parse::<usize>().ok();
            }
        }
    }
    let mut body = body.to_vec();
    if chunked {
        body = decode_chunked(&body)?;
    } else if let Some(len) = content_length {
        if body.len() > len {
            body.truncate(len);
        }
    }
    Ok((status, body))
}

fn decode_chunked(mut input: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let line_end = input
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| WarpError::Registration("bad chunk header".into()))?;
        let size_str = String::from_utf8_lossy(&input[..line_end]);
        let size = usize::from_str_radix(size_str.split(';').next().unwrap_or("").trim(), 16)
            .map_err(|e| WarpError::Registration(format!("bad chunk size: {e}")))?;
        input = &input[line_end + 2..];
        if size == 0 {
            break;
        }
        if input.len() < size + 2 {
            return Err(WarpError::Registration("truncated chunk".into()));
        }
        out.extend_from_slice(&input[..size]);
        input = &input[size + 2..];
    }
    Ok(out)
}

pub(crate) fn decode_key32(value: &str) -> std::result::Result<[u8; 32], String> {
    let raw = base64::engine::general_purpose::STANDARD
        .decode(value.trim())
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(value.trim()))
        .map_err(|e| e.to_string())?;
    if raw.len() != 32 {
        return Err(format!("expected 32 bytes, got {}", raw.len()));
    }
    let mut out = [0u8; 32];
    out.copy_from_slice(&raw);
    Ok(out)
}

fn write_json_atomic(path: &Path, value: &impl Serialize) -> Result<()> {
    let data = serde_json::to_vec_pretty(value)
        .map_err(|e| WarpError::Identity(format!("serialize {}: {e}", path.display())))?;
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, &data)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

/// UTC timestamp in the shape the WARP API receives from the Android client.
fn rfc3339_now() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.000000000Z",
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60
    )
}

/// Howard Hinnant's days-from-civil inverse.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m as u32, d as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_roundtrip_and_identity_files() {
        let parent = std::env::temp_dir().join(format!(
            "rr-warp-accts-{}-{}",
            std::process::id(),
            rand::random::<u32>()
        ));
        let dir = parent.join("test-device");
        let id = Identity {
            id: "test-device".into(),
            token: "tok".into(),
            private_key: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into(),
            account: serde_json::json!({"id":"acct"}),
            config: WarpConfig {
                client_id: Some("abcd".into()),
                peers: vec![Peer {
                    public_key: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into(),
                    endpoint: Some(PeerEndpoint {
                        v4: Some("162.159.192.10:0".into()),
                        v6: None,
                        host: Some("engage.cloudflareclient.com:2408".into()),
                        ports: vec![2408],
                    }),
                }],
                interface: InterfaceConfig {
                    addresses: InterfaceAddresses {
                        v4: "172.16.0.2".into(),
                        v6: "2606:4700:110:8073::1".into(),
                    },
                },
                services: None,
                extra: Default::default(),
            },
        };
        id.save(&dir).unwrap();
        let loaded = Identity::load(&dir).unwrap();
        assert_eq!(loaded.id, "test-device");
        assert_eq!(loaded.local_v4().unwrap(), Ipv4Addr::new(172, 16, 0, 2));
        assert_eq!(
            loaded.peer_endpoint().as_deref(),
            Some("162.159.192.10:2408")
        );
        assert_eq!(loaded.private_key_bytes().unwrap(), [0u8; 32]);
        let list = list_accounts(&parent).unwrap();
        assert!(list.iter().any(|a| a.id == "test-device"));
        let _ = fs::remove_dir_all(&parent);
    }

    #[test]
    fn chunked_response_decoding() {
        let body = b"4\r\nWiki\r\n5\r\npedia\r\n0\r\n\r\n";
        assert_eq!(decode_chunked(body).unwrap(), b"Wikipedia");
    }

    #[test]
    fn civil_dates_are_stable() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(20_453), (2025, 12, 31));
    }
}
