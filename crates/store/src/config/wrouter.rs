//! warp-router (`wrouter`) `config.yaml` schema.
//!
//! Mirrors `D:/С_PROJECTS/warp-router/.worktrees/impl/internal/config/config.go`.
//! Defaults match the Go `Defaults()` constructor and `Load()` migrations.
//! Token generation is deliberately not done here: `validate()` rejects weak
//! tokens so the owning binary can mint/persist a fresh 64-hex value once.

use std::path::Path;

use std::net::{IpAddr, SocketAddr};

use serde::{Deserialize, Serialize};

use super::{read_to_string, save_atomic, weak_token, ConfigError};

pub const MIN_AUTH_TOKEN_LEN: usize = 32;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct WrouterConfig {
    pub api: ApiConfig,
    pub proxy: ProxyConfig,
    pub server: WrouterServerConfig,
    pub accounts: WrouterAccountsConfig,
    pub pool: WrouterPoolConfig,
    pub data_dir: String,
    pub log_level: String,
    pub warp_plus_exe: String,
    pub allow_native_ipv6: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ApiConfig {
    pub host: String,
    pub port: u16,
    pub auth_token: String,
    /// Allow binding the control API outside loopback. Off by default: the
    /// API can create accounts and flip the system-wide VPN.
    pub allow_lan: bool,
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".into(),
            port: 8787,
            auth_token: String::new(),
            allow_lan: false,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ProxyConfig {
    pub socks_addr: String,
    pub http_addr: String,
    pub dns: String,
    pub allow_lan: bool,
    /// token (default) | loopback
    pub auth_mode: String,
    /// Client-facing proxy credential (same strength as the API token).
    pub auth_token: String,
    /// Concurrent front-proxy connection cap; 0 is rejected by validate.
    pub max_conns: i32,
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            socks_addr: "127.0.0.1:1080".into(),
            http_addr: "127.0.0.1:8118".into(),
            dns: "1.1.1.1".into(),
            allow_lan: false,
            auth_mode: "token".into(),
            auth_token: String::new(),
            max_conns: 256,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct WrouterServerConfig {
    pub selected_endpoint: String,
    pub scan_timeout_ms: u32,
    pub scan_max_rtt_ms: u32,
}

impl Default for WrouterServerConfig {
    fn default() -> Self {
        Self {
            selected_endpoint: String::new(),
            scan_timeout_ms: 60_000,
            scan_max_rtt_ms: 800,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct WrouterAccountsConfig {
    /// Seeding-only: state.json wins after first run.
    pub rotate_mode: String,
    pub rotate_interval_s: u32,
}

impl Default for WrouterAccountsConfig {
    fn default() -> Self {
        Self {
            rotate_mode: "manual".into(),
            rotate_interval_s: 0,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct WrouterPoolConfig {
    pub enabled: bool,
    pub size: u32,
    pub countries: Vec<String>,
    pub base_socks: u16,
    pub socks5_proxy: String,
    pub socks5_proxies: Vec<String>,
    pub proxy_endpoint: String,
    /// "id|socks_addr" or "id|socks|http|country" entries.
    pub r#static: Vec<String>,
    /// per_connection | sticky_destination | sticky_slot
    pub rotation: String,
    pub rotation_ttl_s: i32,
}

impl Default for WrouterPoolConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            size: 5,
            countries: Vec::new(),
            base_socks: 0,
            socks5_proxy: String::new(),
            socks5_proxies: Vec::new(),
            proxy_endpoint: String::new(),
            r#static: Vec::new(),
            rotation: "sticky_destination".into(),
            rotation_ttl_s: 600,
        }
    }
}

impl Default for WrouterConfig {
    fn default() -> Self {
        Self {
            api: ApiConfig {
                host: "127.0.0.1".into(),
                port: 8787,
                auth_token: String::new(),
                allow_lan: false,
            },
            proxy: ProxyConfig {
                socks_addr: "127.0.0.1:1080".into(),
                http_addr: "127.0.0.1:8118".into(),
                dns: "1.1.1.1".into(),
                allow_lan: false,
                auth_mode: "token".into(),
                auth_token: String::new(),
                max_conns: 256,
            },
            server: WrouterServerConfig {
                selected_endpoint: String::new(),
                scan_timeout_ms: 60_000,
                scan_max_rtt_ms: 800,
            },
            accounts: WrouterAccountsConfig {
                rotate_mode: "manual".into(),
                rotate_interval_s: 0,
            },
            pool: WrouterPoolConfig {
                enabled: false,
                size: 5,
                countries: Vec::new(),
                base_socks: 0,
                socks5_proxy: String::new(),
                socks5_proxies: Vec::new(),
                proxy_endpoint: String::new(),
                r#static: Vec::new(),
                rotation: "sticky_destination".into(),
                rotation_ttl_s: 600,
            },
            data_dir: String::new(),
            log_level: "info".into(),
            warp_plus_exe: String::new(),
            allow_native_ipv6: false,
        }
    }
}

impl WrouterConfig {
    pub fn load(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let data = read_to_string(path.as_ref())?;
        let mut cfg: Self = serde_yaml::from_str(&data)?;
        cfg.apply_defaults();
        Ok(cfg)
    }

    pub fn from_yaml(data: &str) -> Result<Self, ConfigError> {
        let mut cfg: Self = serde_yaml::from_str(data)?;
        cfg.apply_defaults();
        Ok(cfg)
    }

    pub fn to_yaml(&self) -> Result<String, ConfigError> {
        Ok(serde_yaml::to_string(self)?)
    }

    pub fn save(&self, path: impl AsRef<Path>) -> Result<(), ConfigError> {
        save_atomic(path.as_ref(), self.to_yaml()?.as_bytes())
    }

    /// Go `Load` fills sentinel zeros. It also mints tokens; the Rust caller
    /// must do that explicitly and persist before serving.
    pub fn apply_defaults(&mut self) {
        let d = Self::default();
        if self.api.host.is_empty() {
            self.api.host = d.api.host;
        }
        if self.api.port == 0 {
            self.api.port = d.api.port;
        }
        if self.proxy.auth_mode.is_empty() {
            self.proxy.auth_mode = d.proxy.auth_mode;
        }
        if self.proxy.max_conns == 0 {
            self.proxy.max_conns = d.proxy.max_conns;
        }
        if self.proxy.socks_addr.is_empty() {
            self.proxy.socks_addr = d.proxy.socks_addr;
        }
        if self.proxy.http_addr.is_empty() {
            self.proxy.http_addr = d.proxy.http_addr;
        }
        if self.proxy.dns.is_empty() {
            self.proxy.dns = d.proxy.dns;
        }
        if self.server.scan_timeout_ms == 0 {
            self.server.scan_timeout_ms = d.server.scan_timeout_ms;
        }
        if self.server.scan_max_rtt_ms == 0 {
            self.server.scan_max_rtt_ms = d.server.scan_max_rtt_ms;
        }
        if self.log_level.is_empty() {
            self.log_level = d.log_level;
        }
        if self.pool.size == 0 {
            self.pool.size = d.pool.size;
        }
        if self.pool.rotation.is_empty() {
            self.pool.rotation = d.pool.rotation;
        }
        if self.pool.rotation_ttl_s == 0 {
            self.pool.rotation_ttl_s = d.pool.rotation_ttl_s;
        }
        if self.accounts.rotate_mode.is_empty() {
            self.accounts.rotate_mode = d.accounts.rotate_mode;
        }
    }

    /// Go `Validate()`: loopback listeners without `allow_lan`, valid auth
    /// mode, strong proxy token, known rotation mode.
    pub fn validate(&self) -> Result<(), ConfigError> {
        validate_addr(&self.proxy.socks_addr, self.proxy.allow_lan, "socks_addr")?;
        validate_addr(&self.proxy.http_addr, self.proxy.allow_lan, "http_addr")?;
        match self.proxy.auth_mode.as_str() {
            "" => {}
            "token" => {
                if weak_token(&self.proxy.auth_token, MIN_AUTH_TOKEN_LEN) {
                    return Err(ConfigError::Invalid(format!(
                        "proxy.auth_token is missing or shorter than {MIN_AUTH_TOKEN_LEN} chars"
                    )));
                }
            }
            "loopback" => {
                if self.proxy.allow_lan {
                    return Err(ConfigError::Invalid(
                        "proxy.auth_mode=loopback cannot be combined with proxy.allow_lan".into(),
                    ));
                }
            }
            other => {
                return Err(ConfigError::Invalid(format!(
                    "invalid proxy.auth_mode {other:?} (want token|loopback)"
                )));
            }
        }
        match self.pool.rotation.as_str() {
            "" | "per_connection" | "sticky_destination" | "sticky_slot" => {}
            other => {
                return Err(ConfigError::Invalid(format!(
                    "invalid pool.rotation {other:?} (want per_connection|sticky_destination|sticky_slot)"
                )));
            }
        }
        if self.proxy.max_conns < 0 {
            return Err(ConfigError::Invalid(format!(
                "invalid proxy.max_conns {}",
                self.proxy.max_conns
            )));
        }
        if self.pool.rotation_ttl_s < 0 {
            return Err(ConfigError::Invalid(format!(
                "invalid pool.rotation_ttl_s {}",
                self.pool.rotation_ttl_s
            )));
        }
        validate_host(&self.api.host, self.api.allow_lan, "api.host")?;
        Ok(())
    }
}

fn validate_host(host: &str, allow_lan: bool, name: &str) -> Result<(), ConfigError> {
    if host.is_empty() || host == "localhost" {
        return Ok(());
    }
    let ip: IpAddr = host
        .trim_matches(['[', ']'])
        .parse()
        .map_err(|_| ConfigError::Invalid(format!("invalid {name} {host:?}: not an IP")))?;
    if allow_lan || ip.is_loopback() {
        return Ok(());
    }
    Err(ConfigError::Invalid(format!(
        "{name} {host:?} must be loopback (127.0.0.1) without allow_lan"
    )))
}

fn validate_addr(addr: &str, allow_lan: bool, name: &str) -> Result<(), ConfigError> {
    if addr.is_empty() {
        return Ok(());
    }
    if let Some(port) = addr.strip_prefix("localhost:") {
        if port.parse::<u16>().is_ok() {
            return Ok(());
        }
        return Err(ConfigError::Invalid(format!(
            "invalid {name} {addr:?}: bad port"
        )));
    }
    if let Ok(sa) = addr.parse::<SocketAddr>() {
        if allow_lan || sa.ip().is_loopback() {
            return Ok(());
        }
        return Err(ConfigError::Invalid(format!(
            "{name} {addr:?} must be loopback (127.0.0.1 or ::1) without allow_lan"
        )));
    }
    if allow_lan {
        // Go's SplitHostPort still accepts a DNS name when LAN is allowed;
        // without allow_lan the host must be an IP and must be loopback.
        if let Some((host, port)) = addr.rsplit_once(':') {
            if !host.is_empty() && port.parse::<u16>().is_ok() {
                return Ok(());
            }
        }
    }
    Err(ConfigError::Invalid(format!(
        "invalid {name} {addr:?}: missing host/port"
    )))
}
