//! wrouter configuration and pool-option construction.
//!
//! The file is a subset of the Go `config.yaml` (`api`, `pool`) plus the
//! explicit lane list needed by the first milestone. Unknown Go keys are
//! ignored, so an existing config can be pointed at while we port fields.

use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use rr_pool::lane::LaneSeed;
use rr_pool::{LaneTemplate, PoolOptions, ProxyFrontConfig, UpstreamMode, MAX_POOL_LANES};
use rr_store::config::WrouterConfig;
use rr_warp::fleet::{parse_mihomo_fleet, FleetLane};
use rr_warp::path::{PathPolicy, TransportPath};
use serde::Deserialize;
use serde_yaml::Value;

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct FileConfig {
    pub api: ApiConfig,
    pub pool: PoolConfig,
    pub proxy: ProxyConfig,
    pub server: ServerCfg,
    pub accounts: AccountsCfg,
    /// Lane provider: `mock` | `static` | `warp`. Empty falls back to
    /// `pool.mode` (kept for the existing configs).
    pub driver: String,
    /// WARP identity directories for `driver: warp`. Empty means
    /// `<data-root>/accounts`; a relative path is resolved against the
    /// config file's directory.
    pub accounts_dir: String,
    /// True when the file contains Go `config.yaml` keys; defaults then
    /// follow the Go daemon (notably `proxy.auth_mode: token`).
    #[serde(skip)]
    pub go_config: bool,
    /// Set by the CLI/env opt-in before validation; permits the live stack
    /// port block. Never inferred from the config file itself.
    #[serde(skip)]
    pub allow_live_ports: bool,
}

impl Default for FileConfig {
    fn default() -> Self {
        Self {
            api: ApiConfig::default(),
            pool: PoolConfig::default(),
            proxy: ProxyConfig::default(),
            server: ServerCfg {
                selected_endpoint: String::new(),
                scan_timeout_ms: 60_000,
                scan_max_rtt_ms: 800,
            },
            accounts: AccountsCfg::default(),
            driver: String::new(),
            accounts_dir: String::new(),
            go_config: false,
            allow_live_ports: false,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct ServerCfg {
    pub selected_endpoint: String,
    pub scan_timeout_ms: u64,
    pub scan_max_rtt_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct AccountsCfg {
    pub rotate_mode: String,
    pub rotate_interval_s: u64,
}

impl Default for AccountsCfg {
    fn default() -> Self {
        Self {
            rotate_mode: "manual".to_string(),
            rotate_interval_s: 0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DriverKind {
    Mock,
    Static,
    Warp,
}

pub fn resolve_driver(config: &FileConfig) -> Result<DriverKind, String> {
    let raw = if !config.driver.trim().is_empty() {
        config.driver.trim()
    } else {
        config.pool.mode.trim()
    };
    if raw.is_empty() {
        // Go's live config has no driver/mode: the pool is driven by
        // `pool.static`. Infer static so the same file can be pointed at
        // during cutover; a config with neither falls back to the mock
        // driver (native smoke default).
        if !config.pool.static_entries.is_empty() || !config.pool.static_file.trim().is_empty() {
            return Ok(DriverKind::Static);
        }
        return Ok(DriverKind::Mock);
    }
    match raw.to_ascii_lowercase().as_str() {
        "mock" => Ok(DriverKind::Mock),
        "static" => Ok(DriverKind::Static),
        "warp" => Ok(DriverKind::Warp),
        other => Err(format!(
            "unsupported driver {other:?} (expected mock|static|warp)"
        )),
    }
}

pub fn resolve_accounts_dir(
    config: &FileConfig,
    data_root: &Path,
    config_dir: Option<&Path>,
) -> PathBuf {
    if config.accounts_dir.trim().is_empty() {
        return data_root.join("accounts");
    }
    resolve_path(config.accounts_dir.trim(), config_dir)
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct ApiConfig {
    pub host: String,
    pub port: u16,
    /// `token` (Go daemon default) or `loopback` (Go in-proc stand: the
    /// listener is loopback-only and no bearer is required).
    pub auth_mode: String,
    pub auth_token: String,
    /// Explicit opt-in for a non-loopback control listener (contract 0.1).
    pub allow_lan: bool,
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 18787,
            auth_mode: String::new(),
            auth_token: String::new(),
            allow_lan: false,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct PoolConfig {
    pub enabled: bool,
    pub mode: String,
    pub size: usize,
    pub base_socks: u16,
    pub base_http: u16,
    pub rotation: String,
    pub rotation_ttl_s: u64,
    pub cooldown_s: u64,
    pub default_lease_ttl_s: u64,
    pub max_lease_ttl_s: u64,
    pub accounts: Vec<String>,
    /// Static entries in the Go syntaxes: `id|socks[|http][|country]` or
    /// `http_front|socks_front` (`fleet/external_masque.txt`).
    #[serde(rename = "static", default)]
    pub static_entries: Vec<String>,
    /// Optional file with one static entry per line (fleet list).
    pub static_file: String,
    /// Explicit WARP endpoint candidates (`host:port`) for `driver: warp`.
    /// Empty uses the registration endpoint + built-in anycast list.
    pub endpoints: Vec<String>,
    /// File with one transport path per line: `ss://method:password@host:port`,
    /// `socks5://[user:pass@]host:port`, or `direct`. Relative to the config
    /// file. Blank lines and `#` comments are ignored.
    pub paths_file: String,
    /// Inline transport paths, same syntax as `paths_file`.
    pub paths: Vec<String>,
    /// Go `pool.socks5_proxy`: one bare `[user:pass@]host:port` SOCKS5 path.
    pub socks5_proxy: String,
    /// Go `pool.socks5_proxies`: the list form.
    pub socks5_proxies: Vec<String>,
    /// Consecutive path failures after which a lane falls back to direct UDP
    /// (the Go `directAfterPathFails` constant is 2).
    pub direct_after_path_fails: u32,
    /// How long a path that just failed is excluded from assignment.
    pub path_failure_cooldown_s: u64,
    /// Explicit lane definitions with known egress (static fronts or a
    /// pinned mock stand).
    pub lanes: Vec<LaneConfig>,
    pub health_interval_ms: u64,
    pub rotate_stagger_ms: u64,
    /// Optional provider process this daemon owns (mihomo static fleet,
    /// endpoint provider). Single-instance, stderr-logged, restart-backoff,
    /// killed with the daemon. Empty means an externally managed fleet.
    pub child: Option<ChildCfg>,
    /// Maximum simultaneously draining replacement lanes.
    pub replacement_slots: usize,
    /// Drain window before a replaced lane is retired.
    pub replacement_drain_s: u64,
    /// Optional mihomo fleet YAML (`proxies` fN/wN + listeners). When set,
    /// wrouter starts native in-process MASQUE lanes through the listed
    /// Shadowsocks/Trojan/VLESS upstreams; no mihomo process is needed.
    pub masque_file: String,
    /// Limit the number of native MASQUE lanes started (0 = all supported).
    pub masque_size: usize,
    /// Local listener blocks for native MASQUE lanes. Kept separate from the
    /// WARP `base_socks`/`base_http` blocks so both can share one process.
    pub masque_base_socks: u16,
    pub masque_base_http: u16,
    pub masque_mtu: usize,
    pub masque_require_ipv6: bool,
    pub masque_bind_attempts: u32,
    pub masque_bind_retry_ms: u64,
    /// Optional in-process route64 WireGuard lane (replaces the separate
    /// rotator + sing-box processes). Serves a stable local SOCKS/HTTP front
    /// on `socks_listen`/`http_listen`; the pool reaches it through a
    /// `pool.static` entry pointing at those ports.
    pub route64: Option<Route64Cfg>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct Route64Cfg {
    pub enabled: bool,
    pub socks_listen: String,
    pub http_listen: String,
    /// WireGuard peer `host:port` (e.g. `118.91.186.167:20173`).
    pub endpoint: String,
    pub private_key: String,
    pub public_key: String,
    /// Routed IPv6 prefix, e.g. `2a11:6c7:1105:da00::/56`. The low byte of
    /// the 4th hextet varies 00..ff, giving 256 local /128 addresses.
    pub prefix: String,
    /// Interface suffix in the low 64 bits, e.g. `::2`.
    pub suffix: String,
    pub mtu: usize,
    pub keepalive_s: Option<u16>,
    pub max_connections: usize,
}

impl Default for Route64Cfg {
    fn default() -> Self {
        Self {
            enabled: false,
            socks_listen: "127.0.0.1:12853".to_string(),
            http_listen: "127.0.0.1:12854".to_string(),
            endpoint: String::new(),
            private_key: String::new(),
            public_key: String::new(),
            prefix: String::new(),
            suffix: "::2".to_string(),
            mtu: 1280,
            keepalive_s: Some(25),
            max_connections: 256,
        }
    }
}

impl Route64Cfg {
    /// Expand `prefix` (/56) + `suffix` into the 256 local IPv6 addresses.
    pub fn addresses(&self) -> Result<Vec<std::net::Ipv6Addr>, String> {
        route64_addresses(&self.prefix, &self.suffix)
    }
}

/// Parse `prefix` (a /56, with or without the `/56` suffix) and `suffix`
/// (low 64 bits) into 256 local IPv6 addresses: the low byte of the 4th
/// hextet walks 00..ff and the suffix fills hextets 5..8.
pub fn route64_addresses(
    prefix: &str,
    suffix: &str,
) -> Result<Vec<std::net::Ipv6Addr>, String> {
    let prefix = prefix.trim();
    let suffix = suffix.trim();
    if prefix.is_empty() {
        return Err("pool.route64.prefix is empty".to_string());
    }
    let addr_part = match prefix.split_once('/') {
        Some((addr, bits)) => {
            let bits = bits
                .trim()
                .parse::<u8>()
                .map_err(|_| format!("pool.route64.prefix {prefix:?}: invalid prefix length"))?;
            if bits != 56 {
                return Err(format!(
                    "pool.route64.prefix {prefix:?}: expected a /56 prefix"
                ));
            }
            addr
        }
        None => prefix,
    };
    let base: std::net::Ipv6Addr = addr_part
        .parse()
        .map_err(|err| format!("pool.route64.prefix {prefix:?}: {err}"))?;
    let base_segments = base.segments();
    if base_segments[4..].iter().any(|segment| *segment != 0) {
        return Err(format!(
            "pool.route64.prefix {prefix:?}: low 64 bits must be zero (suffix fills them)"
        ));
    }
    if base_segments[3] & 0x00ff != 0 {
        return Err(format!(
            "pool.route64.prefix {prefix:?}: 4th hextet low byte must be 00 for the /56 range"
        ));
    }
    if suffix.is_empty() {
        return Err("pool.route64.suffix is empty".to_string());
    }
    let suffix_addr: std::net::Ipv6Addr = suffix
        .parse()
        .map_err(|err| format!("pool.route64.suffix {suffix:?}: {err}"))?;
    let suffix_segments = suffix_addr.segments();
    if suffix_segments[..4].iter().any(|segment| *segment != 0) {
        return Err(format!(
            "pool.route64.suffix {suffix:?}: only the low 64 bits may be set"
        ));
    }
    let mut out = Vec::with_capacity(256);
    for index in 0..=0xffu16 {
        let segments = [
            base_segments[0],
            base_segments[1],
            base_segments[2],
            (base_segments[3] & 0xff00) | index,
            suffix_segments[4],
            suffix_segments[5],
            suffix_segments[6],
            suffix_segments[7],
        ];
        out.push(std::net::Ipv6Addr::from(segments));
    }
    Ok(out)
}

/// Validate and resolve `pool.route64` when enabled. Returns the parsed
/// section plus the 256 local addresses; `None` when missing/disabled.
pub fn route64_config(
    pool: &PoolConfig,
) -> Result<Option<(Route64Cfg, Vec<std::net::Ipv6Addr>)>, String> {
    let Some(cfg) = &pool.route64 else {
        return Ok(None);
    };
    if !cfg.enabled {
        return Ok(None);
    }
    if cfg.endpoint.trim().is_empty() {
        return Err("pool.route64.endpoint is required when route64 is enabled".to_string());
    }
    validate_host_port(cfg.endpoint.trim(), "pool.route64.endpoint")?;
    if cfg.private_key.trim().is_empty() {
        return Err("pool.route64.private_key is required when route64 is enabled".to_string());
    }
    if cfg.public_key.trim().is_empty() {
        return Err("pool.route64.public_key is required when route64 is enabled".to_string());
    }
    let socks = parse_route64_listen(&cfg.socks_listen, "pool.route64.socks_listen")?;
    let http = parse_route64_listen(&cfg.http_listen, "pool.route64.http_listen")?;
    if socks == http {
        return Err(format!(
            "pool.route64.socks_listen and http_listen are identical: {socks}"
        ));
    }
    if cfg.mtu < 576 {
        return Err(format!(
            "pool.route64.mtu {} is too small (minimum 576)",
            cfg.mtu
        ));
    }
    if cfg.max_connections == 0 {
        return Err("pool.route64.max_connections must be > 0".to_string());
    }
    let addresses = cfg.addresses()?;
    Ok(Some((cfg.clone(), addresses)))
}

fn parse_route64_listen(value: &str, what: &str) -> Result<SocketAddr, String> {
    let addr: SocketAddr = value
        .trim()
        .parse()
        .map_err(|err| format!("{what} {value:?}: {err}"))?;
    if addr.port() < 1024 {
        return Err(format!(
            "{what} {value:?}: port must be >= 1024"
        ));
    }
    Ok(addr)
}

fn validate_host_port(value: &str, what: &str) -> Result<(), String> {
    let host = if value.starts_with('[') {
        match value.rsplit_once("]:") {
            Some((host, port)) => {
                if port.parse::<u16>().map_err(|_| format!("{what} {value:?}: bad port"))? == 0 {
                    return Err(format!("{what} {value:?}: port must be > 0"));
                }
                format!("{}]", host.trim_start_matches('['))
            }
            None => return Err(format!("{what} {value:?}: missing :port")),
        }
    } else {
        match value.rsplit_once(':') {
            Some((host, port)) => {
                if host.is_empty() {
                    return Err(format!("{what} {value:?}: missing host"));
                }
                if port.parse::<u16>().map_err(|_| format!("{what} {value:?}: bad port"))? == 0 {
                    return Err(format!("{what} {value:?}: port must be > 0"));
                }
                host.to_string()
            }
            None => return Err(format!("{what} {value:?}: missing :port")),
        }
    };
    if host.is_empty() {
        return Err(format!("{what} {value:?}: missing host"));
    }
    Ok(())
}


#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct ChildCfg {
    pub name: String,
    pub command: String,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    /// Log file; relative paths resolve under the pool data root.
    pub log: String,
    pub restart_backoff_ms: u64,
    pub max_backoff_ms: u64,
    /// 0 = unlimited.
    pub max_restarts: u32,
    pub stable_after_ms: u64,
    pub stop_timeout_ms: u64,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            mode: String::new(),
            size: 4,
            base_socks: 28000,
            base_http: 28050,
            rotation: "sticky_destination".to_string(),
            rotation_ttl_s: 600,
            cooldown_s: 60,
            default_lease_ttl_s: 300,
            max_lease_ttl_s: 3600,
            accounts: Vec::new(),
            static_entries: Vec::new(),
            static_file: String::new(),
            endpoints: Vec::new(),
            paths_file: String::new(),
            paths: Vec::new(),
            socks5_proxy: String::new(),
            socks5_proxies: Vec::new(),
            direct_after_path_fails: 2,
            path_failure_cooldown_s: 60,
            lanes: Vec::new(),
            health_interval_ms: 5000,
            rotate_stagger_ms: 0,
            child: None,
            replacement_slots: 8,
            replacement_drain_s: 120,
            masque_file: String::new(),
            masque_size: 0,
            masque_base_socks: 0,
            masque_base_http: 0,
            masque_mtu: 1280,
            masque_require_ipv6: true,
            masque_bind_attempts: 10,
            masque_bind_retry_ms: 200,
            route64: None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct ProxyConfig {
    pub enabled: bool,
    pub http_listen: String,
    pub socks_listen: String,
    pub connect_timeout_ms: u64,
    /// `direct`, `http`, `socks5`, or empty for mode-aware default
    /// (mock -> direct, static/warp -> http).
    pub upstream: String,
    /// `token` (Go default) or `loopback`. Native configs default to the
    /// explicit local ACL; Go configs map the Go default (`token`).
    pub auth_mode: String,
    /// Client-facing proxy credential (same value for SOCKS5 user/pass and
    /// HTTP Basic/Bearer). Never logged.
    pub auth_token: String,
    pub max_conns: i64,
    pub allow_lan: bool,
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            http_listen: "127.0.0.1:28000".to_string(),
            socks_listen: "127.0.0.1:28001".to_string(),
            connect_timeout_ms: 15_000,
            upstream: String::new(),
            auth_mode: "loopback".to_string(),
            auth_token: String::new(),
            max_conns: 256,
            allow_lan: false,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ProxySettings {
    pub config: ProxyFrontConfig,
    pub upstream: UpstreamMode,
}

/// Validate and translate the proxy front section. Token auth is the Go
/// default; native configs that omit auth use the explicit loopback ACL.
/// Live stack ports need `--allow-live-ports` / `WROUTER_ALLOW_LIVE_PORTS=1`.
pub fn build_proxy(config: &FileConfig) -> Result<Option<ProxySettings>, String> {
    if !config.proxy.enabled {
        return Ok(None);
    }
    let http = parse_listen(&config.proxy.http_listen)?;
    let socks = parse_listen(&config.proxy.socks_listen)?;
    ensure_test_port(&http, config.allow_live_ports)?;
    ensure_test_port(&socks, config.allow_live_ports)?;
    let allow_lan = config.proxy.allow_lan;
    ensure_loopback(&http, allow_lan)?;
    ensure_loopback(&socks, allow_lan)?;
    if http == socks {
        return Err(format!(
            "proxy HTTP and SOCKS listeners are identical: {http}"
        ));
    }
    listen_overlaps_lane(config, &http)?;
    listen_overlaps_lane(config, &socks)?;
    if config.proxy.max_conns < 0 {
        return Err(format!(
            "invalid proxy.max_conns {}",
            config.proxy.max_conns
        ));
    }
    let auth_mode = if config.proxy.auth_mode.is_empty() {
        if config.go_config {
            "token"
        } else {
            "loopback"
        }
    } else {
        config.proxy.auth_mode.as_str()
    };
    match auth_mode {
        "token" => {
            if config.proxy.auth_token.len() < rr_store::config::MIN_AUTH_TOKEN_LEN {
                return Err(format!(
                    "proxy.auth_token is missing or shorter than {} chars (auth_mode=token)",
                    rr_store::config::MIN_AUTH_TOKEN_LEN
                ));
            }
        }
        "loopback" => {
            if allow_lan {
                return Err(
                    "proxy.auth_mode=loopback cannot be combined with proxy.allow_lan \
                     (that would be an open proxy)"
                        .to_string(),
                );
            }
        }
        other => {
            return Err(format!(
                "invalid proxy.auth_mode {other:?} (want token|loopback)"
            ))
        }
    }
    let timeout_ms = if config.proxy.connect_timeout_ms == 0 {
        15_000
    } else {
        config.proxy.connect_timeout_ms.clamp(100, 120_000)
    };
    let driver = resolve_driver(config)?;
    let upstream = match config.proxy.upstream.to_ascii_lowercase().as_str() {
        "" if driver == DriverKind::Mock => UpstreamMode::Direct,
        "" => UpstreamMode::Http,
        "direct" if driver == DriverKind::Static => {
            return Err(
                "proxy.upstream: direct bypasses static lanes; use http or socks5".to_string(),
            )
        }
        "direct" => UpstreamMode::Direct,
        "http" => UpstreamMode::Http,
        "socks5" | "socks" => UpstreamMode::Socks5,
        other => {
            return Err(format!(
                "unsupported proxy.upstream {other:?} (direct|http|socks5)"
            ))
        }
    };
    Ok(Some(ProxySettings {
        config: ProxyFrontConfig {
            http_listen: http,
            socks_listen: socks,
            connect_timeout: std::time::Duration::from_millis(timeout_ms),
            auth_mode: auth_mode.to_string(),
            auth_token: config.proxy.auth_token.clone(),
            allow_lan,
            max_conns: config.proxy.max_conns.max(0) as usize,
        },
        upstream,
    }))
}

/// The live stack ports are off-limits unless the operator opts in
/// (`--allow-live-ports` or `WROUTER_ALLOW_LIVE_PORTS=1`). docs/PORTS.md.
pub fn ensure_test_port(listen: &str, allow_live: bool) -> Result<(), String> {
    if allow_live {
        return Ok(());
    }
    let port = listen
        .parse::<std::net::SocketAddr>()
        .map_err(|err| format!("invalid listen address {listen:?}: {err}"))?
        .port();
    let forbidden = matches!(port, 9001 | 8787 | 17890 | 1080 | 8118)
        || (8750..=8769).contains(&port)
        || (8250..=8269).contains(&port)
        || (8060..=9000).contains(&port);
    if forbidden {
        return Err(format!(
            "refusing live port {port}; pass --allow-live-ports (or WROUTER_ALLOW_LIVE_PORTS=1) to opt in"
        ));
    }
    Ok(())
}

/// The control/proxy listeners are loopback-only unless the owning section
/// opts in (`api.allow_lan` for the API, `proxy.allow_lan` for the fronts).
pub fn ensure_loopback(listen: &str, allow_lan: bool) -> Result<(), String> {
    let addr = listen
        .parse::<std::net::SocketAddr>()
        .map_err(|err| format!("invalid listen address {listen:?}: {err}"))?;
    if !addr.ip().is_loopback() && !allow_lan {
        return Err(format!(
            "refusing non-loopback bind {listen}; set allow_lan: true to opt in"
        ));
    }
    Ok(())
}

pub fn live_ports_opt_in(cli_flag: bool) -> bool {
    if cli_flag {
        return true;
    }
    matches!(
        std::env::var("WROUTER_ALLOW_LIVE_PORTS")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "1" | "true" | "yes"
    )
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default)]
pub struct LaneConfig {
    pub id: String,
    pub socks: String,
    pub http: String,
    pub country: Option<String>,
    pub public_ip: Option<String>,
    /// Defaults to `true`; set `false` for an unmanaged static front.
    pub managed: Option<bool>,
}

impl FileConfig {
    #[allow(dead_code)]
    pub fn load(path: &Path) -> Result<Self, String> {
        Self::load_with_warnings(path).map(|(config, _warnings)| config)
    }

    /// Load both the native Rust schema and the Go `config.yaml` schema,
    /// mapping Go fields into the runtime config. Native keys win when they
    /// are explicitly present; everything that cannot be honoured is
    /// reported as a warning instead of silently changing behaviour.
    pub fn load_with_warnings(path: &Path) -> Result<(Self, Vec<String>), String> {
        let body = fs::read_to_string(path)
            .map_err(|err| format!("read config {}: {err}", path.display()))?;
        let value: Value = serde_yaml::from_str(&body)
            .map_err(|err| format!("parse config {}: {err}", path.display()))?;
        let mut config: FileConfig = serde_yaml::from_str(&body)
            .map_err(|err| format!("parse config {}: {err}", path.display()))?;
        let go = WrouterConfig::from_yaml(&body)
            .map_err(|err| format!("parse Go config {}: {err}", path.display()))?;
        let mut warnings = Vec::new();
        if is_go_config(&value) {
            apply_go_config(&mut config, &go, &value, &mut warnings);
        }
        warn_unknown_keys(&value, &mut warnings);
        // Fail malformed transport paths at load, not at a lane's handshake.
        build_transport_paths(&config, path.parent())?;
        Ok((config, warnings))
    }
}

fn is_go_config(value: &Value) -> bool {
    const GO_PATHS: &[&[&str]] = &[
        &["data_dir"],
        &["proxy", "socks_addr"],
        &["proxy", "http_addr"],
        &["proxy", "dns"],
        &["pool", "countries"],
        &["pool", "proxy_endpoint"],
        &["allow_native_ipv6"],
        &["warp_plus_exe"],
        &["log_level"],
    ];
    GO_PATHS.iter().any(|path| has_path(value, path))
}

fn has_path(value: &Value, path: &[&str]) -> bool {
    let mut cursor = value;
    for key in path {
        let Value::Mapping(map) = cursor else {
            return false;
        };
        let Some(next) = map.get(Value::String((*key).to_string())) else {
            return false;
        };
        cursor = next;
    }
    true
}

fn apply_go_config(
    config: &mut FileConfig,
    go: &WrouterConfig,
    value: &Value,
    warnings: &mut Vec<String>,
) {
    config.go_config = true;
    if has_path(value, &["api", "host"]) {
        config.api.host = go.api.host.clone();
    }
    if has_path(value, &["api", "port"]) {
        config.api.port = go.api.port;
    }
    if has_path(value, &["api", "auth_token"]) {
        config.api.auth_token = go.api.auth_token.clone();
    }
    if let Some(mode) = value
        .get("api")
        .and_then(|api| api.get("auth_mode"))
        .and_then(Value::as_str)
    {
        config.api.auth_mode = mode.to_string();
    }
    if has_path(value, &["api", "allow_lan"]) {
        config.api.allow_lan = go.api.allow_lan;
    }

    let native_driver = has_path(value, &["driver"]) || has_path(value, &["pool", "mode"]);
    if !native_driver {
        // Go's live pool is a WARP lane set plus externally managed static
        // fronts; `pool.static` alone does not mean the static *driver*.
        config.driver = "warp".to_string();
        config.pool.mode = "warp".to_string();
    }
    if !has_path(value, &["proxy", "http_listen"])
        && (has_path(value, &["proxy", "http_addr"]) || !native_driver)
    {
        config.proxy.http_listen = go.proxy.http_addr.clone();
    }
    if !has_path(value, &["proxy", "socks_listen"])
        && (has_path(value, &["proxy", "socks_addr"]) || !native_driver)
    {
        config.proxy.socks_listen = go.proxy.socks_addr.clone();
    }
    config.proxy.auth_mode = go.proxy.auth_mode.clone();
    if !go.proxy.auth_token.is_empty() {
        config.proxy.auth_token = go.proxy.auth_token.clone();
    }
    config.proxy.max_conns = go.proxy.max_conns as i64;
    config.proxy.allow_lan = go.proxy.allow_lan;

    config.pool.enabled = go.pool.enabled;
    config.pool.size = go.pool.size as usize;
    if !go.pool.rotation.is_empty() {
        config.pool.rotation = go.pool.rotation.clone();
    }
    if go.pool.rotation_ttl_s > 0 {
        config.pool.rotation_ttl_s = go.pool.rotation_ttl_s as u64;
    }
    if !go.pool.r#static.is_empty() {
        config.pool.static_entries = go.pool.r#static.clone();
    }
    if go.pool.base_socks > 0 {
        config.pool.base_socks = go.pool.base_socks;
        if !has_path(value, &["pool", "base_http"]) {
            config.pool.base_http = go.pool.base_socks.saturating_add(500);
        }
    } else if !native_driver {
        // Go daemon fallback (service.go poolBaseSock = 8120; HTTP = +500).
        config.pool.base_socks = 8120;
        config.pool.base_http = 8620;
    }
    if !go.pool.proxy_endpoint.is_empty() {
        config.pool.endpoints = vec![go.pool.proxy_endpoint.clone()];
    }
    if !go.server.selected_endpoint.is_empty() {
        config.server.selected_endpoint = go.server.selected_endpoint.clone();
        if !config
            .pool
            .endpoints
            .iter()
            .any(|e| e == &go.server.selected_endpoint)
        {
            config
                .pool
                .endpoints
                .insert(0, go.server.selected_endpoint.clone());
        }
    }
    config.server.scan_timeout_ms = go.server.scan_timeout_ms as u64;
    config.server.scan_max_rtt_ms = go.server.scan_max_rtt_ms as u64;
    config.accounts.rotate_mode = go.accounts.rotate_mode.clone();
    config.accounts.rotate_interval_s = go.accounts.rotate_interval_s as u64;

    for path in [
        &["pool", "countries"][..],
        &["proxy", "dns"][..],
        &["data_dir"][..],
        &["warp_plus_exe"][..],
        &["allow_native_ipv6"][..],
        &["log_level"][..],
    ] {
        if has_path(value, path) {
            warnings.push(format!(
                "ignoring config key {}: not implemented by the Rust daemon",
                path.join(".")
            ));
        }
    }
}

fn warn_unknown_keys(value: &Value, warnings: &mut Vec<String>) {
    let Value::Mapping(top) = value else {
        return;
    };
    let top_allowed = [
        "api",
        "proxy",
        "pool",
        "driver",
        "accounts_dir",
        "server",
        "accounts",
        "data_dir",
        "log_level",
        "warp_plus_exe",
        "allow_native_ipv6",
    ];
    for key in top.keys() {
        let Some(key) = key.as_str() else { continue };
        if !top_allowed.contains(&key) {
            warnings.push(format!("ignoring unknown config key {key}"));
        }
    }
    let nested: &[(&str, &[&str])] = &[
        (
            "api",
            &["host", "port", "auth_mode", "auth_token", "allow_lan"],
        ),
        (
            "proxy",
            &[
                "enabled",
                "http_listen",
                "socks_listen",
                "connect_timeout_ms",
                "upstream",
                "auth_mode",
                "auth_token",
                "max_conns",
                "allow_lan",
                "socks_addr",
                "http_addr",
                "dns",
            ],
        ),
        (
            "pool",
            &[
                "enabled",
                "mode",
                "size",
                "base_socks",
                "base_http",
                "rotation",
                "rotation_ttl_s",
                "cooldown_s",
                "default_lease_ttl_s",
                "max_lease_ttl_s",
                "accounts",
                "static",
                "static_file",
                "endpoints",
                "paths_file",
                "paths",
                "socks5_proxy",
                "socks5_proxies",
                "direct_after_path_fails",
                "path_failure_cooldown_s",
                "lanes",
                "health_interval_ms",
                "rotate_stagger_ms",
                "child",
                "replacement_slots",
                "replacement_drain_s",
                "masque_file",
                "masque_size",
                "masque_base_socks",
                "masque_base_http",
                "masque_mtu",
                "masque_require_ipv6",
                "masque_bind_attempts",
                "masque_bind_retry_ms",
                "route64",
                "countries",
                "socks5_proxy",
                "socks5_proxies",
                "proxy_endpoint",
            ],
        ),
        (
            "server",
            &["selected_endpoint", "scan_timeout_ms", "scan_max_rtt_ms"],
        ),
        ("accounts", &["rotate_mode", "rotate_interval_s"]),
    ];
    for (section, allowed) in nested {
        if let Some(Value::Mapping(map)) = top.get(Value::String((*section).to_string())) {
            for key in map.keys() {
                let Some(key) = key.as_str() else { continue };
                if !allowed.contains(&key) {
                    warnings.push(format!("ignoring unknown config key {section}.{key}"));
                }
            }
        }
    }
}

/// Validate the pool section and translate it into manager options.
pub fn build_pool_options(
    config: &FileConfig,
    config_dir: Option<&Path>,
) -> Result<PoolOptions, String> {
    let pool = &config.pool;
    let driver = resolve_driver(config)?;
    if driver == DriverKind::Warp {
        if !pool.lanes.is_empty() {
            return Err(
                "driver=warp builds lanes from pool.base_socks/base_http; use pool.static entries for external fronts"
                    .to_string(),
            );
        }
        validate_warp_lane_ports(pool, config.allow_live_ports)?;
    }
    let (extra_managed_seeds, _masque_lanes) =
        load_masque_fleet(pool, config_dir, config.allow_live_ports)?;
    if let Some((route64, _)) = route64_config(pool)? {
        validate_route64_ports(pool, &route64, extra_managed_seeds.len())?;
    }
    if !matches!(
        pool.rotation.as_str(),
        "" | "per_connection" | "sticky_destination" | "sticky_slot"
    ) {
        return Err(format!(
            "unsupported pool.rotation {:?} (per_connection|sticky_destination|sticky_slot)",
            pool.rotation
        ));
    }

    let mut seeds: Vec<LaneSeed> = Vec::new();
    for (idx, lane) in pool.lanes.iter().enumerate() {
        if lane.socks.is_empty() && lane.http.is_empty() {
            return Err(format!("pool.lanes[{idx}] needs socks and/or http"));
        }
        let id = if lane.id.is_empty() {
            format!("lane-{idx}")
        } else {
            lane.id.clone()
        };
        let socks = if lane.socks.is_empty() {
            lane.http.clone()
        } else {
            lane.socks.clone()
        };
        let http = if lane.http.is_empty() {
            socks.clone()
        } else {
            lane.http.clone()
        };
        seeds.push(LaneSeed {
            id,
            socks,
            http,
            country: lane.country.clone(),
            public_ip: lane.public_ip.clone(),
            managed: lane.managed.unwrap_or(true),
            account: None,
        });
    }

    let mut static_entries = pool.static_entries.clone();
    if !pool.static_file.is_empty() {
        let path = resolve_path(&pool.static_file, config_dir);
        let body = fs::read_to_string(&path)
            .map_err(|err| format!("read static_file {}: {err}", path.display()))?;
        static_entries.extend(
            body.lines()
                .map(str::trim)
                .filter(|line| !line.is_empty())
                .map(str::to_string),
        );
    }
    if !static_entries.is_empty() {
        let mut parsed = rr_pool::parse_static_entries(&static_entries);
        if driver == DriverKind::Warp {
            // Go `pool.static` entries are externally managed fronts, not
            // WARP lanes: the driver delegates them to the static prober.
            for seed in &mut parsed {
                seed.managed = false;
            }
        }
        seeds.extend(parsed);
    }

    let mut seen_ids = std::collections::HashSet::new();
    for seed in &seeds {
        if !seen_ids.insert(seed.id.clone()) {
            return Err(format!("duplicate lane id {:?}", seed.id));
        }
    }

    let requested = pool.size;
    let size = match driver {
        DriverKind::Static => {
            if seeds.is_empty() {
                return Err("driver=static needs pool.lanes or pool.static entries".to_string());
            }
            if requested > 0 {
                requested.min(seeds.len())
            } else {
                seeds.len()
            }
        }
        DriverKind::Warp => requested.max(1),
        DriverKind::Mock => {
            if seeds.is_empty() {
                requested.max(1)
            } else if requested > 0 {
                requested
            } else {
                seeds.len()
            }
        }
    };

    let template = if matches!(driver, DriverKind::Mock | DriverKind::Warp) {
        let span = (size.max(requested).max(1)) as u32;
        if pool.base_socks as u32 + span > 65535 || pool.base_http as u32 + span > 65535 {
            return Err("pool.base_socks/base_http + size exceed 65535".to_string());
        }
        Some(LaneTemplate {
            id_prefix: "lane-".to_string(),
            base_socks: pool.base_socks,
            base_http: pool.base_http,
        })
    } else {
        None
    };

    let extra_template = if extra_managed_seeds.is_empty() {
        None
    } else {
        Some((
            size,
            LaneTemplate {
                id_prefix: "masque-".to_string(),
                base_socks: pool.masque_base_socks,
                base_http: pool.masque_base_http,
            },
        ))
    };
    Ok(PoolOptions {
        enabled: pool.enabled,
        size,
        rotation: pool.rotation.clone(),
        rotation_ttl_s: pool.rotation_ttl_s,
        default_lease_ttl_s: pool.default_lease_ttl_s,
        max_lease_ttl_s: pool.max_lease_ttl_s,
        cooldown_s: pool.cooldown_s,
        accounts: pool.accounts.clone(),
        seeds,
        extra_managed_seeds,
        extra_template,
        template,
        api_url: None,
        rotate_stagger_ms: pool.rotate_stagger_ms,
        restore_attempts: 12,
        restore_delay_ms: 3_000,
        // WARP identities are account directories owned by the WARP driver;
        // the manager must not invent `acct-NN` placeholders for them.
        accounts_managed_by_driver: driver == DriverKind::Warp,
        child: build_child_spec(pool, config_dir)?,
        replacement_slots: pool.replacement_slots.clamp(1, 64),
        replacement_drain_s: pool.replacement_drain_s.max(1),
    })
}

fn build_child_spec(
    pool: &PoolConfig,
    config_dir: Option<&Path>,
) -> Result<Option<rr_pool::child::ChildSpec>, String> {
    let Some(child) = &pool.child else {
        return Ok(None);
    };
    if child.command.trim().is_empty() {
        return Ok(None);
    }
    let command = child.command.trim();
    // A bare command name is looked up through PATH (mihomo, cmd, sh); a
    // path-like value resolves against the config directory so a copied
    // config tree stays portable.
    let command = if command.contains('/') || command.contains('\\') || command.starts_with('.') {
        let resolved = resolve_path(command, config_dir);
        // Drop `.` components so the child status/log shows one stable path.
        resolved
            .components()
            .collect::<PathBuf>()
            .display()
            .to_string()
    } else {
        command.to_string()
    };
    let mut spec = rr_pool::child::ChildSpec::named(
        if child.name.trim().is_empty() {
            "mihomo"
        } else {
            child.name.trim()
        },
        command,
    );
    spec.args = child.args.clone();
    spec.env = child.env.clone();
    spec.log = child.log.clone();
    if child.restart_backoff_ms > 0 {
        spec.restart_backoff_ms = child.restart_backoff_ms;
    }
    if child.max_backoff_ms > 0 {
        spec.max_backoff_ms = child.max_backoff_ms;
    }
    spec.max_restarts = child.max_restarts;
    if child.stable_after_ms > 0 {
        spec.stable_after_ms = child.stable_after_ms;
    }
    if child.stop_timeout_ms > 0 {
        spec.stop_timeout_ms = child.stop_timeout_ms;
    }
    Ok(Some(spec))
}

/// Transport paths from `pool.paths_file`, `pool.paths` and the Go
/// `pool.socks5_proxy(ies)` singletons, deduplicated in declaration order.
/// Called at config load (malformed URLs fail there) and by the pool driver
/// that wires `WarpDriverConfig`.
pub fn build_transport_paths(
    config: &FileConfig,
    config_dir: Option<&Path>,
) -> Result<Vec<TransportPath>, String> {
    let mut out: Vec<TransportPath> = Vec::new();
    {
        let mut push = |spec: &str, source: &str| -> Result<(), String> {
            let spec = spec.trim();
            if spec.is_empty() || spec.starts_with('#') {
                return Ok(());
            }
            let path = TransportPath::parse(spec).map_err(|err| format!("{source}: {err}"))?;
            if !out.iter().any(|known| known == &path) {
                out.push(path);
            }
            Ok(())
        };
        if !config.pool.paths_file.trim().is_empty() {
            let file = resolve_path(&config.pool.paths_file, config_dir);
            let body = fs::read_to_string(&file)
                .map_err(|err| format!("read pool.paths_file {}: {err}", file.display()))?;
            for (index, raw) in body.lines().enumerate() {
                let line = strip_trailing_comment(raw).trim();
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }
                push(
                    line,
                    &format!("pool.paths_file {}:{}", file.display(), index + 1),
                )?;
            }
        }
        for (index, spec) in config.pool.paths.iter().enumerate() {
            push(spec, &format!("pool.paths[{index}]"))?;
        }
        if !config.pool.socks5_proxy.trim().is_empty() {
            push(&config.pool.socks5_proxy, "pool.socks5_proxy")?;
        }
        for (index, spec) in config.pool.socks5_proxies.iter().enumerate() {
            push(spec, &format!("pool.socks5_proxies[{index}]"))?;
        }
    }
    Ok(out)
}

/// Direct-fallback policy for the pool driver.
pub fn build_path_policy(config: &FileConfig) -> PathPolicy {
    PathPolicy {
        direct_after_path_fails: config.pool.direct_after_path_fails,
        failure_cooldown: std::time::Duration::from_secs(config.pool.path_failure_cooldown_s),
    }
}

fn strip_trailing_comment(line: &str) -> &str {
    // A SIP002 `ss://...#name` fragment is valid, so only a comment
    // introduced by whitespace starts a comment.
    if let Some(index) = line.find(" #") {
        return &line[..index];
    }
    if let Some(index) = line.find("\t#") {
        return &line[..index];
    }
    line
}

/// Load the optional mihomo fleet and turn its supported MASQUE profiles
/// into managed pool seeds with their own local port block. The returned
/// lane list is used by the driver; parsing it twice is cheap and keeps the
/// pool builder's signature unchanged.
pub fn load_masque_fleet(
    pool: &PoolConfig,
    config_dir: Option<&Path>,
    allow_live: bool,
) -> Result<(Vec<LaneSeed>, Vec<FleetLane>), String> {
    if pool.masque_file.trim().is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let path = resolve_path(pool.masque_file.trim(), config_dir);
    let body = fs::read_to_string(&path)
        .map_err(|err| format!("read masque_file {}: {err}", path.display()))?;
    let parsed = parse_mihomo_fleet(&body)?;
    for line in &parsed.skipped {
        tracing::warn!(masque = %line, "skipping unsupported fleet profile");
    }
    if parsed.lanes.is_empty() {
        return Err(format!(
            "masque_file {} has no supported MASQUE profiles",
            path.display()
        ));
    }
    // `masque_size` is the number of ACTIVE lanes; the driver keeps every
    // supported profile as a spare so a redraw with live leases can bind a
    // fresh identity instead of reusing the burned one.
    let count = if pool.masque_size > 0 {
        pool.masque_size.min(parsed.lanes.len())
    } else {
        parsed.lanes.len()
    };
    if count == 0 {
        return Err("pool.masque_size resolved to zero active lanes".to_string());
    }
    if count > MAX_POOL_LANES {
        return Err(format!(
            "masque fleet has {count} lanes (max {MAX_POOL_LANES})"
        ));
    }
    if pool.masque_base_socks < 1024 || pool.masque_base_http < 1024 {
        return Err("pool.masque_base_socks/base_http must be >= 1024".to_string());
    }
    let span = count as u16;
    let socks_end = pool
        .masque_base_socks
        .checked_add(span - 1)
        .ok_or_else(|| "pool.masque_base_socks + size overflows".to_string())?;
    let http_end = pool
        .masque_base_http
        .checked_add(span - 1)
        .ok_or_else(|| "pool.masque_base_http + size overflows".to_string())?;
    if ranges_overlap(
        pool.masque_base_socks,
        socks_end,
        pool.masque_base_http,
        http_end,
    ) {
        return Err(format!(
            "masque SOCKS {}-{} overlaps HTTP {}-{}",
            pool.masque_base_socks, socks_end, pool.masque_base_http, http_end
        ));
    }
    if !allow_live && (pool.masque_base_socks < 28000 || socks_end > 28099) {
        return Err(format!(
            "pool.masque_base_socks range {}-{} must stay inside the test lane block 28000-28099 (or pass --allow-live-ports)",
            pool.masque_base_socks, socks_end
        ));
    }
    if !allow_live && (pool.masque_base_http < 28000 || http_end > 28099) {
        return Err(format!(
            "pool.masque_base_http range {}-{} must stay inside the test lane block 28000-28099 (or pass --allow-live-ports)",
            pool.masque_base_http, http_end
        ));
    }
    // The WARP block and the MASQUE block share the test lane range; they
    // must not overlap or both drivers will bind the same port.
    let warp_size = pool.size.max(1) as u16;
    let warp_socks_end = pool.base_socks.saturating_add(warp_size - 1);
    let warp_http_end = pool.base_http.saturating_add(warp_size - 1);
    if ranges_overlap(pool.base_socks, warp_socks_end, pool.masque_base_socks, socks_end)
        || ranges_overlap(pool.base_http, warp_http_end, pool.masque_base_http, http_end)
    {
        return Err("MASQUE listener block overlaps the WARP lane block".to_string());
    }
    let mut seeds = Vec::with_capacity(count);
    for idx in 0..count {
        seeds.push(LaneSeed::managed(
            format!("masque-{idx}"),
            format!("127.0.0.1:{}", pool.masque_base_socks as u32 + idx as u32),
            format!("127.0.0.1:{}", pool.masque_base_http as u32 + idx as u32),
        ));
    }
    Ok((seeds, parsed.lanes))
}

fn validate_warp_lane_ports(pool: &PoolConfig, allow_live: bool) -> Result<(), String> {
    if pool.size == 0 || pool.size > MAX_POOL_LANES {
        return Err(format!(
            "driver=warp pool.size must be 1..={MAX_POOL_LANES} (got {})",
            pool.size
        ));
    }
    let size = pool.size as u16;
    for (name, base) in [
        ("base_socks", pool.base_socks),
        ("base_http", pool.base_http),
    ] {
        let end = base
            .checked_add(size - 1)
            .ok_or_else(|| format!("pool.{name} + size overflows"))?;
        if allow_live {
            if base < 1024 {
                return Err(format!(
                    "driver=warp pool.{name} base {base} must be >= 1024"
                ));
            }
            continue;
        }
        if base < 28000 || end > 28099 {
            return Err(format!(
                "driver=warp pool.{name} range {base}-{end} must stay inside the test lane block 28000-28099 (or pass --allow-live-ports)"
            ));
        }
    }
    let socks_end = pool.base_socks + size - 1;
    let http_end = pool.base_http + size - 1;
    if ranges_overlap(pool.base_socks, socks_end, pool.base_http, http_end) {
        return Err(format!(
            "driver=warp lane SOCKS {}-{} overlaps HTTP {}-{}",
            pool.base_socks, socks_end, pool.base_http, http_end
        ));
    }
    Ok(())
}

fn ranges_overlap(a0: u16, a1: u16, b0: u16, b1: u16) -> bool {
    a0 <= b1 && b0 <= a1
}

fn validate_route64_ports(
    pool: &PoolConfig,
    route64: &Route64Cfg,
    masque_count: usize,
) -> Result<(), String> {
    let socks: SocketAddr = route64
        .socks_listen
        .trim()
        .parse()
        .map_err(|err| format!("pool.route64.socks_listen: {err}"))?;
    let http: SocketAddr = route64
        .http_listen
        .trim()
        .parse()
        .map_err(|err| format!("pool.route64.http_listen: {err}"))?;
    if socks.port() == http.port() {
        return Err(format!(
            "pool.route64.socks_listen and http_listen share port {}",
            socks.port()
        ));
    }
    let size = pool.size.max(1) as u16;
    let mut blocks: Vec<(&str, u16, u16)> = vec![
        (
            "WARP SOCKS",
            pool.base_socks,
            pool.base_socks.saturating_add(size.saturating_sub(1)),
        ),
        (
            "WARP HTTP",
            pool.base_http,
            pool.base_http.saturating_add(size.saturating_sub(1)),
        ),
    ];
    if masque_count > 0 {
        let span = (masque_count as u16).saturating_sub(1);
        blocks.push((
            "MASQUE SOCKS",
            pool.masque_base_socks,
            pool.masque_base_socks.saturating_add(span),
        ));
        blocks.push((
            "MASQUE HTTP",
            pool.masque_base_http,
            pool.masque_base_http.saturating_add(span),
        ));
    }
    for (label, port) in [("ROUTE64 SOCKS", socks.port()), ("ROUTE64 HTTP", http.port())] {
        for (name, base, end) in &blocks {
            if *base <= port && port <= *end {
                return Err(format!(
                    "{label} port {port} overlaps the {name} lane block {base}-{end}"
                ));
            }
        }
    }
    Ok(())
}

pub fn listen_overlaps_lane(config: &FileConfig, listen: &str) -> Result<(), String> {
    if resolve_driver(config)? == DriverKind::Mock {
        return Ok(());
    }
    let port = listen
        .parse::<std::net::SocketAddr>()
        .map_err(|err| format!("invalid listen address {listen:?}: {err}"))?
        .port();
    let size = config.pool.size.max(1) as u32;
    let mut blocks = vec![
        ("SOCKS", config.pool.base_socks as u32, size),
        ("HTTP", config.pool.base_http as u32, size),
    ];
    if !config.pool.masque_file.trim().is_empty() {
        let msize = config.pool.masque_size.max(1) as u32;
        blocks.push(("MASQUE SOCKS", config.pool.masque_base_socks as u32, msize));
        blocks.push(("MASQUE HTTP", config.pool.masque_base_http as u32, msize));
    }
    if let Some(route64) = &config.pool.route64 {
        if route64.enabled {
            for (name, addr) in [
                ("ROUTE64 SOCKS", route64.socks_listen.trim()),
                ("ROUTE64 HTTP", route64.http_listen.trim()),
            ] {
                if let Ok(addr) = addr.parse::<std::net::SocketAddr>() {
                    if addr.port() == port {
                        return Err(format!(
                            "listener {listen} collides with the {name} listener {addr}"
                        ));
                    }
                }
            }
        }
    }
    for (name, base, size) in blocks {
        let end = base.saturating_add(size.saturating_sub(1));
        if (base..=end).contains(&(port as u32)) {
            return Err(format!(
                "listener {listen} collides with the {name} lane block {base}-{end}"
            ));
        }
    }
    Ok(())
}

/// Candidate file written by the active MASQUE parser. It sits next to the
/// main fleet YAML (`mihomo-masque-fleet.yaml` -> `.candidates.yaml`) and is
/// hot-loaded as spare profiles; the live file is never rewritten by refresh.
pub fn masque_refresh_path(pool: &PoolConfig, config_dir: Option<&Path>) -> Option<PathBuf> {
    if pool.masque_file.trim().is_empty() {
        return None;
    }
    let path = resolve_path(pool.masque_file.trim(), config_dir);
    Some(path.with_extension("candidates.yaml"))
}

fn resolve_path(value: &str, config_dir: Option<&Path>) -> PathBuf {
    let path = PathBuf::from(value);
    if path.is_absolute() {
        return path;
    }
    match config_dir {
        Some(dir) => dir.join(path),
        None => path,
    }
}

/// Persisted or generated bearer token. An explicit config token or
/// `WROUTER_TOKEN` wins; otherwise `<data-root>/api.token` is reused/created.
pub fn resolve_token(config_token: &str, data_root: &Path) -> Result<String, String> {
    if !config_token.is_empty() {
        return Ok(config_token.to_string());
    }
    if let Ok(token) = std::env::var("WROUTER_TOKEN") {
        let token = token.trim().to_string();
        if !token.is_empty() {
            return Ok(token);
        }
    }
    fs::create_dir_all(data_root)
        .map_err(|err| format!("create data root {}: {err}", data_root.display()))?;
    let token_path = data_root.join("api.token");
    if let Ok(existing) = fs::read_to_string(&token_path) {
        let existing = existing.trim().to_string();
        if !existing.is_empty() {
            return Ok(existing);
        }
    }
    // 32 random bytes as lowercase hex, matching the Go config/contract.
    let token = random_hex(64);
    fs::write(&token_path, format!("{token}\n"))
        .map_err(|err| format!("write {}: {err}", token_path.display()))?;
    Ok(token)
}

/// Client-facing proxy credential. An explicit strong config value or
/// `WROUTER_PROXY_TOKEN` wins; otherwise `<data-root>/proxy.token` is
/// reused/created. Token mode never starts with a weak/missing credential.
pub fn resolve_proxy_token(config_token: &str, data_root: &Path) -> Result<String, String> {
    if config_token.len() >= rr_store::config::MIN_AUTH_TOKEN_LEN {
        return Ok(config_token.to_string());
    }
    if let Ok(token) = std::env::var("WROUTER_PROXY_TOKEN") {
        let token = token.trim().to_string();
        if token.len() >= rr_store::config::MIN_AUTH_TOKEN_LEN {
            return Ok(token);
        }
    }
    fs::create_dir_all(data_root)
        .map_err(|err| format!("create data root {}: {err}", data_root.display()))?;
    let token_path = data_root.join("proxy.token");
    if let Ok(existing) = fs::read_to_string(&token_path) {
        let existing = existing.trim().to_string();
        if existing.len() >= rr_store::config::MIN_AUTH_TOKEN_LEN {
            return Ok(existing);
        }
    }
    let token = random_hex(64);
    fs::write(&token_path, format!("{token}\n"))
        .map_err(|err| format!("write {}: {err}", token_path.display()))?;
    Ok(token)
}

/// Parse `--listen`: a bare port is loopback; `host:port` is used verbatim.
pub fn parse_listen(value: &str) -> Result<String, String> {
    let value = value.trim();
    if value.is_empty() {
        return Err("empty --listen".to_string());
    }
    if value.contains(':') {
        return value
            .parse::<std::net::SocketAddr>()
            .map(|addr| addr.to_string())
            .map_err(|err| format!("invalid listen address {value:?}: {err}"));
    }
    let port: u16 = value
        .parse()
        .map_err(|_| format!("invalid port {value:?}"))?;
    Ok(format!("127.0.0.1:{port}"))
}

fn random_hex(len: usize) -> String {
    use rand::RngCore;
    let mut bytes = vec![0u8; len.div_ceil(2)];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    let mut out = String::with_capacity(len);
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    out.truncate(len);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_test_ports() {
        let cfg = FileConfig::default();
        assert_eq!(cfg.api.port, 18787);
        assert_eq!(cfg.pool.base_socks, 28000);
        assert_eq!(cfg.pool.base_http, 28050);
        assert!(cfg.pool.enabled);
        assert_eq!(cfg.pool.mode, "");
        assert!(cfg.proxy.enabled);
        assert_eq!(cfg.proxy.http_listen, "127.0.0.1:28000");
        assert_eq!(cfg.proxy.socks_listen, "127.0.0.1:28001");
        let proxy = build_proxy(&cfg).unwrap().unwrap();
        assert_eq!(proxy.upstream, UpstreamMode::Direct);
        assert_eq!(resolve_driver(&cfg).unwrap(), DriverKind::Mock);
        assert_eq!(
            resolve_accounts_dir(&cfg, Path::new(".run/wrouter"), None),
            PathBuf::from(".run/wrouter/accounts")
        );
    }

    #[test]
    fn proxy_rejects_live_ports_non_loopback_and_bad_upstream() {
        let mut cfg = FileConfig::default();
        cfg.proxy.http_listen = "127.0.0.1:8787".into();
        assert!(build_proxy(&cfg).is_err());
        cfg.proxy.http_listen = "0.0.0.0:28000".into();
        assert!(build_proxy(&cfg).is_err());
        cfg.proxy.http_listen = "127.0.0.1:28000".into();
        cfg.proxy.upstream = "bogus".into();
        assert!(build_proxy(&cfg).is_err());
        cfg.proxy.upstream = String::new();
        cfg.pool.mode = "static".into();
        cfg.proxy.upstream = "direct".into();
        assert!(build_proxy(&cfg).is_err());
        cfg.proxy.upstream = "socks5".into();
        cfg.proxy.http_listen = "127.0.0.1:28090".into();
        cfg.proxy.socks_listen = "127.0.0.1:28091".into();
        let proxy = build_proxy(&cfg).unwrap().unwrap();
        assert_eq!(proxy.upstream, UpstreamMode::Socks5);
    }

    #[test]
    fn warp_driver_uses_the_lane_block_and_rejects_overlap() {
        let mut cfg = FileConfig {
            driver: "warp".into(),
            ..Default::default()
        };
        cfg.pool.size = 10;
        cfg.pool.base_socks = 28000;
        cfg.pool.base_http = 28020;
        cfg.proxy.enabled = false;
        assert_eq!(resolve_driver(&cfg).unwrap(), DriverKind::Warp);
        let options = build_pool_options(&cfg, None).unwrap();
        assert_eq!(options.size, 10);
        assert!(options.template.is_some());
        cfg.pool.base_http = 28095;
        assert!(build_pool_options(&cfg, None).is_err());
        cfg.pool.base_http = 28000;
        assert!(build_pool_options(&cfg, None).is_err());
    }

    #[test]
    fn yaml_overrides_and_unknown_go_keys_are_ignored() {
        let cfg: FileConfig = serde_yaml::from_str(
            r#"
api:
  port: 18787
  auth_token: tok
proxy:
  socks_addr: "127.0.0.1:1080"
pool:
  enabled: true
  mode: mock
  size: 6
  rotation: per_connection
  socks5_proxies: ["a", "b"]
accounts:
  rotate_mode: manual
"#,
        )
        .unwrap();
        assert_eq!(cfg.api.auth_token, "tok");
        assert_eq!(cfg.pool.size, 6);
        let options = build_pool_options(&cfg, None).unwrap();
        assert_eq!(options.size, 6);
        assert!(options.template.is_some());
    }

    #[test]
    fn go_static_pool_without_mode_infers_static() {
        let mut cfg = FileConfig::default();
        cfg.pool.static_entries = vec!["m1|127.0.0.1:28000|127.0.0.1:28001|".into()];
        assert_eq!(resolve_driver(&cfg).unwrap(), DriverKind::Static);
        let options = build_pool_options(&cfg, None).unwrap();
        assert_eq!(options.size, 1);
    }

    #[test]
    fn static_mode_requires_entries() {
        let mut cfg = FileConfig::default();
        cfg.pool.mode = "static".into();
        let err = build_pool_options(&cfg, None).unwrap_err();
        assert!(err.contains("needs pool.lanes or pool.static"));
    }

    #[test]
    fn static_lanes_keep_egress_and_size() {
        let mut cfg = FileConfig::default();
        cfg.pool.mode = "static".into();
        cfg.pool.lanes = vec![LaneConfig {
            id: "s1".into(),
            socks: "127.0.0.1:28000".into(),
            http: "127.0.0.1:28050".into(),
            public_ip: Some("2a09:bac:1:2::1".into()),
            ..Default::default()
        }];
        let options = build_pool_options(&cfg, None).unwrap();
        assert_eq!(options.size, 1);
        assert!(options.template.is_none());
        assert_eq!(
            options.seeds[0].public_ip.as_deref(),
            Some("2a09:bac:1:2::1")
        );
        assert!(options.seeds[0].managed);
    }

    fn scratch(label: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "rr-wrouter-config-{label}-{}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn transport_paths_combine_file_inline_and_socks_singletons() {
        let dir = scratch("paths");
        fs::write(
            dir.join("paths.txt"),
            "# fleet paths\n\nss://aes-256-gcm:secret@1.2.3.4:8388\ndirect\nsocks5://user:pass@5.6.7.8:1080 # inline\n",
        )
        .unwrap();
        fs::write(
            dir.join("config.yaml"),
            r#"
driver: mock
pool:
  mode: mock
  paths_file: paths.txt
  paths: ["socks5://inline.example:1080"]
  socks5_proxies: ["9.9.9.9:1080"]
  direct_after_path_fails: 3
  path_failure_cooldown_s: 45
"#,
        )
        .unwrap();
        let (config, warnings) = FileConfig::load_with_warnings(&dir.join("config.yaml")).unwrap();
        let paths = build_transport_paths(&config, Some(&dir)).unwrap();
        assert_eq!(paths.len(), 5, "{paths:?}");
        assert!(matches!(paths[0], TransportPath::Ss(_)));
        assert!(paths[1].is_direct());
        assert!(matches!(paths[2], TransportPath::Socks5(_)));
        assert_eq!(paths[3].label(), "socks5://inline.example:1080");
        assert_eq!(paths[4].label(), "socks5://9.9.9.9:1080");
        let policy = build_path_policy(&config);
        assert_eq!(policy.direct_after_path_fails, 3);
        assert_eq!(policy.failure_cooldown, std::time::Duration::from_secs(45));
        assert!(!warnings.iter().any(|w| w.contains("socks5")));
        // Re-listing the same path never duplicates it.
        let mut config = config;
        config.pool.paths.push("direct".into());
        assert_eq!(build_transport_paths(&config, Some(&dir)).unwrap().len(), 5);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn malformed_transport_paths_fail_at_load() {
        let dir = scratch("bad-paths");
        fs::write(dir.join("paths.txt"), "ss://rc4-md5:secret@1.2.3.4:8388\n").unwrap();
        fs::write(dir.join("config.yaml"), "pool:\n  paths_file: paths.txt\n").unwrap();
        let err = FileConfig::load_with_warnings(&dir.join("config.yaml")).unwrap_err();
        assert!(err.contains("unsupported ss cipher"), "{err}");

        fs::write(
            dir.join("config.yaml"),
            "pool:\n  paths: [\"socks5://host-without-port\"]\n",
        )
        .unwrap();
        let err = FileConfig::load_with_warnings(&dir.join("config.yaml")).unwrap_err();
        assert!(err.contains("missing :port"), "{err}");
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn go_socks5_singletons_are_no_longer_ignored() {
        let dir = scratch("go-socks");
        let path = dir.join("config.yaml");
        fs::write(
            &path,
            r#"
data_dir: ./data
pool:
  enabled: true
  socks5_proxy: "127.0.0.1:1080"
  socks5_proxies: ["socks5://10.0.0.1:1080"]
"#,
        )
        .unwrap();
        let (config, warnings) = FileConfig::load_with_warnings(&path).unwrap();
        assert_eq!(config.pool.size, 5);
        let paths = build_transport_paths(&config, Some(&dir)).unwrap();
        assert_eq!(paths.len(), 2);
        assert_eq!(paths[0].label(), "socks5://127.0.0.1:1080");
        assert_eq!(paths[1].label(), "socks5://10.0.0.1:1080");
        assert!(
            !warnings
                .iter()
                .any(|warning| warning.contains("socks5_proxy")),
            "{warnings:?}"
        );
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn native_config_with_a_socks5_singleton_is_not_mistaken_for_go() {
        let dir = scratch("native-socks");
        let path = dir.join("config.yaml");
        fs::write(
            &path,
            r#"
driver: mock
pool:
  mode: mock
  socks5_proxy: "127.0.0.1:1080"
"#,
        )
        .unwrap();
        let (config, _warnings) = FileConfig::load_with_warnings(&path).unwrap();
        assert!(!config.go_config);
        assert_eq!(resolve_driver(&config).unwrap(), DriverKind::Mock);
        let paths = build_transport_paths(&config, Some(&dir)).unwrap();
        assert_eq!(paths.len(), 1);
        assert_eq!(paths[0].label(), "socks5://127.0.0.1:1080");
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn go_config_maps_proxy_pool_accounts_and_server_fields() {
        let dir = scratch("go");
        let path = dir.join("config.yaml");
        let token = "0123456789abcdef0123456789abcdef";
        fs::write(
            &path,
            format!(
                r#"
api:
  host: 127.0.0.1
  port: 18787
  auth_token: "{token}"
proxy:
  socks_addr: "127.0.0.1:28800"
  http_addr: "127.0.0.1:28801"
  auth_mode: token
  auth_token: "{token}"
  max_conns: 128
pool:
  enabled: true
  size: 2
  base_socks: 28900
  rotation: sticky_slot
  rotation_ttl_s: 300
  static: ["s1|127.0.0.1:28100|127.0.0.1:28101|NL"]
  countries: ["NL"]
server:
  scan_timeout_ms: 12345
  scan_max_rtt_ms: 640
accounts:
  rotate_mode: interval
  rotate_interval_s: 120
data_dir: ./data
"#
            ),
        )
        .unwrap();
        let (mut config, warnings) = FileConfig::load_with_warnings(&path).unwrap();
        assert!(config.go_config);
        assert_eq!(config.api.port, 18787);
        assert_eq!(config.proxy.socks_listen, "127.0.0.1:28800");
        assert_eq!(config.proxy.http_listen, "127.0.0.1:28801");
        assert_eq!(config.proxy.auth_mode, "token");
        assert_eq!(config.proxy.max_conns, 128);
        assert_eq!(resolve_driver(&config).unwrap(), DriverKind::Warp);
        assert_eq!(config.pool.size, 2);
        assert_eq!(config.pool.base_socks, 28900);
        assert_eq!(config.pool.base_http, 29400);
        assert_eq!(config.pool.rotation, "sticky_slot");
        assert_eq!(config.pool.static_entries.len(), 1);
        assert_eq!(config.server.scan_timeout_ms, 12345);
        assert_eq!(config.server.scan_max_rtt_ms, 640);
        assert_eq!(config.accounts.rotate_mode, "interval");
        assert_eq!(config.accounts.rotate_interval_s, 120);
        assert!(warnings.iter().any(|w| w.contains("data_dir")));
        assert!(warnings.iter().any(|w| w.contains("pool.countries")));

        let proxy = build_proxy(&config).unwrap().unwrap();
        assert_eq!(proxy.config.auth_mode, "token");
        assert_eq!(proxy.config.auth_token, token);
        assert_eq!(proxy.config.max_conns, 128);
        assert_eq!(proxy.upstream, UpstreamMode::Http);

        config.allow_live_ports = true;
        let options = build_pool_options(&config, Some(&dir)).unwrap();
        assert_eq!(options.size, 2);
        assert!(options.template.is_some());
        assert_eq!(options.seeds.len(), 1);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn native_config_keys_win_and_unknown_keys_warn() {
        let dir = scratch("native");
        let path = dir.join("config.yaml");
        fs::write(
            &path,
            r#"
driver: static
proxy:
  http_listen: "127.0.0.1:28090"
  socks_listen: "127.0.0.1:28091"
  socks_addr: "127.0.0.1:1080"
  http_addr: "127.0.0.1:8118"
pool:
  mode: static
  size: 1
  static_file: lanes.txt
  mystery: true
  lanes:
    - id: s1
      socks: "127.0.0.1:28100"
      http: "127.0.0.1:28101"
      public_ip: "203.0.113.7"
"#,
        )
        .unwrap();
        fs::write(dir.join("lanes.txt"), "").unwrap();
        let (config, warnings) = FileConfig::load_with_warnings(&path).unwrap();
        assert_eq!(config.proxy.http_listen, "127.0.0.1:28090");
        assert_eq!(config.proxy.socks_listen, "127.0.0.1:28091");
        assert_eq!(resolve_driver(&config).unwrap(), DriverKind::Static);
        assert!(warnings.iter().any(|w| w.contains("pool.mystery")));
        let options = build_pool_options(&config, Some(&dir)).unwrap();
        assert_eq!(options.size, 1);
        assert_eq!(options.seeds.len(), 1);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn child_supervision_and_replacement_defaults_are_mapped() {
        let dir = scratch("child");
        let path = dir.join("config.yaml");
        fs::write(
            &path,
            r#"
driver: static
pool:
  size: 1
  replacement_slots: 3
  replacement_drain_s: 45
  static:
    - "m1|127.0.0.1:28100|127.0.0.1:28101|"
  child:
    name: fleet
    command: ./mock-child.exe
    args: ["--port", "21100"]
    env:
      FLEET_MODE: static
    log: fleet-child.log
    restart_backoff_ms: 25
    max_backoff_ms: 75
    max_restarts: 4
    stable_after_ms: 250
    stop_timeout_ms: 500
"#,
        )
        .unwrap();
        let (config, warnings) = FileConfig::load_with_warnings(&path).unwrap();
        assert!(
            !warnings.iter().any(|w| w.contains("pool.child")),
            "{warnings:?}"
        );
        let options = build_pool_options(&config, Some(&dir)).unwrap();
        assert_eq!(options.replacement_slots, 3);
        assert_eq!(options.replacement_drain_s, 45);
        let child = options.child.expect("child spec");
        assert_eq!(child.name, "fleet");
        assert_eq!(
            child.command,
            dir.join("mock-child.exe").display().to_string()
        );
        assert_eq!(child.args, vec!["--port".to_string(), "21100".to_string()]);
        assert_eq!(
            child.env.get("FLEET_MODE").map(String::as_str),
            Some("static")
        );
        assert_eq!(child.log, "fleet-child.log");
        assert_eq!(child.restart_backoff_ms, 25);
        assert_eq!(child.max_backoff_ms, 75);
        assert_eq!(child.max_restarts, 4);
        assert_eq!(child.stable_after_ms, 250);
        assert_eq!(child.stop_timeout_ms, 500);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn child_defaults_are_off_and_replacement_bounds_match_manager_defaults() {
        let cfg = FileConfig::default();
        let options = build_pool_options(&cfg, None).unwrap();
        assert!(options.child.is_none());
        assert_eq!(options.replacement_slots, 8);
        assert_eq!(options.replacement_drain_s, 120);
    }

    #[test]
    fn native_shared_pool_keys_are_not_rewritten_by_go_defaults() {
        let dir = scratch("native-shared");
        let path = dir.join("config.yaml");
        fs::write(
            &path,
            r#"
driver: mock
pool:
  enabled: true
  size: 2
  mode: mock
  base_socks: 28070
  base_http: 28080
accounts:
  rotate_mode: auto
  rotate_interval_s: 1
server:
  scan_max_rtt_ms: 700
"#,
        )
        .unwrap();
        let (config, warnings) = FileConfig::load_with_warnings(&path).unwrap();
        assert!(!config.go_config);
        assert_eq!(config.accounts.rotate_mode, "auto");
        assert_eq!(config.accounts.rotate_interval_s, 1);
        assert_eq!(config.server.scan_max_rtt_ms, 700);
        assert_eq!(config.proxy.auth_mode, "loopback");
        assert!(!warnings.iter().any(|w| w.contains("base_http")));
        assert_eq!(config.pool.base_socks, 28070);
        assert_eq!(config.pool.base_http, 28080);
        let options = build_pool_options(&config, Some(&dir)).unwrap();
        let template = options.template.unwrap();
        assert_eq!(template.base_socks, 28070);
        assert_eq!(template.base_http, 28080);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn proxy_auth_validation_matches_go_rules() {
        let mut cfg = FileConfig::default();
        cfg.proxy.auth_mode = "token".into();
        cfg.proxy.auth_token = "short".into();
        assert!(build_proxy(&cfg).is_err());
        cfg.proxy.auth_token = "0123456789abcdef0123456789abcdef".into();
        assert!(build_proxy(&cfg).is_ok());
        cfg.proxy.auth_mode = "loopback".into();
        cfg.proxy.allow_lan = true;
        let err = build_proxy(&cfg).unwrap_err();
        assert!(err.contains("open proxy"), "{err}");
        cfg.proxy.auth_mode = "bogus".into();
        assert!(build_proxy(&cfg).is_err());
        cfg.proxy.auth_mode = "token".into();
        cfg.proxy.auth_token = String::new();
        cfg.allow_live_ports = true;
        cfg.proxy.http_listen = "127.0.0.1:8787".into();
        // token validation fires before port validation order-independent
        assert!(build_proxy(&cfg).is_err());
    }

    #[test]
    fn listen_forms() {
        assert_eq!(parse_listen("18787").unwrap(), "127.0.0.1:18787");
        assert_eq!(parse_listen("127.0.0.1:19000").unwrap(), "127.0.0.1:19000");
        assert!(parse_listen("nope").is_err());
    }

    #[test]
    fn route64_addresses_walk_the_56_low_byte_and_keep_suffix() {
        let addrs = route64_addresses("2a11:6c7:1105:da00::/56", "::2").unwrap();
        assert_eq!(addrs.len(), 256);
        assert_eq!(addrs[0].to_string(), "2a11:6c7:1105:da00::2");
        assert_eq!(addrs[1].to_string(), "2a11:6c7:1105:da01::2");
        assert_eq!(addrs[0x10].to_string(), "2a11:6c7:1105:da10::2");
        assert_eq!(addrs[255].to_string(), "2a11:6c7:1105:daff::2");
        // Prefix without the slash form works too.
        assert_eq!(
            route64_addresses("2a11:6c7:1105:da00::", "::2").unwrap(),
            addrs
        );
        // Suffix may set any low-64-bit hextets.
        let alt = route64_addresses("2a11:6c7:1105:da00::/56", "0:0:0:0:1:2:3:4").unwrap();
        assert_eq!(alt[0].to_string(), "2a11:6c7:1105:da00:1:2:3:4");
    }

    #[test]
    fn route64_addresses_reject_bad_prefix_and_suffix() {
        assert!(route64_addresses("", "::2").is_err());
        assert!(route64_addresses("2a11:6c7:1105:da00::/48", "::2").is_err());
        assert!(route64_addresses("2a11:6c7:1105:da01::/56", "::2").is_err());
        assert!(route64_addresses("2a11:6c7:1105:da00::1/56", "::2").is_err());
        assert!(route64_addresses("2a11:6c7:1105:da00::/56", "2001:db8::2").is_err());
        assert!(route64_addresses("2a11:6c7:1105:da00::/56", "nope").is_err());
    }

    #[test]
    fn route64_config_section_parses_defaults_and_validates() {
        let dir = scratch("route64");
        let path = dir.join("config.yaml");
        fs::write(
            &path,
            r#"
driver: warp
proxy:
  enabled: false
pool:
  mode: warp
  size: 2
  base_socks: 28010
  base_http: 28060
  static:
    - "r64|127.0.0.1:12853|127.0.0.1:12854|DE"
  route64:
    enabled: true
    endpoint: "118.91.186.167:20173"
    private_key: "priv"
    public_key: "pub"
    prefix: "2a11:6c7:1105:da00::/56"
"#,
        )
        .unwrap();
        let (mut config, warnings) = FileConfig::load_with_warnings(&path).unwrap();
        let route64 = config.pool.route64.as_ref().expect("route64 section");
        assert!(route64.enabled);
        assert_eq!(route64.socks_listen, "127.0.0.1:12853");
        assert_eq!(route64.http_listen, "127.0.0.1:12854");
        assert_eq!(route64.suffix, "::2");
        assert_eq!(route64.mtu, 1280);
        assert_eq!(route64.keepalive_s, Some(25));
        assert_eq!(route64.max_connections, 256);
        assert!(
            !warnings.iter().any(|w| w.contains("route64")),
            "{warnings:?}"
        );
        let (_cfg, addrs) = route64_config(&config.pool).unwrap().unwrap();
        assert_eq!(addrs.len(), 256);
        assert_eq!(addrs[0].to_string(), "2a11:6c7:1105:da00::2");
        // Static lane pointing at the route64 fronts stays a normal static
        // seed; no managed route64 lane is fabricated.
        config.allow_live_ports = true;
        let options = build_pool_options(&config, Some(&dir)).unwrap();
        assert!(!options
            .extra_managed_seeds
            .iter()
            .any(|seed| seed.id.starts_with("route64-")));

        // Missing key/endpoint and colliding listeners are rejected.
        let mut bad = config.clone();
        bad.pool.route64.as_mut().unwrap().endpoint.clear();
        assert!(route64_config(&bad.pool).is_err());
        let mut bad = config.clone();
        bad.pool.route64.as_mut().unwrap().socks_listen = "127.0.0.1:28010".into();
        assert!(build_pool_options(&bad, Some(&dir)).is_err());
        let mut bad = config.clone();
        bad.pool.route64.as_mut().unwrap().mtu = 100;
        assert!(route64_config(&bad.pool).is_err());
        let mut bad = config.clone();
        bad.pool.route64.as_mut().unwrap().http_listen = bad
            .pool
            .route64
            .as_ref()
            .unwrap()
            .socks_listen
            .clone();
        assert!(route64_config(&bad.pool).is_err());
        // Disabled section is ignored, even if incomplete.
        let mut off = config.clone();
        let cfg = off.pool.route64.as_mut().unwrap();
        cfg.enabled = false;
        cfg.prefix.clear();
        assert!(route64_config(&off.pool).unwrap().is_none());
        let _ = fs::remove_dir_all(dir);
    }
}
