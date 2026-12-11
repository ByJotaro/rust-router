//! wrouter configuration and pool-option construction.
//!
//! The file is a subset of the Go `config.yaml` (`api`, `pool`) plus the
//! explicit lane list needed by the first milestone. Unknown Go keys are
//! ignored, so an existing config can be pointed at while we port fields.

use std::fs;
use std::path::{Path, PathBuf};

use rr_pool::lane::LaneSeed;
use rr_pool::{LaneTemplate, PoolOptions, ProxyFrontConfig, UpstreamMode};
use serde::Deserialize;

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct FileConfig {
    pub api: ApiConfig,
    pub pool: PoolConfig,
    pub proxy: ProxyConfig,
    /// Lane provider: `mock` | `static` | `warp`. Empty falls back to
    /// `pool.mode` (kept for the existing configs).
    pub driver: String,
    /// WARP identity directories for `driver: warp`. Empty means
    /// `<data-root>/accounts`; a relative path is resolved against the
    /// config file's directory.
    pub accounts_dir: String,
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
    pub auth_token: String,
    /// Explicit opt-in for a non-loopback control listener (contract 0.1).
    pub allow_lan: bool,
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 18787,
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
    /// Explicit lane definitions with known egress (static fronts or a
    /// pinned mock stand).
    pub lanes: Vec<LaneConfig>,
    pub health_interval_ms: u64,
    pub rotate_stagger_ms: u64,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            mode: "mock".to_string(),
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
            lanes: Vec::new(),
            health_interval_ms: 5000,
            rotate_stagger_ms: 0,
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
    /// (mock -> direct, static -> http).
    pub upstream: String,
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            http_listen: "127.0.0.1:28000".to_string(),
            socks_listen: "127.0.0.1:28001".to_string(),
            connect_timeout_ms: 15_000,
            upstream: String::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ProxySettings {
    pub config: ProxyFrontConfig,
    pub upstream: UpstreamMode,
}

/// Validate and translate the proxy front section. Loopback is enforced
/// unless `api.allow_lan: true`; live ports are always refused.
pub fn build_proxy(config: &FileConfig) -> Result<Option<ProxySettings>, String> {
    if !config.proxy.enabled {
        return Ok(None);
    }
    let http = parse_listen(&config.proxy.http_listen)?;
    let socks = parse_listen(&config.proxy.socks_listen)?;
    ensure_test_port(&http)?;
    ensure_test_port(&socks)?;
    ensure_loopback(&http, config.api.allow_lan)?;
    ensure_loopback(&socks, config.api.allow_lan)?;
    if http == socks {
        return Err(format!(
            "proxy HTTP and SOCKS listeners are identical: {http}"
        ));
    }
    listen_overlaps_lane(config, &http)?;
    listen_overlaps_lane(config, &socks)?;
    let timeout_ms = if config.proxy.connect_timeout_ms == 0 {
        15_000
    } else {
        config.proxy.connect_timeout_ms.clamp(100, 120_000)
    };
    let upstream = match config.proxy.upstream.to_ascii_lowercase().as_str() {
        "" if config.pool.mode.eq_ignore_ascii_case("mock") => UpstreamMode::Direct,
        "" => UpstreamMode::Http,
        "direct" if config.pool.mode.eq_ignore_ascii_case("static") => {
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
        },
        upstream,
    }))
}

/// The live stack ports are off-limits to this test build (docs/PORTS.md).
pub fn ensure_test_port(listen: &str) -> Result<(), String> {
    let port = listen
        .parse::<std::net::SocketAddr>()
        .map_err(|err| format!("invalid listen address {listen:?}: {err}"))?
        .port();
    let forbidden = matches!(port, 9001 | 8787 | 17890 | 1080 | 8118)
        || (8750..=8769).contains(&port)
        || (8250..=8269).contains(&port);
    if forbidden {
        return Err(format!(
            "refusing live port {port}; this build serves the test port block"
        ));
    }
    Ok(())
}

/// The control/proxy listeners are loopback-only unless `api.allow_lan`.
pub fn ensure_loopback(listen: &str, allow_lan: bool) -> Result<(), String> {
    let addr = listen
        .parse::<std::net::SocketAddr>()
        .map_err(|err| format!("invalid listen address {listen:?}: {err}"))?;
    if !addr.ip().is_loopback() && !allow_lan {
        return Err(format!(
            "refusing non-loopback bind {listen}; set api.allow_lan: true to opt in"
        ));
    }
    Ok(())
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
    pub fn load(path: &Path) -> Result<Self, String> {
        let body = fs::read_to_string(path)
            .map_err(|err| format!("read config {}: {err}", path.display()))?;
        serde_yaml::from_str(&body).map_err(|err| format!("parse config {}: {err}", path.display()))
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
        if !pool.lanes.is_empty() || !pool.static_entries.is_empty() || !pool.static_file.is_empty()
        {
            return Err(
                "driver=warp builds lanes from pool.base_socks/base_http; remove pool.lanes/static entries"
                    .to_string(),
            );
        }
        validate_warp_lane_ports(pool)?;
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
        seeds.extend(rr_pool::parse_static_entries(&static_entries));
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
        template,
        api_url: None,
        rotate_stagger_ms: pool.rotate_stagger_ms,
    })
}

fn validate_warp_lane_ports(pool: &PoolConfig) -> Result<(), String> {
    if pool.size == 0 || pool.size > 100 {
        return Err(format!(
            "driver=warp pool.size must be 1..=100 (got {})",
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
        if base < 28000 || end > 28099 {
            return Err(format!(
                "driver=warp pool.{name} range {base}-{end} must stay inside the test lane block 28000-28099"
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

pub fn listen_overlaps_lane(config: &FileConfig, listen: &str) -> Result<(), String> {
    if resolve_driver(config)? == DriverKind::Mock {
        return Ok(());
    }
    let port = listen
        .parse::<std::net::SocketAddr>()
        .map_err(|err| format!("invalid listen address {listen:?}: {err}"))?
        .port();
    let size = config.pool.size.max(1) as u32;
    for (name, base) in [
        ("SOCKS", config.pool.base_socks),
        ("HTTP", config.pool.base_http),
    ] {
        let base = base as u32;
        let end = base.saturating_add(size - 1);
        if (base..=end).contains(&(port as u32)) {
            return Err(format!(
                "listener {listen} collides with the {name} lane block {base}-{end}"
            ));
        }
    }
    Ok(())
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

fn random_hex(len: usize) -> String {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    use std::time::{SystemTime, UNIX_EPOCH};

    let mut out = String::with_capacity(len + 16);
    while out.len() < len {
        let mut hasher = RandomState::new().build_hasher();
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        hasher.write_u128(nanos);
        hasher.write_u32(std::process::id());
        out.push_str(&format!("{:016x}", hasher.finish()));
    }
    out.truncate(len);
    out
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
        .map_err(|err| format!("invalid listen port {value:?}: {err}"))?;
    Ok(format!("127.0.0.1:{port}"))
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
        assert_eq!(cfg.pool.mode, "mock");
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

    #[test]
    fn listen_forms() {
        assert_eq!(parse_listen("18787").unwrap(), "127.0.0.1:18787");
        assert_eq!(parse_listen("127.0.0.1:19000").unwrap(), "127.0.0.1:19000");
        assert!(parse_listen("nope").is_err());
    }
}
