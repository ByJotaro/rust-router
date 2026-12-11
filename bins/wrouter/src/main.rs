//! wrouter: WARP egress pool daemon (Rust port, milestone 1).
//!
//! Serves the Go-compatible pool API on loopback with bearer auth. Three
//! drivers share the same pool/API: `mock` synthetic lanes, `static`
//! externally managed fronts, and `warp` in-process WARP tunnels from
//! `rr-warp` (no child processes).

mod config;
mod warp_driver;

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use rr_pool::driver::{LaneDriver, MockDriver, StaticDriver};
use rr_pool::{
    Control, DirectConnector, LaneConnector, PoolManager, ProxyFront, UpstreamConnector,
    UpstreamMode,
};
use rr_warp::list_accounts;
use tracing_subscriber::EnvFilter;

use crate::config::{
    build_pool_options, build_proxy, ensure_loopback, ensure_test_port, listen_overlaps_lane,
    parse_listen, resolve_accounts_dir, resolve_driver, resolve_token, DriverKind, FileConfig,
    ProxySettings,
};
use crate::warp_driver::WarpPoolDriver;

#[derive(Debug, Parser)]
#[command(name = "wrouter", version, about = "WARP egress pool control daemon")]
struct Cli {
    /// YAML config (Go config.yaml subset: api, pool)
    #[arg(long)]
    config: Option<PathBuf>,
    /// Listen address; a bare port means 127.0.0.1:<port> [default: 127.0.0.1:18787]
    #[arg(long)]
    listen: Option<String>,
    /// Data root for the bearer token and future state
    #[arg(long, default_value = ".run/wrouter")]
    data_root: PathBuf,
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_target(false)
        .init();

    let cli = Cli::parse();
    let (file_config, config_dir) = match &cli.config {
        Some(path) => match FileConfig::load(path) {
            Ok(config) => (config, path.parent().map(|parent| parent.to_path_buf())),
            Err(err) => {
                eprintln!("wrouter: {err}");
                return ExitCode::from(2);
            }
        },
        None => (FileConfig::default(), None),
    };

    if let Err(err) = std::fs::create_dir_all(&cli.data_root) {
        eprintln!(
            "wrouter: create data root {}: {err}",
            cli.data_root.display()
        );
        return ExitCode::from(2);
    }

    let listen = match resolve_listen(&cli, &file_config) {
        Ok(listen) => listen,
        Err(err) => {
            eprintln!("wrouter: {err}");
            return ExitCode::from(2);
        }
    };
    if let Err(err) = ensure_test_port(&listen) {
        eprintln!("wrouter: {err}");
        return ExitCode::from(2);
    }
    if let Err(err) = ensure_loopback(&listen, file_config.api.allow_lan) {
        eprintln!("wrouter: {err}");
        return ExitCode::from(2);
    }
    let driver_kind = match resolve_driver(&file_config) {
        Ok(kind) => kind,
        Err(err) => {
            eprintln!("wrouter: {err}");
            return ExitCode::from(2);
        }
    };
    if let Err(err) = listen_overlaps_lane(&file_config, &listen) {
        eprintln!("wrouter: {err}");
        return ExitCode::from(2);
    }

    let mut options = match build_pool_options(&file_config, config_dir.as_deref()) {
        Ok(options) => options,
        Err(err) => {
            eprintln!("wrouter: {err}");
            return ExitCode::from(2);
        }
    };
    // `pool/stats.api` mirrors the Go shape: the URL clients used to reach
    // this control API.
    options.api_url = Some(format!("http://{listen}"));
    let proxy_settings = match build_proxy(&file_config) {
        Ok(settings) => settings,
        Err(err) => {
            eprintln!("wrouter: {err}");
            return ExitCode::from(2);
        }
    };
    if let Some(settings) = &proxy_settings {
        let api_addr: std::net::SocketAddr = match listen.parse() {
            Ok(addr) => addr,
            Err(err) => {
                eprintln!("wrouter: invalid API listen {listen:?}: {err}");
                return ExitCode::from(2);
            }
        };
        let http_addr: std::net::SocketAddr = match settings.config.http_listen.parse() {
            Ok(addr) => addr,
            Err(err) => {
                eprintln!(
                    "wrouter: invalid proxy HTTP listen {:?}: {err}",
                    settings.config.http_listen
                );
                return ExitCode::from(2);
            }
        };
        let socks_addr: std::net::SocketAddr = match settings.config.socks_listen.parse() {
            Ok(addr) => addr,
            Err(err) => {
                eprintln!(
                    "wrouter: invalid proxy SOCKS listen {:?}: {err}",
                    settings.config.socks_listen
                );
                return ExitCode::from(2);
            }
        };
        if api_addr == http_addr || api_addr == socks_addr {
            eprintln!("wrouter: API and proxy listeners must be distinct");
            return ExitCode::from(2);
        }
    }
    let driver: Arc<dyn LaneDriver> = match driver_kind {
        DriverKind::Mock => Arc::new(MockDriver::new()),
        DriverKind::Static => Arc::new(StaticDriver::new()),
        DriverKind::Warp => {
            let accounts =
                resolve_accounts_dir(&file_config, &cli.data_root, config_dir.as_deref());
            match list_accounts(&accounts) {
                Ok(found) if found.is_empty() => {
                    eprintln!(
                        "wrouter: driver=warp has no complete accounts under {}",
                        accounts.display()
                    );
                    return ExitCode::from(2);
                }
                Ok(found) => {
                    tracing::info!(
                        accounts = found.len(),
                        dir = %accounts.display(),
                        "warp driver: shared account pool"
                    );
                }
                Err(err) => {
                    eprintln!("wrouter: read accounts_dir {}: {err}", accounts.display());
                    return ExitCode::from(2);
                }
            }
            match WarpPoolDriver::new(accounts) {
                Ok(driver) => Arc::new(driver),
                Err(err) => {
                    eprintln!("wrouter: warp driver: {err}");
                    return ExitCode::from(2);
                }
            }
        }
    };

    let token = match resolve_token(&file_config.api.auth_token, &cli.data_root) {
        Ok(token) => token,
        Err(err) => {
            eprintln!("wrouter: {err}");
            return ExitCode::from(2);
        }
    };
    let env_token = std::env::var("WROUTER_TOKEN")
        .ok()
        .filter(|token| !token.trim().is_empty());
    let token_source = if !file_config.api.auth_token.is_empty() {
        "config".to_string()
    } else if env_token.is_some() {
        "env".to_string()
    } else {
        cli.data_root.join("api.token").display().to_string()
    };

    let control = Arc::new(Control::new());
    let manager = PoolManager::new(options, driver);
    let lanes = manager.start();
    control.record_activity(
        "pool.start",
        format!("driver={} lanes={lanes}", manager.driver_name()),
        true,
        "",
    );
    control.log_line(format!(
        "wrouter {} started driver={} lanes={lanes}",
        env!("CARGO_PKG_VERSION"),
        manager.driver_name()
    ));

    let mut metrics = None;
    let mut _front = None;
    if let Some(settings) = proxy_settings {
        let ProxySettings {
            config: front_config,
            upstream,
        } = settings;
        let timeout = front_config.connect_timeout;
        let connector: Arc<dyn LaneConnector> = match upstream {
            UpstreamMode::Direct => Arc::new(DirectConnector::new(timeout)),
            mode => Arc::new(UpstreamConnector::new(mode, timeout)),
        };
        match ProxyFront::start(manager.clone(), connector, front_config).await {
            Ok(front) => {
                control.log_line(format!(
                    "proxy fronts up: http={} socks={} upstream={upstream:?}",
                    front.http_addr(),
                    front.socks_addr()
                ));
                control.record_activity(
                    "proxy.start",
                    format!(
                        "http={} socks={} upstream={upstream:?}",
                        front.http_addr(),
                        front.socks_addr()
                    ),
                    true,
                    "",
                );
                metrics = Some(front.metrics());
                _front = Some(front);
            }
            Err(err) => {
                eprintln!("wrouter: proxy front start: {err}");
                return ExitCode::from(2);
            }
        }
    }

    let health_ms = file_config.pool.health_interval_ms.max(100);
    let health_manager = manager.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(health_ms));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            health_manager.health_tick();
        }
    });
    // Go samples pool transitions once a second, independently of the probe
    // cadence; the v2 event long-poll expects that resolution.
    let events_manager = manager.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            events_manager.sample_events();
        }
    });

    let app = rr_pool::api::router_with(manager.clone(), token, control.clone(), metrics);
    let listener = match tokio::net::TcpListener::bind(&listen).await {
        Ok(listener) => listener,
        Err(err) => {
            eprintln!("wrouter: bind {listen}: {err}");
            return ExitCode::from(2);
        }
    };
    tracing::info!(
        listen = %listen,
        driver = manager.driver_name(),
        lanes,
        enabled = manager.enabled(),
        token_source = %token_source,
        "wrouter listening"
    );

    if let Err(err) = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
    {
        eprintln!("wrouter: serve: {err}");
        return ExitCode::from(1);
    }
    ExitCode::SUCCESS
}

fn resolve_listen(cli: &Cli, config: &FileConfig) -> Result<String, String> {
    if let Some(listen) = &cli.listen {
        return parse_listen(listen);
    }
    if cli.config.is_some() {
        let host = if config.api.host.is_empty() {
            "127.0.0.1"
        } else {
            &config.api.host
        };
        return parse_listen(&format!("{}:{}", host, config.api.port));
    }
    parse_listen("18787")
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use crate::config::{ensure_loopback, ensure_test_port};

    #[test]
    fn live_ports_are_refused() {
        for port in [8787, 9001, 8750, 8769, 8250, 8269, 17890, 1080, 8118] {
            assert!(
                ensure_test_port(&format!("127.0.0.1:{port}")).is_err(),
                "{port}"
            );
        }
        assert!(ensure_test_port("127.0.0.1:18787").is_ok());
    }

    #[test]
    fn non_loopback_needs_explicit_opt_in() {
        assert!(ensure_loopback("127.0.0.1:18787", false).is_ok());
        assert!(ensure_loopback("[::1]:18787", false).is_ok());
        assert!(ensure_loopback("0.0.0.0:18787", false).is_err());
        assert!(ensure_loopback("192.168.1.5:18787", false).is_err());
        assert!(ensure_loopback("0.0.0.0:18787", true).is_ok());
    }
}
