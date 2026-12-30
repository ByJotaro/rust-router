//! wrouter: WARP egress pool daemon (Rust port, milestone 1).
//!
//! Serves the Go-compatible pool API on loopback with bearer auth. Three
//! drivers share the same pool/API: `mock` synthetic lanes, `static`
//! externally managed fronts, and `warp` in-process WARP tunnels from
//! `rr-warp` (no child processes).

mod accounts;
mod config;
mod control_store;
mod hybrid_driver;
mod masque_driver;
mod scanner;
mod warp_driver;

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use rr_pool::api::{AccountRegistry, ServerScanner, Services};
use rr_pool::driver::{LaneDriver, MockDriver, StaticDriver};
use rr_pool::{
    Control, DirectConnector, LaneConnector, PoolErrorKind, PoolManager, ProxyFront,
    UpstreamConnector, UpstreamMode,
};
use rr_warp::list_accounts;
use tracing_subscriber::EnvFilter;

use crate::accounts::WarpAccountRegistry;
use crate::config::{
    build_path_policy, build_pool_options, build_proxy, build_transport_paths, ensure_loopback,
    ensure_test_port, listen_overlaps_lane, live_ports_opt_in, load_masque_accounts,
    load_masque_fleet, masque_refresh_path, parse_listen, resolve_accounts_dir, resolve_driver,
    resolve_proxy_token, resolve_token, DriverKind, FileConfig, ProxySettings,
};
use crate::hybrid_driver::HybridDriver;
use crate::masque_driver::MasqueDriver;
use crate::scanner::{EndpointScanner, WarpEndpointProbe};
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
    /// Explicit opt-in for the live stack port block (8787/1080/8118/8120…).
    /// The same opt-in is available as WROUTER_ALLOW_LIVE_PORTS=1.
    #[arg(long)]
    allow_live_ports: bool,
    /// Print the normalized effective config and exit (parity judge).
    #[arg(long)]
    dump_config: bool,
    /// Run the native warp panel inside this same process (one process for the
    /// warp module: daemon + GUI + native MASQUE/WARP data plane).
    #[arg(long)]
    gui: bool,
}

struct WarpGuiReady {
    api_url: String,
    token: String,
}

fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,boringtun=error")),
        )
        .with_target(false)
        .with_writer(std::io::stderr)
        // tracing-subscriber prints a fallback via eprintln! when the writer
        // fails, and std's eprintln! panics if stderr itself cannot be written
        // (measured: a full disk killed the pool health thread and left lanes
        // Starting forever). Drop unwritable log lines instead of unwinding.
        .log_internal_errors(false)
        .init();

    let cli = Cli::parse();
    if !cli.gui || cli.dump_config {
        let rt = match tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
        {
            Ok(rt) => rt,
            Err(err) => {
                eprintln!("wrouter: runtime: {err}");
                return ExitCode::from(1);
            }
        };
        return rt.block_on(run_backend(cli, None, None));
    }
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let handle = match std::thread::Builder::new()
        .name("wrouter-backend".into())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(err) => {
                    eprintln!("wrouter: runtime: {err}");
                    return ExitCode::from(1);
                }
            };
            rt.block_on(run_backend(cli, Some(ready_tx), Some(shutdown_rx)))
        }) {
        Ok(handle) => handle,
        Err(err) => {
            eprintln!("wrouter: spawn backend thread: {err}");
            return ExitCode::from(1);
        }
    };
    let ready = match ready_rx.recv_timeout(Duration::from_secs(30)) {
        Ok(ready) => ready,
        Err(err) => {
            let _ = shutdown_tx.send(());
            let code = handle.join().unwrap_or(ExitCode::from(1));
            eprintln!("wrouter: backend did not become ready for the GUI: {err}");
            return if code == ExitCode::SUCCESS {
                ExitCode::from(1)
            } else {
                code
            };
        }
    };
    let app = rr_wui::WarpApp::new(ready.api_url, ready.token);
    let gui_result = rr_wui::run_native(app, (1180.0, 780.0));
    if let Err(err) = gui_result {
        // A renderer/window failure must not kill the pool daemon: keep the
        // backend alive headless and report the GUI error on stderr.
        eprintln!("wrouter: embedded panel failed ({err}); continuing headless");
        let _keep_shutdown = shutdown_tx;
        return handle.join().unwrap_or(ExitCode::from(1));
    }
    let _ = shutdown_tx.send(());
    handle.join().unwrap_or(ExitCode::from(1))
}

async fn run_backend(
    cli: Cli,
    ready: Option<std::sync::mpsc::Sender<WarpGuiReady>>,
    shutdown: Option<tokio::sync::oneshot::Receiver<()>>,
) -> ExitCode {
    let (mut file_config, config_dir, warnings) = match &cli.config {
        Some(path) => match FileConfig::load_with_warnings(path) {
            Ok((config, warnings)) => (
                config,
                path.parent().map(|parent| parent.to_path_buf()),
                warnings,
            ),
            Err(err) => {
                eprintln!("wrouter: {err}");
                return ExitCode::from(2);
            }
        },
        None => (FileConfig::default(), None, Vec::new()),
    };
    file_config.allow_live_ports = live_ports_opt_in(cli.allow_live_ports);
    for warning in &warnings {
        tracing::warn!("{warning}");
    }
    if cli.dump_config {
        let driver = resolve_driver(&file_config).map(|kind| format!("{kind:?}"));
        let mut static_count = file_config.pool.static_entries.len();
        if !file_config.pool.static_file.trim().is_empty() {
            let path = match config_dir.as_deref() {
                Some(dir) if !std::path::Path::new(&file_config.pool.static_file).is_absolute() => {
                    dir.join(&file_config.pool.static_file)
                }
                _ => std::path::PathBuf::from(&file_config.pool.static_file),
            };
            if let Ok(text) = std::fs::read_to_string(&path) {
                static_count += text
                    .lines()
                    .filter(|line| {
                        let line = line.trim();
                        !line.is_empty() && !line.starts_with('#')
                    })
                    .count();
            }
        }
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "api": {
                    "host": file_config.api.host,
                    "port": file_config.api.port,
                    "auth_mode": file_config.api.auth_mode,
                    "auth_token_set": !file_config.api.auth_token.is_empty(),
                    "allow_lan": file_config.api.allow_lan,
                },
                "pool": {
                    "enabled": file_config.pool.enabled,
                    "mode": file_config.pool.mode,
                    "size": file_config.pool.size,
                    "base_socks": file_config.pool.base_socks,
                    "base_http": file_config.pool.base_http,
                    "rotation": file_config.pool.rotation,
                    "static_count": static_count,
                    "static_file": file_config.pool.static_file,
                    "paths_count": file_config.pool.paths.len(),
                    "paths_file": file_config.pool.paths_file,
                    "driver": driver,
                },
                "warnings": warnings,
            }))
            .expect("config snapshot serializes")
        );
        return ExitCode::SUCCESS;
    }
    let transport_paths = match build_transport_paths(&file_config, config_dir.as_deref()) {
        Ok(paths) => paths,
        Err(err) => {
            eprintln!("wrouter: {err}");
            return ExitCode::from(2);
        }
    };
    let path_policy = build_path_policy(&file_config);

    if let Err(err) = std::fs::create_dir_all(&cli.data_root) {
        eprintln!(
            "wrouter: create data root {}: {err}",
            cli.data_root.display()
        );
        return ExitCode::from(2);
    }
    // Durable control state: import the Go-shaped JSON mirrors on first run,
    // then recreate them from SQLite when they are missing before the driver,
    // account registry and pool manager read them.
    let persistence = match control_store::WrouterPersistence::open(&cli.data_root) {
        Ok(persistence) => persistence,
        Err(err) => {
            eprintln!("wrouter: {err}");
            return ExitCode::from(2);
        }
    };
    if let Err(err) = persistence.restore_files() {
        eprintln!("wrouter: {err}");
        return ExitCode::from(2);
    }

    let listen = match resolve_listen(&cli, &file_config) {
        Ok(listen) => listen,
        Err(err) => {
            eprintln!("wrouter: {err}");
            return ExitCode::from(2);
        }
    };
    if let Err(err) = ensure_test_port(&listen, file_config.allow_live_ports) {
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
    let auth_mode = if file_config.proxy.auth_mode.is_empty() {
        if file_config.go_config {
            "token".to_string()
        } else {
            "loopback".to_string()
        }
    } else {
        file_config.proxy.auth_mode.clone()
    };
    if auth_mode == "token" {
        match resolve_proxy_token(&file_config.proxy.auth_token, &cli.data_root) {
            Ok(token) => {
                file_config.proxy.auth_token = token;
                tracing::info!(
                    token_file = %cli.data_root.join("proxy.token").display(),
                    "proxy auth: token mode (credential persisted under data root, not logged)"
                );
            }
            Err(err) => {
                eprintln!("wrouter: {err}");
                return ExitCode::from(2);
            }
        }
    }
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
                    tracing::warn!(
                        dir = %accounts.display(),
                        "driver=warp has no complete accounts yet; register via POST /api/v1/accounts"
                    );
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
            let mut endpoints = file_config.pool.endpoints.clone();
            if let Ok(raw) = std::fs::read(cli.data_root.join("endpoints.json")) {
                if let Ok(rows) = serde_json::from_slice::<Vec<rr_pool::api::ServerEndpoint>>(&raw)
                {
                    for row in rows {
                        let addr = row.addr.trim();
                        if !addr.is_empty() && !endpoints.iter().any(|e| e == addr) {
                            endpoints.push(addr.to_string());
                        }
                    }
                }
            }
            let persisted_selected =
                std::fs::read_to_string(cli.data_root.join("selected_endpoint"))
                    .ok()
                    .map(|value| value.trim().to_string())
                    .filter(|value| !value.is_empty());
            let preferred = if file_config.server.selected_endpoint.trim().is_empty() {
                persisted_selected
            } else {
                Some(file_config.server.selected_endpoint.trim().to_string())
            };
            if let Some(endpoint) = &preferred {
                if !endpoints.iter().any(|e| e == endpoint) {
                    endpoints.insert(0, endpoint.clone());
                }
            }
            match WarpPoolDriver::with_transport(
                accounts,
                endpoints,
                preferred,
                transport_paths.clone(),
                path_policy.clone(),
            ) {
                Ok(warp) => {
                    let (_seeds, lanes) = match load_masque_fleet(
                        &file_config.pool,
                        config_dir.as_deref(),
                        file_config.allow_live_ports,
                    ) {
                        Ok(loaded) => loaded,
                        Err(err) => {
                            eprintln!("wrouter: masque fleet: {err}");
                            return ExitCode::from(2);
                        }
                    };
                    if lanes.is_empty() {
                        Arc::new(HybridDriver::new(warp, None))
                    } else {
                        let masque_accounts =
                            match load_masque_accounts(&file_config.pool, config_dir.as_deref()) {
                                Ok(accounts) => accounts,
                                Err(err) => {
                                    eprintln!("wrouter: masque accounts: {err}");
                                    return ExitCode::from(2);
                                }
                            };
                        if !masque_accounts.is_empty() {
                            tracing::info!(
                                accounts = masque_accounts.len(),
                                dir = %file_config.pool.masque_accounts_dir,
                                "native MASQUE existing accounts: cyclic rotation"
                            );
                        }
                        tracing::info!(
                            lanes = lanes.len(),
                            "native MASQUE driver: in-process fleet"
                        );
                        match MasqueDriver::new(
                            lanes,
                            file_config.pool.masque_mtu,
                            64 * 1024,
                            256,
                            Duration::from_secs(12),
                            Duration::from_secs(20),
                            Duration::from_secs(15),
                            file_config.pool.masque_require_ipv6,
                            file_config.pool.masque_bind_attempts,
                            Duration::from_millis(file_config.pool.masque_bind_retry_ms),
                        ) {
                            Ok(mut masque) => {
                                if !masque_accounts.is_empty() {
                                    masque.set_accounts(masque_accounts);
                                }
                                if let Some(path) =
                                    masque_refresh_path(&file_config.pool, config_dir.as_deref())
                                {
                                    masque.set_refresh_file(path);
                                }
                                masque.set_stats_path(cli.data_root.join("masque_profiles.json"));
                                Arc::new(HybridDriver::new(warp, Some(masque)))
                            }
                            Err(err) => {
                                eprintln!("wrouter: masque driver: {err}");
                                return ExitCode::from(2);
                            }
                        }
                    }
                }
                Err(err) => {
                    eprintln!("wrouter: warp driver: {err}");
                    return ExitCode::from(2);
                }
            }
        }
    };

    // Go daemon: bearer token (generated under the data root when absent).
    // Go in-proc stand: loopback-only listener with no bearer at all.
    // Explicit `api.auth_mode` wins; a Go config with no token falls back to
    // the stand behaviour, native configs keep the token.
    let api_auth_mode = if file_config.api.auth_mode.is_empty() {
        if file_config.go_config && file_config.api.auth_token.is_empty() {
            "loopback".to_string()
        } else {
            "token".to_string()
        }
    } else {
        file_config.api.auth_mode.clone()
    };
    if api_auth_mode == "loopback" {
        let addr = match parse_listen(&listen) {
            Ok(addr) => addr,
            Err(err) => {
                eprintln!("wrouter: {err}");
                return ExitCode::from(2);
            }
        };
        let loopback = addr
            .parse::<std::net::SocketAddr>()
            .map(|addr| addr.ip().is_loopback())
            .unwrap_or(false);
        if !loopback {
            eprintln!(
                "wrouter: api.auth_mode=loopback requires a loopback api.host (got {listen})"
            );
            return ExitCode::from(2);
        }
    } else if api_auth_mode != "token" {
        eprintln!(
            "wrouter: invalid api.auth_mode {:?} (want token|loopback)",
            api_auth_mode
        );
        return ExitCode::from(2);
    }
    let token = if api_auth_mode == "loopback" {
        String::new()
    } else {
        match resolve_token(&file_config.api.auth_token, &cli.data_root) {
            Ok(token) => token,
            Err(err) => {
                eprintln!("wrouter: {err}");
                return ExitCode::from(2);
            }
        }
    };
    let env_token = std::env::var("WROUTER_TOKEN")
        .ok()
        .filter(|token| !token.trim().is_empty());
    let token_source = if api_auth_mode == "loopback" {
        "loopback".to_string()
    } else if !file_config.api.auth_token.is_empty() {
        "config".to_string()
    } else if env_token.is_some() {
        "env".to_string()
    } else {
        cli.data_root.join("api.token").display().to_string()
    };

    let accounts_dir = resolve_accounts_dir(&file_config, &cli.data_root, config_dir.as_deref());
    let control = Arc::new(Control::new());
    let registry = Arc::new(control_store::StoreAccountRegistry::new(
        Arc::new(WarpAccountRegistry::new_runtime(
            accounts_dir.clone(),
            cli.data_root.join("identity"),
            cli.data_root.join("state.json"),
            &file_config.accounts.rotate_mode,
            file_config.accounts.rotate_interval_s as i64,
            control.clone(),
        )),
        persistence.store(),
    ));
    let account_registry: Arc<dyn AccountRegistry> = registry.clone();
    let probe = Arc::new(WarpEndpointProbe::new(accounts_dir)).as_fn();
    let scanner: Arc<dyn ServerScanner> = Arc::new(control_store::StoreEndpointScanner::new(
        Arc::new(EndpointScanner::new(
            cli.data_root.join("endpoints.json"),
            cli.data_root.join("selected_endpoint"),
            file_config.pool.endpoints.clone(),
            file_config.server.scan_max_rtt_ms,
            probe,
        )),
        persistence.store(),
    ));
    let manager =
        PoolManager::with_state_path(options, driver, Some(cli.data_root.join("state.json")));
    // The pool manager owns `state.json` (Go shape). Mirror its operator
    // settings into SQLite; `restore_files` already recovered a write that
    // landed after the last mirror tick.
    let pool_mirror = control_store::PoolStateMirror::start(
        persistence.store(),
        cli.data_root.join("state.json"),
        Duration::from_millis(500),
    );
    // Go `startRotate`/`SwapIP`: an automatic account swap must also
    // re-establish the serving data plane, otherwise lanes keep the previous
    // identity. Mirrors `swap_ip_common`: a disabled pool is "nothing to
    // redraw", not an error.
    let rotate_manager = manager.clone();
    registry.set_rotate_hook(Arc::new(move || match rotate_manager.rotate(5) {
        Ok(count) => Ok(count),
        Err(err) if err.kind == PoolErrorKind::PoolDisabled => Ok(0),
        Err(err) => Err(err.message),
    }));
    let lanes = manager.lane_count();
    // Bind and serve the control API immediately: a full static fleet probes
    // hundreds of fronts and must not hold the listener down while it starts.
    // The pool reports `starting` lanes until each start lands.
    let pool_ready = Arc::new(AtomicBool::new(false));
    let start_manager = manager.clone();
    let start_ready = pool_ready.clone();
    std::thread::spawn(move || {
        let started =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| start_manager.start()))
                .unwrap_or_else(|_| {
                    tracing::error!("pool start panicked; the health loop will retry the fleet");
                    0
                });
        // Readiness must be released even after a panic, or health_tick never
        // runs and every unfinished lane stays Starting forever.
        start_ready.store(true, Ordering::Release);
        tracing::info!(lanes = started, "pool started");
    });
    control.record_activity(
        "pool.start",
        format!("driver={} lanes={lanes} starting", manager.driver_name()),
        true,
        "",
    );
    control.log_line(format!(
        "wrouter {} starting driver={} lanes={lanes}",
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
    let health_ready = pool_ready.clone();
    // health_tick performs blocking driver probes/restarts. Running it inside
    // a Tokio worker stalled the API/proxy tasks for the whole probe wave.
    let _ = std::thread::Builder::new()
        .name("rr-pool-health".into())
        .spawn(move || loop {
            std::thread::sleep(Duration::from_millis(health_ms));
            if !health_ready.load(Ordering::Acquire) {
                continue;
            }
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                health_manager.health_tick_background();
            }))
            .is_err()
            {
                tracing::error!("pool health tick panicked; continuing the health loop");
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

    let gui_token = token.clone();
    let app = rr_pool::api::router_services(
        manager.clone(),
        token,
        control.clone(),
        metrics,
        Services {
            accounts: Some(account_registry),
            scanner: Some(scanner),
            proxy_auth_mode: auth_mode,
            api_auth_loopback: api_auth_mode == "loopback",
        },
    );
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
    if let Some(tx) = ready {
        let _ = tx.send(WarpGuiReady {
            api_url: format!("http://{listen}"),
            token: gui_token,
        });
    }

    if let Err(err) = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal(shutdown))
        .await
    {
        eprintln!("wrouter: serve: {err}");
        return ExitCode::from(1);
    }
    if let Err(err) = pool_mirror.sync_now() {
        tracing::warn!(error = %err, "final pool state mirror");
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

async fn shutdown_signal(shutdown: Option<tokio::sync::oneshot::Receiver<()>>) {
    match shutdown {
        Some(rx) => {
            let _ = rx.await;
        }
        None => {
            let _ = tokio::signal::ctrl_c().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::config::{ensure_loopback, ensure_test_port};

    #[test]
    fn live_ports_are_refused_unless_opted_in() {
        for port in [8787, 9001, 8750, 8769, 8250, 8269, 17890, 1080, 8118, 8120] {
            let addr = format!("127.0.0.1:{port}");
            assert!(ensure_test_port(&addr, false).is_err(), "{port}");
            assert!(ensure_test_port(&addr, true).is_ok(), "{port}");
        }
        assert!(ensure_test_port("127.0.0.1:18787", false).is_ok());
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
