//! `arouter`: OpenAI-compatible gateway for the Rust rewrite.
//!
//! Usage:
//!   arouter [--listen 127.0.0.1:19001] [--data-root .run/arouter]
//!           [--config path.yaml] [--mock] [--mock-listen 127.0.0.1:19100]
//!
//! Without `--config` the binary starts the local mock stack: the gateway on
//! 19001 and a fake provider on 19100. Every test process gets its own
//! `--data-root`; the four-level ledger is persisted to `<data-root>/arouter.db`
//! (SQLite by default; JSONL stays available with `--ledger jsonl|both`).

use anyhow::{bail, Context};
use rr_gateway::{Config, Gateway, JsonlLedger, Ledger, NoopLedger, Price, StoreLedger, TeeLedger};
use std::path::PathBuf;
use std::sync::Arc;

mod goconfig;

struct Args {
    listen: Option<String>,
    data_root: PathBuf,
    config: Option<PathBuf>,
    mock: bool,
    no_mock: bool,
    mock_listen: Option<String>,
    ui_listen: Option<String>,
    no_ui: bool,
    ui_token: Option<String>,
    admin_token: Option<String>,
    ledger: Option<String>,
    pool_url: Option<String>,
    pool_token: Option<String>,
    pool_api: Option<String>,
    migrate_go_state: Option<PathBuf>,
    allow_live_ports: bool,
    dump_config: bool,
    gui: bool,
    stack_script: Option<String>,
}

struct GuiReady {
    ui_url: String,
    ui_token: String,
    pool_url: String,
    pool_token: String,
    stack_script: Option<String>,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            listen: None,
            data_root: PathBuf::from(".run/arouter"),
            config: None,
            mock: false,
            no_mock: false,
            mock_listen: None,
            ui_listen: None,
            no_ui: false,
            ui_token: None,
            admin_token: None,
            ledger: None,
            pool_url: None,
            pool_token: None,
            pool_api: None,
            migrate_go_state: None,
            allow_live_ports: false,
            dump_config: false,
            gui: false,
            stack_script: std::env::var("RR_STACK_SCRIPT").ok().filter(|s| !s.trim().is_empty()),
        }
    }
}

fn parse_args() -> anyhow::Result<Args> {
    let mut args = Args::default();
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--listen" => args.listen = Some(next_value(&mut it, "--listen")?),
            "--data-root" => args.data_root = PathBuf::from(next_value(&mut it, "--data-root")?),
            "--config" => args.config = Some(PathBuf::from(next_value(&mut it, "--config")?)),
            "--mock" => args.mock = true,
            "--no-mock" => args.no_mock = true,
            "--mock-listen" => args.mock_listen = Some(next_value(&mut it, "--mock-listen")?),
            "--ui-listen" => args.ui_listen = Some(next_value(&mut it, "--ui-listen")?),
            "--no-ui" => args.no_ui = true,
            "--ui-token" => args.ui_token = Some(next_value(&mut it, "--ui-token")?),
            "--admin-token" => args.admin_token = Some(next_value(&mut it, "--admin-token")?),
            "--ledger" => args.ledger = Some(next_value(&mut it, "--ledger")?),
            "--pool-url" => args.pool_url = Some(next_value(&mut it, "--pool-url")?),
            "--pool-token" => args.pool_token = Some(next_value(&mut it, "--pool-token")?),
            "--pool-api" => args.pool_api = Some(next_value(&mut it, "--pool-api")?),
            "--allow-live-ports" => args.allow_live_ports = true,
            "--dump-config" => args.dump_config = true,
            "--gui" => args.gui = true,
            "--stack-script" => args.stack_script = Some(next_value(&mut it, "--stack-script")?),
            "--migrate-go-state" => {
                args.migrate_go_state =
                    Some(PathBuf::from(next_value(&mut it, "--migrate-go-state")?))
            }
            "-h" | "--help" => {
                print_usage();
                std::process::exit(0);
            }
            other => bail!("unknown argument {other}\n\n{}", usage()),
        }
    }
    Ok(args)
}

fn next_value(it: &mut impl Iterator<Item = String>, flag: &str) -> anyhow::Result<String> {
    it.next()
        .with_context(|| format!("{flag} requires a value"))
}

fn usage() -> &'static str {
    "usage: arouter [--listen 127.0.0.1:19001] [--data-root PATH] [--config PATH] \
     [--mock] [--no-mock] [--mock-listen 127.0.0.1:19100] \
     [--ui-listen 127.0.0.1:19002] [--no-ui] [--ui-token TOKEN] \
     [--ledger sqlite|jsonl|both|none] [--pool-url URL] [--pool-token TOKEN] \
     [--pool-api v1|v2] \
     [--migrate-go-state /path/to/state.db] [--allow-live-ports] [--dump-config] [--gui]"
}

fn print_usage() {
    println!("{}", usage());
}

/// Normalized effective settings used by the Go/Rust config parity judge.
/// Secrets are represented by booleans/counts only.
fn config_snapshot(cfg: &Config, warnings: &[String]) -> serde_json::Value {
    let providers: Vec<_> = cfg
        .providers
        .iter()
        .map(|p| {
            serde_json::json!({
                "name": p.name,
                "base_url": p.base_url,
                "models": p.models,
                "disabled_models": p.disabled_models,
                "transport": p.transport,
                "auth_mode": p.auth_mode,
                "keys": p.api_keys.len(),
            })
        })
        .collect();
    let keys: Vec<_> = cfg
        .virtual_keys
        .iter()
        .map(|k| {
            serde_json::json!({
                "name": k.name,
                "models": k.models,
                "requests_per_day": k.requests_per_day,
                "tokens_per_day": k.tokens_per_day,
            })
        })
        .collect();
    serde_json::json!({
        "listen": cfg.listen,
        "ui_listen": cfg.ui_listen,
        "admin_configured": cfg.admin_token.as_deref().is_some_and(|s| !s.is_empty()),
        "providers": providers,
        "keys": keys,
        "pool_url": cfg.pool_url,
        "pool_api": cfg.pool_api,
        "pool_static": cfg.pool_static,
        "routing_strategy": cfg.routing.strategy,
        "warnings": warnings,
    })
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_target(false)
        .with_writer(std::io::stderr)
        .init();

    let args = parse_args()?;
    let use_gui = args.gui && args.migrate_go_state.is_none() && !args.dump_config;
    if !use_gui {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .context("build async runtime")?;
        return rt.block_on(run_backend(args, None, None));
    }
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let handle = std::thread::Builder::new()
        .name("arouter-backend".to_owned())
        .spawn(move || -> anyhow::Result<()> {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .context("build async runtime")?;
            rt.block_on(run_backend(args, Some(ready_tx), Some(shutdown_rx)))
        })
        .context("spawn arouter backend thread")?;
    let ready = match ready_rx.recv_timeout(std::time::Duration::from_secs(30)) {
        Ok(ready) => ready,
        Err(err) => {
            let _ = shutdown_tx.send(());
            let backend = match handle.join() {
                Ok(result) => result,
                Err(_) => Err(anyhow::anyhow!("backend thread panicked")),
            };
            return match backend {
                Err(backend_err) => Err(backend_err.context("backend exited before the GUI was ready")),
                Ok(()) => Err(anyhow::anyhow!("backend exited before the GUI was ready: {err}")),
            };
        }
    };
    let mut app = rr_ui::app::PanelApp::live(ready.ui_url, ready.ui_token);
    if !ready.pool_url.trim().is_empty() {
        app.attach_live_pool(ready.pool_url, ready.pool_token);
    }
    app.set_stack_script(ready.stack_script);
    let renderer = std::env::var("RR_PANEL_RENDERER")
        .ok()
        .and_then(|value| rr_ui::app::RendererChoice::parse(&value))
        .unwrap_or_default();
    let gui_result = rr_ui::app::run_native_with(app, renderer);
    if let Err(err) = gui_result {
        // A renderer/window failure must not kill the router daemon: keep the
        // backend alive headless and report the GUI error on stderr.
        eprintln!("arouter: native panel failed ({err}); continuing headless");
        let _keep_shutdown = shutdown_tx;
        let backend_result = match handle.join() {
            Ok(result) => result,
            Err(_) => Err(anyhow::anyhow!("backend thread panicked")),
        };
        return backend_result;
    }
    let _ = shutdown_tx.send(());
    match handle.join() {
        Ok(result) => result,
        Err(_) => Err(anyhow::anyhow!("backend thread panicked")),
    }
}

async fn run_backend(
    mut args: Args,
    ready: Option<std::sync::mpsc::Sender<GuiReady>>,
    shutdown: Option<tokio::sync::oneshot::Receiver<()>>,
) -> anyhow::Result<()> {
    if let Some(source) = args.migrate_go_state.take() {
        std::fs::create_dir_all(&args.data_root)
            .with_context(|| format!("create data root {}", args.data_root.display()))?;
        let dest = args.data_root.join("arouter.db");
        let store = rr_store::Store::open(&dest)
            .with_context(|| format!("open destination {}", dest.display()))?;
        let report = rr_store::importer::import_go_state(
            &source,
            &store,
            rr_store::importer::ImportOptions::default(),
        )
        .with_context(|| format!("import Go state {}", source.display()))?;
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }
    // Keep the source path in scope for the config-editor backend: a UI save
    // must write back to the same file the process was started with.
    let source_config = args.config.clone();
    let mut config_warnings = Vec::new();
    let mut cfg = match source_config.as_deref() {
        Some(path) => {
            let converted = goconfig::load(path).map_err(anyhow::Error::msg)?;
            for warning in &converted.warnings {
                eprintln!("[arouter] config warning: {warning}");
                config_warnings.push(warning.clone());
            }
            converted.config
        }
        None => Config::mock_default(),
    };
    cfg.config_warnings = config_warnings.clone();
    if args.dump_config {
        println!(
            "{}",
            serde_json::to_string_pretty(&config_snapshot(&cfg, &config_warnings))?
        );
        return Ok(());
    }
    if let Some(listen) = args.listen {
        cfg.listen = Some(listen);
    }
    if args.mock {
        cfg.mock = true;
    }
    if args.no_mock {
        cfg.mock = false;
    }
    if let Some(addr) = args.mock_listen {
        cfg.mock_listen = Some(addr);
    }
    cfg.data_root = args.data_root.to_string_lossy().into_owned();
    if let Some(kind) = args.ledger.take() {
        cfg.ledger = kind;
    }
    if let Some(url) = args.pool_url.take() {
        cfg.pool_url = Some(url);
    }
    if let Ok(token) = std::env::var("AROUTER_POOL_TOKEN") {
        let token = token.trim();
        if !token.is_empty() {
            cfg.pool_token = Some(token.to_string());
        }
    }
    if let Some(token) = args.pool_token.take() {
        cfg.pool_token = Some(token);
    }
    if let Some(api) = args.pool_api.take() {
        cfg.pool_api = api;
    }
    if args.no_ui {
        cfg.ui_listen = None;
    } else if let Some(addr) = args.ui_listen.clone() {
        cfg.ui_listen = Some(addr);
    } else if cfg.ui_listen.is_none() {
        cfg.ui_listen = Some("127.0.0.1:19002".into());
    } else if cfg
        .ui_listen
        .as_deref()
        .is_some_and(|addr| addr.trim().is_empty())
    {
        // Explicit empty value in a config disables the listener.
        cfg.ui_listen = None;
    }

    if let Ok(token) = std::env::var("AROUTER_ADMIN_TOKEN") {
        if cfg.admin_token.as_deref().unwrap_or("").is_empty() {
            cfg.admin_token = Some(token);
        }
    }
    if let Some(token) = args.admin_token.take() {
        cfg.admin_token = Some(token.clone());
        if cfg.ui_token.as_deref().unwrap_or("").is_empty() {
            cfg.ui_token = Some(token);
        }
    }

    // The UI listener is authenticated. Prefer an explicit token, then the
    // environment, then a per-process random one printed once below. The
    // OpenAI listener keeps its own `admin_token`/api_keys policy.
    if cfg.ui_listen.is_some() {
        if let Some(token) = args.ui_token.take() {
            cfg.ui_token = Some(token);
        }
        if let Ok(token) = std::env::var("AROUTER_UI_TOKEN") {
            if cfg.ui_token.as_deref().unwrap_or("").is_empty() {
                cfg.ui_token = Some(token);
            }
        }
        if cfg.ui_token.as_deref().unwrap_or("").is_empty()
            && cfg.admin_token.as_deref().unwrap_or("").is_empty()
        {
            cfg.ui_token = Some(random_token());
        }
    }

    std::fs::create_dir_all(&args.data_root)
        .with_context(|| format!("create data root {}", args.data_root.display()))?;
    // The default sink is the SQLite store: panel totals and request rows
    // survive a restart. JSONL remains available for a byte-level tail.
    let ledger_kind = if cfg.ledger.trim().is_empty() {
        "sqlite"
    } else {
        cfg.ledger.trim()
    };
    let mut sinks: Vec<Arc<dyn Ledger>> = Vec::new();
    let store = if matches!(ledger_kind, "sqlite" | "both") {
        let store = Arc::new(
            StoreLedger::open(args.data_root.join("arouter.db")).context("open SQLite ledger")?,
        );
        sinks.push(store.clone());
        Some(store)
    } else {
        None
    };
    let control_store: Option<Arc<dyn rr_control::ControlStore>> =
        if matches!(ledger_kind, "sqlite" | "both") {
            let store = rr_store::SqliteControlStore::open(args.data_root.join("arouter.db"))
                .map_err(|e| anyhow::anyhow!("open SQLite control store: {e}"))?;
            Some(Arc::new(store))
        } else {
            None
        };
    if matches!(ledger_kind, "jsonl" | "both") {
        sinks.push(Arc::new(
            JsonlLedger::new(args.data_root.join("gateway-ledger.jsonl"))
                .context("open gateway ledger")?,
        ));
    }
    if !matches!(ledger_kind, "sqlite" | "jsonl" | "both" | "none") {
        bail!("unknown --ledger {ledger_kind:?}: want sqlite, jsonl, both, or none");
    }
    let ledger: Arc<dyn Ledger> = match sinks.len() {
        0 => Arc::new(NoopLedger),
        1 => sinks.remove(0),
        _ => Arc::new(TeeLedger::new(sinks)),
    };
    if let Some(store) = &store {
        println!("[arouter] ledger sqlite {}", store.path().display());
    }
    // Keep a handle past the gateway move so a graceful shutdown can drain
    // the async ledger queue before the process exits.
    let ledger_store = store.clone();
    let price_table = cfg
        .prices
        .iter()
        .map(|(name, price)| {
            (
                name.clone(),
                Price {
                    input_per_1m: price.cost_per_1m_in,
                    output_per_1m: price.cost_per_1m_out,
                },
            )
        })
        .collect();
    ledger.set_prices(price_table);

    if cfg.mock {
        let addr = cfg
            .mock_listen
            .clone()
            .unwrap_or_else(|| "127.0.0.1:19100".to_string());
        tracing::info!(addr, "mock provider listening");
        tokio::spawn(async move {
            if let Err(e) = rr_gateway::mock::serve_mock(&addr).await {
                tracing::error!(error = %e, "mock provider stopped");
            }
        });
    }

    let allow_live = args.allow_live_ports
        || matches!(
            std::env::var("AROUTER_ALLOW_LIVE_PORTS")
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase()
                .as_str(),
            "1" | "true" | "yes"
        );
    let listen = cfg
        .listen
        .clone()
        .unwrap_or_else(|| "127.0.0.1:19001".to_string());
    let ui_listen = cfg.ui_listen.clone();
    if ready.is_some() && ui_listen.is_none() {
        bail!("--gui requires the UI API listener (remove --no-ui or set ui_listen)");
    }
    let gui_pool_url = cfg.pool_url.clone().unwrap_or_default();
    let gui_pool_token = cfg.pool_token.clone().unwrap_or_default();
    let gui_stack_script = args.stack_script.clone();
    ensure_not_live_port(&listen, allow_live)?;
    if let Some(addr) = &ui_listen {
        ensure_not_live_port(addr, allow_live)?;
    }
    let ui_token = cfg
        .ui_token
        .clone()
        .or_else(|| cfg.admin_token.clone())
        .filter(|t| !t.is_empty());
    let gateway = Gateway::new_with_control_store(cfg, ledger, store, control_store);
    if let Some(path) = source_config.as_deref() {
        gateway.set_config_path(path);
        tracing::info!(config = %path.display(), "config source retained for editor");
    }

    if gateway.pool.is_some() {
        let pool_gateway = gateway.clone();
        tokio::spawn(async move {
            pool_gateway.refresh_pool_view().await;
            let mut ticker = tokio::time::interval(std::time::Duration::from_secs(5));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                pool_gateway.refresh_pool_view().await;
            }
        });
    }

    // Bind the main gateway listener before announcing GUI readiness: a port
    // conflict must fail startup instead of leaving an orphaned empty window.
    let gateway_listener = tokio::net::TcpListener::bind(&listen)
        .await
        .with_context(|| format!("bind gateway listener on {listen}"))?;
    if let Some(addr) = ui_listen {
        let listener = tokio::net::TcpListener::bind(&addr)
            .await
            .with_context(|| format!("bind ui listener on {addr}"))?;
        let bound = listener.local_addr().map(|a| a.to_string()).unwrap_or(addr);
        if let Some(token) = ui_token.as_deref() {
            println!("[arouter] UI API http://{bound} token={token}");
        } else {
            println!("[arouter] UI API http://{bound} (disabled: no token)");
        }
        let ui_gateway = gateway.clone();
        tokio::spawn(async move {
            if let Err(e) = rr_gateway::server::serve_ui_listener(listener, ui_gateway).await {
                tracing::error!(error = %e, "ui api stopped");
            }
        });
        if let Some(tx) = ready {
            let _ = tx.send(GuiReady {
                ui_url: format!("http://{bound}"),
                ui_token: ui_token.clone().unwrap_or_default(),
                pool_url: gui_pool_url,
                pool_token: gui_pool_token,
                stack_script: gui_stack_script,
            });
        }
    }

    let has_shutdown = shutdown.is_some();
    let shutdown_fut = async move {
        match shutdown {
            Some(rx) => {
                let _ = rx.await;
            }
            None => std::future::pending::<()>().await,
        }
    };
    let served = tokio::select! {
        result = rr_gateway::server::serve_listener(gateway_listener, gateway) => {
            result.with_context(|| format!("serve on {listen}"))
        }
        _ = tokio::signal::ctrl_c(), if !has_shutdown => {
            tracing::info!("shutdown signal received; flushing the ledger");
            Ok(())
        }
        _ = shutdown_fut => {
            tracing::info!("embedded GUI closed; flushing the ledger");
            Ok(())
        }
    };
    if let Some(store) = &ledger_store {
        store.flush();
    }
    served
}

/// The live stack ports are off-limits unless the operator opts in. A test,
/// parity probe or agent stand that forgets its test port must fail before it
/// can disturb the live router (docs/PORTS.md).
fn ensure_not_live_port(listen: &str, allow_live: bool) -> anyhow::Result<()> {
    if allow_live {
        return Ok(());
    }
    let addr = listen
        .parse::<std::net::SocketAddr>()
        .with_context(|| format!("invalid listen address {listen:?}"))?;
    let allow_lan = matches!(
        std::env::var("AROUTER_ALLOW_LAN")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "1" | "true" | "yes"
    );
    if !allow_lan && !addr.ip().is_loopback() {
        bail!("refusing non-loopback bind {listen}; set AROUTER_ALLOW_LAN=1 to opt in");
    }
    let port = addr.port();
    let forbidden = matches!(port, 9001 | 9002 | 8787 | 17890 | 1080 | 8118)
        || (8750..=8769).contains(&port)
        || (8250..=8269).contains(&port)
        || (8060..=9000).contains(&port);
    if forbidden {
        bail!(
            "refusing live port {port}; pass --allow-live-ports (or AROUTER_ALLOW_LIVE_PORTS=1) to opt in"
        );
    }
    Ok(())
}

/// Per-process admin token for the local panel. Not a cryptographic secret:
/// it keeps accidental cross-process access out on a loopback-only listener.
fn random_token() -> String {
    let mut buf = [0u8; 32];
    if getrandom::getrandom(&mut buf).is_err() {
        // getrandom only fails on a broken OS RNG; fail closed instead of
        // printing a predictable token.
        eprintln!("[arouter] OS RNG unavailable: refusing to start the UI listener");
        std::process::exit(1);
    }
    buf.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod live_port_guard_tests {
    use super::ensure_not_live_port;

    #[test]
    fn live_ports_need_the_opt_in() {
        assert!(ensure_not_live_port("127.0.0.1:9001", false).is_err());
        assert!(ensure_not_live_port("127.0.0.1:9002", false).is_err());
        assert!(ensure_not_live_port("127.0.0.1:8787", false).is_err());
        assert!(ensure_not_live_port("127.0.0.1:9001", true).is_ok());
        assert!(ensure_not_live_port("127.0.0.1:19001", false).is_ok());
        assert!(ensure_not_live_port("0.0.0.0:19001", false).is_err());
    }
}
