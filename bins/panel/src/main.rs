//! rust-router panel binary: native egui shell, demo and headless modes.
//!
//! ```text
//! panel --mock                      # deterministic mock data, native window
//! panel --mock --headless           # render without a window; print memory
//! panel --api http://127.0.0.1:19002 --token ...   # live UI API (test port)
//! panel --pool-api http://127.0.0.1:18787 --pool-token ...  # live wrouter v1
//! ```

use std::process::ExitCode;
use std::time::{Duration, Instant};

use rr_ui::api::ApiMode;
use rr_ui::app::{render_headless, run_native, PanelApp};
use rr_ui::i18n::Lang;
use rr_ui::pool_api::PoolConnectionState;

const DEFAULT_API: &str = "http://127.0.0.1:19002";
const DEFAULT_POOL_API: &str = "http://127.0.0.1:18787";
const DEFAULT_FRAMES: usize = 4;

#[derive(Debug)]
struct Args {
    demo: bool,
    headless: bool,
    frames: usize,
    api: String,
    token: String,
    pool_api: String,
    pool_token: String,
    stack_script: Option<String>,
    tray_selftest: bool,
    lang: Option<Lang>,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            demo: false,
            headless: false,
            frames: DEFAULT_FRAMES,
            api: std::env::var("RR_UI_URL").unwrap_or_else(|_| DEFAULT_API.to_owned()),
            token: std::env::var("RR_UI_TOKEN").unwrap_or_default(),
            pool_api: std::env::var("RR_POOL_URL").unwrap_or_else(|_| DEFAULT_POOL_API.to_owned()),
            pool_token: std::env::var("RR_POOL_TOKEN").unwrap_or_default(),
            stack_script: std::env::var("RR_STACK_SCRIPT")
                .ok()
                .filter(|s| !s.trim().is_empty()),
            tray_selftest: false,
            lang: None,
        }
    }
}

fn main() -> ExitCode {
    let args = match parse_args(std::env::args().skip(1)) {
        Ok(Some(args)) => args,
        Ok(None) => {
            print_help();
            return ExitCode::SUCCESS;
        }
        Err(err) => {
            eprintln!("panel: {err}");
            print_help();
            return ExitCode::from(2);
        }
    };

    if args.tray_selftest {
        let tray = rr_ui::tray::Tray::start();
        if let Some(tray) = tray {
            std::thread::sleep(Duration::from_millis(400));
            drop(tray);
            println!("tray selftest: ok (icon added and removed)");
            return ExitCode::SUCCESS;
        }
        eprintln!("tray selftest: unavailable (non-Windows or Shell_NotifyIconW failed)");
        return ExitCode::FAILURE;
    }

    let mut app = if args.demo {
        PanelApp::demo()
    } else {
        let mut app = PanelApp::live(args.api.clone(), args.token.clone());
        app.attach_live_pool(args.pool_api.clone(), args.pool_token.clone());
        app
    };
    if let Some(lang) = args.lang {
        app.prefs_mut().lang = lang;
    }
    app.set_stack_script(args.stack_script.clone());

    if args.headless {
        run_headless(&mut app, &args)
    } else {
        println!(
            "panel: mode={} api={} eframe={}",
            if args.demo { "demo" } else { "live" },
            if args.demo {
                "demo://deterministic"
            } else {
                &args.api
            },
            rr_ui::EFRAME_VERSION
        );
        match run_native(app) {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("panel: native window failed: {err}");
                ExitCode::FAILURE
            }
        }
    }
}

fn run_headless(app: &mut PanelApp, args: &Args) -> ExitCode {
    let started = Instant::now();
    if app.mode() == ApiMode::Live || app.pool_mode() == ApiMode::Live {
        // Give the IO threads a chance to deliver the first snapshot before
        // the first frame. No window is opened.
        std::thread::sleep(Duration::from_millis(900));
    }
    if app.pool_mode() == ApiMode::Live {
        // A dead wrouter fails four sequential GETs; drain the session until
        // it settles (or 6 s) so the printed connection state is final.
        let deadline = Instant::now() + Duration::from_secs(6);
        while app.pool_connection() == PoolConnectionState::Connecting && Instant::now() < deadline
        {
            app.poll_background();
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    let report = render_headless(app, args.frames);
    let total_ms = started.elapsed().as_secs_f64() * 1000.0;
    let rss = process_memory::rss_bytes();

    println!("panel headless ok");
    println!(
        "  mode={} lang={} frames={} screen={}x{}",
        app.mode().label().to_ascii_lowercase(),
        app.prefs().lang.code(),
        report.frames,
        report.screen.0 as u32,
        report.screen.1 as u32
    );
    println!(
        "  eframe={} egui={} rr-ui={}",
        rr_ui::EFRAME_VERSION,
        rr_ui::EGUI_VERSION,
        rr_ui::UI_VERSION
    );
    println!(
        "  connection={} token={} error={}",
        app.connection()
            .map(|state| state.label().to_ascii_lowercase())
            .unwrap_or_else(|| "n/a".to_owned()),
        if app.mode() == ApiMode::Live {
            if app.token_configured() {
                "configured"
            } else {
                "missing"
            }
        } else {
            "n/a"
        },
        app.last_error().unwrap_or("none")
    );
    let pool_snapshot = app.pool_snapshot();
    let pool_endpoint = app.pool_endpoint();
    let pool_endpoint = if pool_endpoint.is_empty() {
        "none"
    } else {
        pool_endpoint.as_str()
    };
    let accounts_count = pool_snapshot
        .map(|snap| {
            if snap.accounts_error.is_some() {
                "n/a".to_owned()
            } else {
                snap.accounts.len().to_string()
            }
        })
        .unwrap_or_else(|| "n/a".to_owned());
    let servers_count = pool_snapshot
        .map(|snap| {
            if snap.servers_error.is_some() {
                "n/a".to_owned()
            } else {
                snap.servers.len().to_string()
            }
        })
        .unwrap_or_else(|| "n/a".to_owned());
    let lanes_count = pool_snapshot
        .and_then(|snap| snap.pool.as_ref().map(|pool| (snap, pool)))
        .map(|(snap, pool)| {
            if snap.pool_error.is_some() {
                "n/a".to_owned()
            } else {
                pool.backends.len().to_string()
            }
        })
        .unwrap_or_else(|| "n/a".to_owned());
    println!(
        "  pool: mode={} endpoint={} connection={} token={} accounts={} servers={} lanes={} error={}",
        app.pool_mode().label().to_ascii_lowercase(),
        pool_endpoint,
        app.pool_connection().label().to_ascii_lowercase(),
        if app.pool_mode() == ApiMode::Live {
            if app.pool_token_configured() {
                "configured"
            } else {
                "missing"
            }
        } else {
            "n/a"
        },
        accounts_count,
        servers_count,
        lanes_count,
        app.pool_error().unwrap_or("none")
    );
    println!(
        "  snapshot: providers={} lanes={} keys={} logs={}",
        report.providers, report.lanes, report.keys, report.logs
    );
    println!(
        "  render: first={:.2}ms steady_avg={:.2}ms total={:.1}ms shapes_last={}",
        report.first_frame_ms, report.frame_avg_ms, total_ms, report.shapes_last
    );
    println!(
        "  state_estimate={} bytes (snapshot JSON; NOT process memory)",
        report.state_estimate_bytes
    );
    match rss {
        Some(bytes) => println!(
            "  process_rss={:.1} MiB (headless working set after render; a native window adds driver/GPU memory)",
            bytes as f64 / (1024.0 * 1024.0)
        ),
        None => println!("  process_rss=unavailable on this platform"),
    }
    if report.shapes_last == 0 {
        eprintln!("panel: headless render produced no shapes");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

fn parse_args(mut it: impl Iterator<Item = String>) -> Result<Option<Args>, String> {
    let mut args = Args::default();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--demo" | "--mock" => args.demo = true,
            "--headless" => args.headless = true,
            "--help" | "-h" => return Ok(None),
            "--api" | "--ui-url" => {
                args.api = it.next().ok_or("--api/--ui-url needs a URL")?;
            }
            "--token" | "--ui-token" => {
                args.token = it.next().ok_or("--token/--ui-token needs a value")?;
            }
            "--pool-api" | "--pool-url" => {
                args.pool_api = it.next().ok_or("--pool-api/--pool-url needs a URL")?;
            }
            "--pool-token" => {
                args.pool_token = it.next().ok_or("--pool-token needs a value")?;
            }
            "--stack-script" => {
                args.stack_script = Some(it.next().ok_or("--stack-script needs a path")?);
            }
            "--tray-selftest" => args.tray_selftest = true,
            "--lang" => {
                let raw = it.next().ok_or("--lang needs ru or en")?;
                args.lang =
                    Some(Lang::parse(&raw).ok_or_else(|| format!("unknown language {raw:?}"))?);
            }
            "--frames" => {
                let raw = it.next().ok_or("--frames needs a number")?;
                args.frames = raw
                    .parse::<usize>()
                    .map_err(|_| format!("bad --frames value {raw:?}"))?
                    .clamp(1, 240);
            }
            other => return Err(format!("unknown argument {other:?}")),
        }
    }
    Ok(Some(args))
}

fn print_help() {
    println!("rust-router panel (egui, no WebView)");
    println!(
        "usage: panel [--mock] [--headless] [--api URL|--ui-url URL] [--token T|--ui-token T] \
         [--pool-api URL|--pool-url URL] [--pool-token T] [--lang ru|en] [--frames N]"
    );
    println!("  --mock       deterministic mock data; test mode only");
    println!("  --headless   render the shell without a window and print memory");
    println!("  --ui-url URL UI API base (also RR_UI_URL; default {DEFAULT_API})");
    println!("  --ui-token T bearer token (also RR_UI_TOKEN; never printed)");
    println!("  --pool-api URL  wrouter v1 base (also RR_POOL_URL; default {DEFAULT_POOL_API})");
    println!("  --pool-token T  wrouter bearer token (also RR_POOL_TOKEN; never printed)");
    println!("  --lang L     initial language (ru default, en)");
    println!("  --frames N   headless frames (default {DEFAULT_FRAMES})");
}

#[cfg(windows)]
mod process_memory {
    #[repr(C)]
    struct ProcessMemoryCounters {
        cb: u32,
        page_fault_count: u32,
        peak_working_set_size: usize,
        working_set_size: usize,
        quota_peak_paged_pool_usage: usize,
        quota_paged_pool_usage: usize,
        quota_peak_non_paged_pool_usage: usize,
        quota_non_paged_pool_usage: usize,
        pagefile_usage: usize,
        peak_pagefile_usage: usize,
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn GetCurrentProcess() -> isize;
    }

    #[link(name = "psapi")]
    extern "system" {
        fn GetProcessMemoryInfo(
            process: isize,
            counters: *mut ProcessMemoryCounters,
            cb: u32,
        ) -> i32;
    }

    pub fn rss_bytes() -> Option<u64> {
        let mut counters = ProcessMemoryCounters {
            cb: std::mem::size_of::<ProcessMemoryCounters>() as u32,
            page_fault_count: 0,
            peak_working_set_size: 0,
            working_set_size: 0,
            quota_peak_paged_pool_usage: 0,
            quota_paged_pool_usage: 0,
            quota_peak_non_paged_pool_usage: 0,
            quota_non_paged_pool_usage: 0,
            pagefile_usage: 0,
            peak_pagefile_usage: 0,
        };
        // SAFETY: the process handle is the pseudo-handle from GetCurrentProcess,
        // the buffer is valid for the declared size and lives for the call.
        let ok = unsafe {
            GetProcessMemoryInfo(
                GetCurrentProcess(),
                &mut counters,
                std::mem::size_of::<ProcessMemoryCounters>() as u32,
            )
        };
        (ok != 0).then_some(counters.working_set_size as u64)
    }
}

#[cfg(target_os = "linux")]
mod process_memory {
    pub fn rss_bytes() -> Option<u64> {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                let kb = rest.split_whitespace().next()?.parse::<u64>().ok()?;
                return Some(kb * 1024);
            }
        }
        None
    }
}

#[cfg(not(any(windows, target_os = "linux")))]
mod process_memory {
    pub fn rss_bytes() -> Option<u64> {
        None
    }
}
