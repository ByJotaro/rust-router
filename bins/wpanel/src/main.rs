//! `wpanel`: the warp-router egress panel.
//!
//! Runs independently from the AI gateway panel. The GUI talks only to the
//! wrouter control API; the WARP lanes and the gateway stay separate processes.

use std::process::ExitCode;

use eframe::egui;
use rr_wui::{WScreen, WarpApp};

struct Args {
    api: String,
    token: String,
    demo: bool,
    screen: Option<WScreen>,
    headless_frames: Option<u32>,
    size: (f32, f32),
    tray_selftest: bool,
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args {
        api: "http://127.0.0.1:18787".to_owned(),
        token: std::env::var("RR_POOL_TOKEN").unwrap_or_default(),
        demo: false,
        screen: None,
        headless_frames: None,
        size: (1180.0, 780.0),
        tray_selftest: false,
    };
    let mut iter = std::env::args().skip(1);
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--api" => {
                args.api = iter
                    .next()
                    .ok_or_else(|| "--api needs a URL".to_owned())?;
            }
            "--token" => {
                args.token = iter
                    .next()
                    .ok_or_else(|| "--token needs a value".to_owned())?;
            }
            "--demo" => args.demo = true,
            "--screen" => {
                let name = iter
                    .next()
                    .ok_or_else(|| "--screen needs a name".to_owned())?;
                args.screen = Some(match name.as_str() {
                    "overview" | "home" => WScreen::Overview,
                    "lanes" => WScreen::Lanes,
                    "accounts" => WScreen::Accounts,
                    "servers" => WScreen::Servers,
                    "journal" | "logs" => WScreen::Journal,
                    "settings" => WScreen::Settings,
                    other => return Err(format!("unknown screen: {other}")),
                });
            }
            "--size" => {
                let value = iter
                    .next()
                    .ok_or_else(|| "--size needs WxH".to_owned())?;
                let (w, h) = value
                    .split_once('x')
                    .ok_or_else(|| "--size needs WxH".to_owned())?;
                args.size = (
                    w.parse::<f32>()
                        .map_err(|_| "--size width is not a number".to_owned())?,
                    h.parse::<f32>()
                        .map_err(|_| "--size height is not a number".to_owned())?,
                );
            }
            "--tray-selftest" => args.tray_selftest = true,
            "--headless" => {
                let frames = iter
                    .next()
                    .and_then(|value| value.parse::<u32>().ok())
                    .unwrap_or(3)
                    .max(1);
                args.headless_frames = Some(frames);
            }
            "-h" | "--help" => {
                println!(
                     "wpanel [--api URL] [--token TOKEN] [--demo] \
                     [--screen overview|lanes|accounts|servers|journal|settings] \
                     [--size WxH] [--headless N] [--tray-selftest]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }
    Ok(args)
}

fn main() -> ExitCode {
    let args = match parse_args() {
        Ok(args) => args,
        Err(err) => {
            eprintln!("wpanel: {err}");
            return ExitCode::FAILURE;
        }
    };
    if args.tray_selftest {
        match rr_wui::tray::selftest() {
            Ok(()) => {
                println!(
                    "wpanel tray selftest: ok (icon added, left click raised the show flag, removed); \
                     menu labels: {}",
                    rr_wui::tray::TRAY_LABELS.join(" | ")
                );
                return ExitCode::SUCCESS;
            }
            Err(err) => {
                eprintln!("wpanel tray selftest: {err}");
                return ExitCode::FAILURE;
            }
        }
    }
    let app = if args.demo {
        WarpApp::demo()
    } else {
        WarpApp::new(args.api.clone(), args.token.clone())
    };
    let mut app = app;
    if let Some(screen) = args.screen {
        app.set_screen(screen);
    }
    if let Some(frames) = args.headless_frames {
        let ctx = egui::Context::default();
        let mut raw = egui::RawInput {
            screen_rect: Some(egui::Rect::from_min_size(
                egui::Pos2::ZERO,
                egui::vec2(1280.0, 800.0),
            )),
            ..Default::default()
        };
        for frame in 0..frames {
            raw.time = Some(f64::from(frame) / 60.0);
            let output = ctx.run_ui(raw.clone(), |ui| app.render_ui(ui));
            output.drop_without_applying_deltas();
        }
        println!(
            "wpanel headless: api={} screen={:?} frames={frames}",
            args.api,
            app.screen()
        );
        return ExitCode::SUCCESS;
    }
    let mut viewport = egui::ViewportBuilder::default()
        .with_title("OmniGate · WARP EGRESS")
        .with_inner_size([args.size.0, args.size.1])
        .with_min_inner_size([920.0, 620.0]);
    // Evidence captures must never flash a window on the operator's desktop.
    if std::env::var_os("RR_WPANEL_OFFSCREEN").is_some() {
        viewport = viewport.with_position([-20000.0, -20000.0]);
    }
    let options = eframe::NativeOptions {
        viewport,
        ..Default::default()
    };
    match eframe::run_native(
        "OmniGate · WARP EGRESS",
        options,
        Box::new(move |_cc| {
            let mut app = app;
            if std::env::var_os("RR_WPANEL_NO_TRAY").is_none() {
                app.attach_tray(rr_wui::tray::Tray::start());
            }
            Ok(Box::new(app) as Box<dyn eframe::App>)
        }),
    ) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("wpanel: {err}");
            ExitCode::FAILURE
        }
    }
}
