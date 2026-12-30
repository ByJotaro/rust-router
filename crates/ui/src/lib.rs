//! rr-ui: egui/eframe shell and UI API client for the rust-router panel.
//!
//! The panel is a native egui application: no WebView, no Wails bindings.
//! All backend access goes through [`api::UiApi`]; [`demo::DemoApi`] provides
//! deterministic data for tests, screenshots and `panel --demo`.

pub mod api;
pub mod app;
pub mod autostart;
pub mod bypass;
pub mod combos;
pub mod config_editor;
pub mod demo;
pub mod fit;
pub mod gateway_client;
pub mod home;
pub mod i18n;
pub mod journal;
pub mod model;
pub mod pool;
pub mod pool_api;
pub mod session;
pub mod sparkline;
pub mod theme;
pub mod tray;
pub mod usage;
pub mod widgets;

pub use app::{render_headless, render_headless_sized, run_native, HeadlessReport, PanelApp};
pub use eframe::egui;
pub use session::{ConnectionState, LiveMsg, RemoteSession};

/// eframe version this shell is built against. Keep in sync with Cargo.toml.
pub const EFRAME_VERSION: &str = "0.38";
/// egui version this shell is built against.
pub const EGUI_VERSION: &str = "0.38";

/// Crate version, surfaced in Settings -> About.
pub const UI_VERSION: &str = env!("CARGO_PKG_VERSION");
