//! rr-wui: the warp-router panel.
//!
//! A deliberately compact sibling of the AI gateway panel: one cold accent,
//! fewer surfaces, the egress map as the hero. It shares only the visual kit
//! (`rr-ui::theme`, `rr-ui::widgets`) and the blocking wrouter client; pages,
//! navigation and radar belong to this binary. The daemon stays a separate
//! process on its own port.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use rr_ui::app::{plan_renderer, prepare_renderer, print_renderer_plan, RendererChoice};
use rr_ui::egui::{
    self, Align, Align2, Color32, CornerRadius, FontFamily, FontId, Frame, Layout, Margin,
    RichText, Sense, Stroke, TextEdit, Ui, UiBuilder, Vec2,
};
use rr_ui::home::{window_active, window_visible, AMBIENT_FRAME};
use rr_ui::model::{PoolAccount, PoolBackend, PoolEndpoint, PoolSnapshot};
use rr_ui::pool_api::{PoolAction, PoolConnectionState, PoolMsg, PoolSession};
use rr_ui::theme::{self, Palette, PALETTE};
use rr_ui::widgets::dot;

pub mod tray;

const SIDEBAR: f32 = 192.0;
const CORNER: u8 = 7;
const REFRESH_INTERVAL: Duration = Duration::from_secs(3);
const RESPONSE_POLL: Duration = Duration::from_millis(250);
const BACKGROUND_POLL: Duration = Duration::from_millis(500);
const NOTICE_TTL: Duration = Duration::from_secs(12);

/// Cold graphite + steel accent: the same instrument family as the gateway
/// panel, but not its red clone. Red is reserved for failures here.
pub fn warp_palette() -> Palette {
    let mut p = PALETTE;
    // Same graphite base as the gateway panel: the two products must read as
    // one instrument family. Only the accent stays cold/steel on this side.
    p.bg = Color32::from_rgb(0x17, 0x18, 0x1c);
    p.paper = Color32::from_rgb(0x1b, 0x1c, 0x21);
    p.canvas = Color32::from_rgb(0x14, 0x15, 0x19);
    p.panel = Color32::from_rgb(0x1e, 0x1f, 0x24);
    p.panel_alt = Color32::from_rgb(0x24, 0x25, 0x2b);
    p.raised = Color32::from_rgb(0x2c, 0x2d, 0x34);
    p.stroke = Color32::from_rgb(0x35, 0x36, 0x3d);
    p.cell0 = Color32::from_rgb(0x25, 0x26, 0x2c);
    p.heat = [
        Color32::from_rgb(0x14, 0x2a, 0x31),
        Color32::from_rgb(0x1a, 0x3a, 0x44),
        Color32::from_rgb(0x22, 0x4d, 0x5a),
        Color32::from_rgb(0x2b, 0x61, 0x72),
        Color32::from_rgb(0x3a, 0x7e, 0x93),
    ];
    p.text = Color32::from_rgb(0xed, 0xef, 0xf2);
    p.dim = Color32::from_rgb(0xb6, 0xbc, 0xc5);
    p.faint = Color32::from_rgb(0x8a, 0x91, 0x9b);
    p.accent = Color32::from_rgb(0x6f, 0xb3, 0xc9);
    p.ok = Color32::from_rgb(0x76, 0xcf, 0x9c);
    p.warn = Color32::from_rgb(0xe2, 0xb4, 0x5c);
    p.err = Color32::from_rgb(0xe4, 0x68, 0x70);
    p.info = Color32::from_rgb(0x82, 0xb8, 0xd8);
    p.retry = Color32::from_rgb(0x82, 0xb8, 0xd8);
    p
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WScreen {
    Overview,
    Lanes,
    Accounts,
    Servers,
    Journal,
    Settings,
}

const SCREENS: [(WScreen, &str); 6] = [
    (WScreen::Overview, "Обзор"),
    (WScreen::Lanes, "Линии"),
    (WScreen::Accounts, "Аккаунты"),
    (WScreen::Servers, "Серверы"),
    (WScreen::Journal, "Журнал"),
    (WScreen::Settings, "Настройки"),
];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum LaneFilter {
    #[default]
    All,
    Up,
    Starting,
    Down,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum JournalTab {
    #[default]
    Activity,
    Daemon,
}

struct Notice {
    text: String,
    error: bool,
    at: Instant,
}

pub struct WarpApp {
    session: Option<PoolSession>,
    snap: Option<PoolSnapshot>,
    conn: PoolConnectionState,
    conn_detail: String,
    screen: WScreen,
    screen_started: Instant,
    started: Instant,
    search: String,
    lane_filter: LaneFilter,
    journal_tab: JournalTab,
    journal_errors_only: bool,
    endpoint: String,
    token_configured: bool,
    awaiting: bool,
    last_refresh: Instant,
    busy: bool,
    notice: Option<Notice>,
    account_count: u32,
    pool_size: usize,
    pool_size_loaded: bool,
    delete_confirm: Option<String>,
    demo: bool,
    tray: Option<tray::Tray>,
    quitting: bool,
}

impl WarpApp {
    pub fn new(base: impl Into<String>, token: impl Into<String>) -> Self {
        Self::build(base, token, false)
    }

    pub fn demo() -> Self {
        Self::build("http://127.0.0.1:18787", "", true)
    }

    fn build(base: impl Into<String>, token: impl Into<String>, demo: bool) -> Self {
        let base = base.into();
        let token = token.into();
        let token_configured = !token.is_empty();
        let session = if demo {
            None
        } else {
            PoolSession::spawn(base.clone(), token).ok()
        };
        // `PoolSession::spawn` queues the first refresh; wait for its reply.
        let initial_await = session.is_some();
        let snap = if demo { Some(demo_snapshot()) } else { None };
        let mut app = Self {
            session,
            snap,
            conn: if demo {
                PoolConnectionState::Connected
            } else {
                PoolConnectionState::Connecting
            },
            conn_detail: String::new(),
            screen: WScreen::Overview,
            screen_started: Instant::now(),
            started: Instant::now(),
            search: String::new(),
            lane_filter: LaneFilter::All,
            journal_tab: JournalTab::Activity,
            journal_errors_only: false,
            endpoint: base,
            token_configured,
            awaiting: initial_await,
            last_refresh: Instant::now(),
            busy: false,
            notice: None,
            account_count: 1,
            pool_size: 8,
            pool_size_loaded: false,
            delete_confirm: None,
            demo,
            tray: None,
            quitting: false,
        };
        if let Some(pool) = app.snap.as_ref().and_then(|snap| snap.pool.as_ref()) {
            app.pool_size = pool.size.max(1);
            app.pool_size_loaded = true;
        }
        app
    }

    /// Attach the native tray (Windows). Headless and non-Windows builds skip
    /// this; a missing tray must not disable the panel.
    pub fn attach_tray(&mut self, tray: Option<tray::Tray>) {
        self.tray = tray;
    }

    fn poll_tray(&mut self, ctx: &egui::Context) {
        if self.tray.is_none() {
            return;
        }
        // Standalone `wpanel` hosts create the tray before a frame exists;
        // keep the shared wake pointed at this window.
        tray::set_wake(ctx);
        let Some(tray) = self.tray.as_ref() else {
            return;
        };
        let show = tray.take_show();
        let test = tray.take_test();
        let quit = tray.quit_requested();
        if show {
            ctx.send_viewport_cmd(egui::ViewportCommand::Visible(true));
            ctx.send_viewport_cmd(egui::ViewportCommand::Focus);
            ctx.send_viewport_cmd(egui::ViewportCommand::Minimized(false));
        }
        if test {
            // WARP panel's Test item refreshes the pool snapshot, the same
            // "probe the backend now" role the AI panel's Test plays.
            if let Some(session) = &self.session {
                if session.request_refresh() {
                    self.awaiting = true;
                    self.last_refresh = Instant::now();
                }
            }
        }
        if quit {
            self.quitting = true;
            self.tray = None;
            ctx.send_viewport_cmd(egui::ViewportCommand::Close);
            return;
        }
        if !self.quitting && ctx.input(|i| i.viewport().close_requested()) {
            // Close-to-tray: the process and the API session stay alive; the
            // tray icon is the only way back. Quit is an explicit menu action.
            ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
            ctx.send_viewport_cmd(egui::ViewportCommand::Visible(false));
        }
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn screen(&self) -> WScreen {
        self.screen
    }

    pub fn set_screen(&mut self, screen: WScreen) {
        if self.screen != screen {
            self.screen_started = Instant::now();
        }
        self.screen = screen;
    }

    fn poll(&mut self, active: bool) {
        let Some(session) = &self.session else {
            return;
        };
        while let Some(msg) = session.try_recv() {
            match msg {
                PoolMsg::Snapshot(snapshot) => {
                    if !self.pool_size_loaded || self.snap.is_none() {
                        if let Some(pool) = &snapshot.pool {
                            self.pool_size = pool.size.max(1);
                            self.pool_size_loaded = true;
                        }
                    }
                    self.snap = Some(*snapshot);
                    self.awaiting = false;
                    self.last_refresh = Instant::now();
                }
                PoolMsg::Connection(state, detail) => {
                    self.conn = state;
                    self.conn_detail = detail;
                    // Connection states arrive before the snapshot, so only a
                    // stopped worker ends the wait; the snapshot clears it.
                    if state == PoolConnectionState::Stopped {
                        self.awaiting = false;
                    }
                }
                PoolMsg::ActionDone(action, result) => {
                    self.busy = false;
                    let name = action.name();
                    self.notice = Some(match result {
                        Ok(msg) => Notice {
                            text: format!("{name}: {msg}"),
                            error: false,
                            at: Instant::now(),
                        },
                        Err(err) => Notice {
                            text: format!("{name}: {err}"),
                            error: true,
                            at: Instant::now(),
                        },
                    });
                    // The worker refreshes automatically after every action;
                    // wait for that snapshot instead of queueing another fetch.
                    self.awaiting = true;
                    self.last_refresh = Instant::now();
                }
            }
        }
        if active && !self.awaiting && !self.busy && self.last_refresh.elapsed() >= REFRESH_INTERVAL
        {
            self.last_refresh = Instant::now();
            if session.request_refresh() {
                self.awaiting = true;
            } else {
                self.conn = PoolConnectionState::Stopped;
            }
        }
    }

    fn act(&mut self, action: PoolAction) {
        let Some(session) = &self.session else {
            self.notice = Some(Notice {
                text: format!("{}: демо-режим", action.name()),
                error: false,
                at: Instant::now(),
            });
            return;
        };
        if session.dispatch(action) {
            self.busy = true;
        } else {
            self.notice = Some(Notice {
                text: "wrouter command channel closed".to_owned(),
                error: true,
                at: Instant::now(),
            });
        }
    }

    fn reveal(&self) -> f32 {
        let t = (self.screen_started.elapsed().as_secs_f32() / 0.22).clamp(0.0, 1.0);
        1.0 - (1.0 - t).powi(3)
    }

    fn status(&self) -> Option<&rr_ui::model::WrouterStatus> {
        self.snap.as_ref().and_then(|snap| snap.status.as_ref())
    }

    fn backends(&self) -> &[PoolBackend] {
        self.snap
            .as_ref()
            .and_then(|snap| snap.pool.as_ref())
            .map(|pool| pool.backends.as_slice())
            .unwrap_or(&[])
    }

    fn accounts(&self) -> &[PoolAccount] {
        self.snap
            .as_ref()
            .map(|snap| snap.accounts.as_slice())
            .unwrap_or(&[])
    }

    fn servers(&self) -> &[PoolEndpoint] {
        self.snap
            .as_ref()
            .map(|snap| snap.servers.as_slice())
            .unwrap_or(&[])
    }

    fn up(&self) -> usize {
        self.backends().iter().filter(|lane| lane.up()).count()
    }

    fn total(&self) -> usize {
        self.backends().len()
    }

    fn serving(&self) -> usize {
        self.status()
            .map(|status| status.pool_active)
            .unwrap_or_else(|| self.up())
    }

    fn unique_prefixes(&self) -> usize {
        unique_prefix_count(self.backends())
    }

    fn spares(&self) -> usize {
        self.status()
            .map(|status| status.pool_size.saturating_sub(status.pool_active))
            .unwrap_or(0)
    }

    fn active_accounts(&self) -> usize {
        self.accounts()
            .iter()
            .filter(|account| account.active)
            .count()
    }
}

impl WarpApp {
    /// One frame of the panel. The native shell calls this from
    /// `eframe::App::ui`; the headless smoke test drives it with a bare
    /// `egui::Context::run_ui`.
    pub fn render_ui(&mut self, ui: &mut Ui) {
        let ctx = ui.ctx().clone();
        let active = window_active(&ctx);
        let visible = window_visible(&ctx);
        self.poll_tray(&ctx);
        self.poll(active);
        let p = warp_palette();
        theme::apply_with(&ctx, p);
        self.sidebar(ui, &p);
        egui::CentralPanel::default()
            .frame(
                Frame::new()
                    .fill(p.bg)
                    .inner_margin(Margin::symmetric(16, 12)),
            )
            .show(ui, |ui| {
                backdrop(ui, &p);
                let reveal = self.reveal();
                ui.scope(|ui| {
                    ui.set_opacity(reveal);
                    ui.add_space((1.0 - reveal) * 8.0);
                    egui::ScrollArea::vertical()
                        .id_salt("warp-page")
                        .auto_shrink([false, false])
                        .show(ui, |ui| match self.screen {
                            WScreen::Overview => self.overview(ui, &p),
                            WScreen::Lanes => self.lanes(ui, &p),
                            WScreen::Accounts => self.accounts_page(ui, &p),
                            WScreen::Servers => self.servers_page(ui, &p),
                            WScreen::Journal => self.journal_page(ui, &p),
                            WScreen::Settings => self.settings_page(ui, &p),
                        });
                });
            });
        self.schedule_repaint(&ctx, active, visible);
    }

    /// Schedule only the wakes this frame actually needs: ~6 fps while the
    /// radar/transition is animating, a short poll while a fetch or action is
    /// in flight, and one wake at the next refresh or notice deadline. A
    /// hidden/unfocused panel issues no new fetches or animation frames.
    fn schedule_repaint(&self, ctx: &egui::Context, active: bool, visible: bool) {
        if active {
            if self.screen_started.elapsed() < Duration::from_millis(220) {
                ctx.request_repaint_after(AMBIENT_FRAME);
            }
            if self.screen == WScreen::Overview {
                ctx.request_repaint_after(AMBIENT_FRAME);
            }
            if self.awaiting || self.busy {
                ctx.request_repaint_after(RESPONSE_POLL);
            }
            if let Some(notice) = &self.notice {
                let elapsed = notice.at.elapsed();
                if elapsed < NOTICE_TTL {
                    ctx.request_repaint_after(NOTICE_TTL - elapsed);
                }
            }
            if self.session.is_some() && !self.awaiting && !self.busy {
                let wait = REFRESH_INTERVAL.saturating_sub(self.last_refresh.elapsed());
                ctx.request_repaint_after(wait.max(Duration::from_millis(1)));
            }
        } else {
            if visible && self.awaiting {
                // Drain the one in-flight reply at low cadence; no new fetches are
                // started until the window is focused again.
                ctx.request_repaint_after(BACKGROUND_POLL);
            }
            if self.tray.is_some() {
                // Hidden/minimized windows must still service tray actions.
                ctx.request_repaint_after(BACKGROUND_POLL);
            }
        }
    }

    fn sidebar(&mut self, ui: &mut Ui, p: &Palette) {
        let mut target = self.screen;
        egui::Panel::left("warp-nav")
            .exact_size(SIDEBAR)
            .resizable(false)
            .frame(Frame::new().fill(p.panel).inner_margin(Margin {
                left: 10,
                right: 10,
                top: 14,
                bottom: 10,
            }))
            .show(ui, |ui| {
                let full = ui.max_rect();
                ui.painter().rect_filled(full, CornerRadius::ZERO, p.panel);
                ui.painter().vline(
                    full.right() - 0.5,
                    full.y_range(),
                    Stroke::new(1.0, p.stroke),
                );
                ui.add_space(5.0);
                ui.horizontal(|ui| {
                    ui.add_space(6.0);
                    let (mark, _) = ui.allocate_exact_size(Vec2::new(25.0, 34.0), Sense::hover());
                    let logo = egui::Rect::from_min_size(
                        egui::pos2(mark.left(), mark.top() + 4.5),
                        Vec2::splat(25.0),
                    );
                    ui.painter()
                        .rect_filled(logo, CornerRadius::same(7), p.accent);
                    ui.painter()
                        .circle_stroke(logo.center(), 6.2, Stroke::new(2.4, p.panel));
                    ui.add_space(8.0);
                    ui.vertical(|ui| {
                        ui.spacing_mut().item_spacing.y = 0.0;
                        ui.label(
                            RichText::new("OmniGate")
                                .font(theme::semibold(14.0))
                                .color(p.text),
                        );
                        ui.add_space(4.0);
                        ui.label(
                            RichText::new("WARP EGRESS")
                                .size(8.5)
                                .monospace()
                                .color(p.faint),
                        );
                    });
                });
                ui.add_space(22.0);
                for (screen, label) in SCREENS {
                    let selected = self.screen == screen;
                    let (rect, response) = ui
                        .allocate_exact_size(Vec2::new(ui.available_width(), 32.0), Sense::click());
                    if selected {
                        ui.painter().rect_filled(
                            rect,
                            CornerRadius::same(6),
                            p.accent.gamma_multiply(0.20),
                        );
                        ui.painter().rect_stroke(
                            rect,
                            CornerRadius::same(6),
                            Stroke::new(1.0, p.accent.gamma_multiply(0.35)),
                            egui::StrokeKind::Inside,
                        );
                        ui.painter().rect_filled(
                            egui::Rect::from_min_size(rect.min, Vec2::new(2.5, rect.height())),
                            CornerRadius::same(1),
                            p.accent,
                        );
                    } else if response.hovered() {
                        ui.painter()
                            .rect_filled(rect, CornerRadius::same(6), p.panel_alt);
                    }
                    let color = if selected {
                        p.text
                    } else if response.hovered() {
                        p.text
                    } else {
                        p.dim
                    };
                    nav_icon(
                        ui.painter(),
                        rect,
                        screen,
                        if selected { p.accent } else { p.faint },
                    );
                    ui.painter().text(
                        egui::pos2(rect.left() + 38.0, rect.center().y),
                        Align2::LEFT_CENTER,
                        label,
                        FontId::new(12.5, FontFamily::Proportional),
                        color,
                    );
                    if response.clicked() {
                        target = screen;
                    }
                    ui.add_space(1.0);
                }
                ui.add_space(14.0);
                ui.label(
                    RichText::new("СОСТОЯНИЕ ПУЛА")
                        .size(9.0)
                        .monospace()
                        .color(p.accent),
                );
                ui.add_space(4.0);
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(format!("живых {} / {}", self.up(), self.total()))
                            .size(19.0)
                            .monospace()
                            .strong()
                            .color(if self.up() == 0 {
                                p.err
                            } else if self.up() < self.total() {
                                p.warn
                            } else {
                                p.ok
                            }),
                    );
                    ui.label(RichText::new("линий").size(9.0).monospace().color(p.faint));
                });
                let (meter, _) =
                    ui.allocate_exact_size(Vec2::new(ui.available_width(), 4.0), Sense::hover());
                ui.painter().rect_filled(meter, 2.0, p.stroke);
                let total = self.total().max(1);
                let alive = self.up().min(total);
                if alive > 0 {
                    ui.painter().rect_filled(
                        egui::Rect::from_min_size(
                            meter.min,
                            Vec2::new(meter.width() * alive as f32 / total as f32, 4.0),
                        ),
                        2.0,
                        p.accent,
                    );
                }
                ui.add_space(4.0);
                let status = self.status().cloned();
                ui.label(
                    RichText::new(format!(
                        "{} префиксов · {} ms",
                        self.unique_prefixes(),
                        status
                            .as_ref()
                            .map(|s| s.latency_ms.to_string())
                            .unwrap_or_else(|| "—".to_owned())
                    ))
                    .size(9.0)
                    .monospace()
                    .color(p.faint),
                );
                ui.add_space(4.0);
                if let Some(status) = status.as_ref() {
                    ui.label(
                        RichText::new(format!(
                            "ротация {} · {} с",
                            rotation_text(&status.pool_rotation),
                            status.rotate_interval_s
                        ))
                        .size(9.0)
                        .monospace()
                        .color(p.faint),
                    );
                }
                ui.with_layout(Layout::bottom_up(Align::Min), |ui| {
                    ui.add_space(2.0);
                    ui.label(
                        RichText::new(format!(
                            "v0.1.0 · {}",
                            if self.demo { "демо" } else { "живой" }
                        ))
                        .size(9.0)
                        .monospace()
                        .color(p.faint),
                    );
                    ui.add_space(4.0);
                    ui.horizontal(|ui| {
                        dot(
                            ui,
                            match self.conn {
                                PoolConnectionState::Connected => p.ok,
                                PoolConnectionState::Partial => p.warn,
                                PoolConnectionState::Connecting => p.info,
                                _ => p.err,
                            },
                            2.6,
                        );
                        ui.label(
                            RichText::new(format!(
                                "{} {} / {}",
                                conn_label(self.conn),
                                self.up(),
                                self.total()
                            ))
                            .size(9.0)
                            .monospace()
                            .color(p.dim),
                        );
                    });
                    ui.add_space(1.0);
                    ui.label(
                        RichText::new(format!("уникальных /64 · {}", self.unique_prefixes()))
                            .size(9.0)
                            .monospace()
                            .color(p.faint),
                    );
                    ui.add_space(6.0);
                    self.sidebar_exit(ui, p);
                });
            });
        self.set_screen(target);
    }

    fn sidebar_exit(&self, ui: &mut Ui, p: &Palette) {
        let Some(status) = self.status() else {
            return;
        };
        Frame::new()
            .fill(p.panel_alt)
            .corner_radius(CornerRadius::same(6))
            .inner_margin(Margin::symmetric(9, 8))
            .show(ui, |ui| {
                // The sidebar footer is laid out bottom-up; a Frame otherwise
                // inherits that direction and paints "АКТИВНЫЙ ВЫХОД" after
                // the address instead of above it.
                ui.with_layout(Layout::top_down(Align::Min), |ui| {
                    ui.set_width(150.0);
                    ui.label(RichText::new("АКТИВНЫЙ ВЫХОД").size(8.8).color(p.faint));
                    ui.add_space(2.0);
                    ui.label(
                        RichText::new(prefix64(&status.public_ip))
                            .size(9.5)
                            .monospace()
                            .color(p.text),
                    );
                    ui.add_space(2.0);
                    ui.label(
                        RichText::new(format!("socks · {}", dash(&status.socks_addr)))
                            .size(8.5)
                            .monospace()
                            .color(p.faint),
                    );
                    ui.add_space(4.0);
                    ui.horizontal(|ui| {
                        ui.label(
                            RichText::new(dash(&status.colo))
                                .size(8.5)
                                .monospace()
                                .color(p.accent),
                        );
                        ui.label(
                            RichText::new(format!("· {}", mode_text(&status.mode)))
                                .size(8.5)
                                .monospace()
                                .color(p.faint),
                        );
                    });
                });
            });
    }

    fn header(&self, ui: &mut Ui, p: &Palette, section: &str, title: &str, sub: &str) {
        ui.horizontal(|ui| {
            ui.vertical(|ui| {
                ui.label(
                    RichText::new(format!("WARP EGRESS · {section}"))
                        .size(9.5)
                        .color(p.accent),
                );
                ui.add_space(1.0);
                ui.label(RichText::new(title).size(22.0).strong().color(p.text));
                ui.add_space(1.0);
                ui.label(RichText::new(sub).size(11.0).color(p.faint));
            });
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                let (text, color) = self.conn_badge();
                pill(ui, text, color);
                if self.busy {
                    ui.spinner();
                }
                let mode = self
                    .status()
                    .map(|status| status.mode.as_str())
                    .unwrap_or("proxy");
                pill(
                    ui,
                    if mode.eq_ignore_ascii_case("vpn") {
                        "VPN"
                    } else {
                        "ПРОКСИ"
                    },
                    p.info,
                );
                ui.add_space(4.0);
                ui.label(
                    RichText::new(format!(
                        "{} · wrouter {}",
                        self.endpoint,
                        self.status().map(|s| s.version.as_str()).unwrap_or("0.1.0")
                    ))
                    .size(9.0)
                    .monospace()
                    .color(p.faint),
                );
            });
        });
        if let Some(notice) = &self.notice {
            if notice.at.elapsed() < Duration::from_secs(12) {
                ui.add_space(3.0);
                ui.label(
                    RichText::new(&notice.text)
                        .size(9.5)
                        .monospace()
                        .color(if notice.error { p.err } else { p.ok }),
                );
            }
        }
        if !self.conn_detail.is_empty() && self.conn == PoolConnectionState::Unavailable {
            ui.add_space(3.0);
            ui.label(
                RichText::new(&self.conn_detail)
                    .size(9.5)
                    .monospace()
                    .color(p.err),
            );
        }
        ui.add_space(10.0);
    }

    fn conn_badge(&self) -> (&'static str, Color32) {
        let p = warp_palette();
        if self.demo {
            return ("ДЕМО", p.warn);
        }
        match self.conn {
            PoolConnectionState::Connected => ("ЖИВОЙ", p.ok),
            PoolConnectionState::Partial => ("ЧАСТИЧНО", p.warn),
            PoolConnectionState::Connecting => ("СИНХ", p.info),
            PoolConnectionState::Unavailable => ("НЕТ", p.err),
            PoolConnectionState::Stopped => ("СТОП", p.faint),
        }
    }

    fn overview(&mut self, ui: &mut Ui, p: &Palette) {
        self.header(
            ui,
            p,
            "01",
            "Пул egress",
            "WARP-линии, префиксы /64 и ротация в одном контуре",
        );
        stat_strip(self, ui, p);
        ui.add_space(8.0);
        self.hero(ui, p);
        ui.add_space(8.0);
        self.bottom_split(ui, p);
        page_footer_bottom(ui, p, self);
    }

    fn hero(&mut self, ui: &mut Ui, p: &Palette) {
        surface(ui, p, |ui| {
            let width = ui.available_width();
            let left_w = ((width - 22.0) * 0.58).max(320.0);
            ui.allocate_ui_with_layout(
                Vec2::new(width, 288.0),
                Layout::left_to_right(Align::Min),
                |ui| {
                    ui.allocate_ui_with_layout(
                        Vec2::new(left_w, 288.0),
                        Layout::top_down(Align::Min),
                        |ui| {
                            section_row(
                                ui,
                                p,
                                "КАРТА ВЫХОДОВ",
                                &format!(
                                    "{} линий · {} префиксов /64 · {} регионов",
                                    self.up(),
                                    self.unique_prefixes(),
                                    colo_counts(self.backends()).len()
                                ),
                            );
                            radar(ui, p, self.backends(), self.started.elapsed().as_secs_f32());
                            state_stack(ui, p, self.backends());
                        },
                    );
                    let sep_x = ui.cursor().left() + 6.0;
                    ui.add_space(12.0);
                    let right_w = ui.available_width();
                    ui.allocate_ui_with_layout(
                        Vec2::new(right_w, 288.0),
                        Layout::top_down(Align::Min),
                        |ui| {
                            section_row(ui, p, "ТЕКУЩИЙ ВЫХОД", "активный WARP");
                            let status = self.status().cloned().unwrap_or_default();
                            ui.add_space(2.0);
                            ui.horizontal(|ui| {
                                ui.label(
                                    RichText::new(truncate(&status.public_ip, 30))
                                        .size(11.5)
                                        .monospace()
                                        .color(p.text),
                                );
                                ui.add_space(6.0);
                                dot(ui, if status.warp_on { p.ok } else { p.warn }, 2.8);
                                ui.label(
                                    RichText::new(if status.warp_on {
                                        "WARP активен"
                                    } else {
                                        "WARP неактивен"
                                    })
                                    .size(9.2)
                                    .monospace()
                                    .color(if status.warp_on { p.ok } else { p.warn }),
                                );
                            });
                            ui.add_space(8.0);
                            let gap = 14.0;
                            let col_w = ((ui.available_width() - gap) * 0.5).max(160.0);
                            ui.horizontal_top(|ui| {
                                ui.allocate_ui_with_layout(
                                    Vec2::new(col_w, 100.0),
                                    Layout::top_down(Align::Min),
                                    |ui| {
                                        kvw(ui, p, "COLO", dash(&status.colo), 62.0);
                                        kvw(ui, p, "Сервер", dash(&status.server), 62.0);
                                        kvw(ui, p, "SOCKS", dash(&status.socks_addr), 62.0);
                                        kvw(ui, p, "HTTP", dash(&status.http_addr), 62.0);
                                        kvw(
                                            ui,
                                            p,
                                            "Задержка",
                                            &if status.latency_ms > 0 {
                                                format!("{} ms", status.latency_ms)
                                            } else {
                                                "—".to_owned()
                                            },
                                            62.0,
                                        );
                                    },
                                );
                                ui.add_space(gap);
                                ui.allocate_ui_with_layout(
                                    Vec2::new(ui.available_width(), 100.0),
                                    Layout::top_down(Align::Min),
                                    |ui| {
                                        kvw(
                                            ui,
                                            p,
                                            "Пул",
                                            &format!(
                                                "{} / {}",
                                                self.serving(),
                                                self.spares() + self.serving()
                                            ),
                                            62.0,
                                        );
                                        kvw(
                                            ui,
                                            p,
                                            "Префиксы",
                                            &format!("{}", self.unique_prefixes()),
                                            62.0,
                                        );
                                        kvw(
                                            ui,
                                            p,
                                            "Аккаунты",
                                            &format!(
                                                "{} / {}",
                                                self.active_accounts(),
                                                self.accounts().len()
                                            ),
                                            62.0,
                                        );
                                        kvw(
                                            ui,
                                            p,
                                            "Стратегия",
                                            rotation_text(&status.pool_rotation),
                                            62.0,
                                        );
                                        kvw(
                                            ui,
                                            p,
                                            "Аптайм",
                                            &format!(
                                                "{} мин",
                                                self.started.elapsed().as_secs() / 60
                                            ),
                                            62.0,
                                        );
                                    },
                                );
                            });
                            ui.add_space(8.0);
                            section_row(
                                ui,
                                p,
                                "КАНАЛ",
                                &format!(
                                    "identity · обновлено {:.0} с",
                                    self.last_refresh.elapsed().as_secs_f64()
                                ),
                            );
                            let active_account = self
                                .snap
                                .as_ref()
                                .map(|snap| snap.active_account.clone())
                                .unwrap_or_default();
                            kvw(ui, p, "Протокол", "MASQUE · WARP", 62.0);
                            kvw(
                                ui,
                                p,
                                "Аккаунт",
                                &if active_account.is_empty() {
                                    "—".to_owned()
                                } else {
                                    truncate(&active_account, 24)
                                },
                                62.0,
                            );
                            // Keep the caption and the actions in normal
                            // top-down order and push them to the bottom of
                            // the column with a computed spacer. A bottom_up
                            // layout painted the buttons over the account KV
                            // row and clipped the caption against the border.
                            let footer_top = ui.max_rect().bottom() - 50.0;
                            if ui.cursor().top() < footer_top {
                                ui.add_space(footer_top - ui.cursor().top());
                            }
                            ui.label(
                                RichText::new(format!(
                                    "аккаунтов: {} · {} префиксов /64",
                                    self.accounts().len(),
                                    self.unique_prefixes()
                                ))
                                .size(8.4)
                                .monospace()
                                .color(p.faint),
                            );
                            ui.add_space(4.0);
                            ui.horizontal(|ui| {
                                if text_button(ui, p, "Ротация") {
                                    self.act(PoolAction::RotatePool);
                                }
                                if text_button(ui, p, "+ Новый туннель") {
                                    self.act(PoolAction::RetunnelPool);
                                }
                            });
                        },
                    );
                    ui.painter().vline(
                        sep_x,
                        egui::Rangef::new(ui.max_rect().top() + 2.0, ui.max_rect().bottom() - 2.0),
                        Stroke::new(1.0, p.stroke),
                    );
                },
            );
        });
    }

    fn bottom_split(&mut self, ui: &mut Ui, p: &Palette) {
        // The Go home page keeps the lower half as two unboxed columns:
        // section captions with a hairline, rows directly on the graphite
        // surface. A second card around these rows made the panel feel like a
        // dashboard of cards instead of one instrument.
        let width = ui.available_width();
        let left_w = (width - 22.0) * 0.58;
        let mut go_lanes = false;
        let mut go_journal = false;
        ui.allocate_ui_with_layout(
            Vec2::new(width, 226.0),
            Layout::left_to_right(Align::Min),
            |ui| {
                ui.allocate_ui_with_layout(
                    Vec2::new(left_w, 226.0),
                    Layout::top_down(Align::Min),
                    |ui| {
                        let shown = 8;
                        let visible = self.up().min(shown);
                        stripe_head(
                            ui,
                            p,
                            "ЛИНИИ",
                            &format!(
                                "показано {visible} · живых {} · {} всего",
                                self.up(),
                                self.total()
                            ),
                        );
                        let mut lanes: Vec<&PoolBackend> =
                            self.backends().iter().filter(|lane| lane.up()).collect();
                        lanes.sort_by_key(|lane| lane.latency_ms);
                        if lanes.is_empty() {
                            empty_line(ui, p, "живых линий нет");
                        }
                        // Eight 18 px rows at the default 4 px gap plus the
                        // section and the "all lanes" button overflow the
                        // 226 px card by 10 px, which painted the button on
                        // top of the eighth row. Two px keeps the row airy
                        // and leaves the button its own line.
                        ui.scope(|ui| {
                            ui.spacing_mut().item_spacing.y = 2.0;
                            for lane in lanes.iter().take(shown) {
                                mini_lane(ui, p, lane);
                            }
                        });
                        ui.with_layout(Layout::bottom_up(Align::Min), |ui| {
                            if text_button(ui, p, "все линии →") {
                                go_lanes = true;
                            }
                        });
                    },
                );
                let sep_x = ui.cursor().left() + 6.0;
                ui.add_space(12.0);
                ui.allocate_ui_with_layout(
                    Vec2::new(ui.available_width(), 226.0),
                    Layout::top_down(Align::Min),
                    |ui| {
                        let errors = self
                            .snap
                            .as_ref()
                            .map(|snap| snap.activity.iter().filter(|row| !row.ok).count())
                            .unwrap_or(0);
                        stripe_head(
                            ui,
                            p,
                            "СОБЫТИЯ",
                            &format!("{errors} {}", error_word(errors)),
                        );
                        let rows: Vec<_> = self
                            .snap
                            .as_ref()
                            .map(|snap| snap.activity.iter().rev().take(7).collect())
                            .unwrap_or_default();
                        if rows.is_empty() {
                            empty_line(ui, p, "активности пока нет");
                        }
                        ui.scope(|ui| {
                            ui.spacing_mut().item_spacing.y = 2.0;
                            for entry in rows {
                                let (rect, _) = ui.allocate_exact_size(
                                    Vec2::new(ui.available_width(), 18.0),
                                    Sense::hover(),
                                );
                                draw_text(ui, rect, 0.0, &clock_time(&entry.time), 8.8, p.faint);
                                ui.painter().circle_filled(
                                    egui::pos2(rect.left() + 56.0, rect.center().y),
                                    2.2,
                                    if entry.ok { p.ok } else { p.err },
                                );
                                draw_text(ui, rect, 66.0, &truncate(&entry.action, 18), 8.8, p.dim);
                                draw_text(
                                    ui,
                                    rect,
                                    186.0,
                                    &truncate(&entry.detail, 34),
                                    8.8,
                                    p.faint,
                                );
                                if !entry.err.is_empty() {
                                    draw_text_right(
                                        ui,
                                        rect,
                                        4.0,
                                        &truncate(&entry.err, 24),
                                        8.4,
                                        p.err,
                                    );
                                }
                            }
                        });
                        ui.with_layout(Layout::bottom_up(Align::Min), |ui| {
                            if text_button(ui, p, "журнал →") {
                                go_journal = true;
                            }
                        });
                    },
                );
                ui.painter().vline(
                    sep_x,
                    egui::Rangef::new(ui.max_rect().top() + 2.0, ui.max_rect().bottom() - 2.0),
                    Stroke::new(1.0, p.stroke),
                );
            },
        );
        if go_lanes {
            self.set_screen(WScreen::Lanes);
        }
        if go_journal {
            self.set_screen(WScreen::Journal);
        }
    }

    fn lanes(&mut self, ui: &mut Ui, p: &Palette) {
        self.header(
            ui,
            p,
            "02",
            "Линии и префиксы",
            "каждая линия — отдельный туннель; слабый префикс уходит в перерисовку",
        );
        ui.horizontal_wrapped(|ui| {
            ui.label(RichText::new("ФИЛЬТР").size(8.5).color(p.faint));
            for (filter, label, count) in [
                (LaneFilter::All, "все", self.total()),
                (LaneFilter::Up, "живых", self.up()),
                (
                    LaneFilter::Starting,
                    "запуск",
                    self.backends()
                        .iter()
                        .filter(|lane| lane.state.eq_ignore_ascii_case("starting"))
                        .count(),
                ),
                (
                    LaneFilter::Down,
                    "мертвых",
                    self.total()
                        - self.up()
                        - self
                            .backends()
                            .iter()
                            .filter(|lane| lane.state.eq_ignore_ascii_case("starting"))
                            .count(),
                ),
            ] {
                let selected = self.lane_filter == filter;
                if chip(ui, p, &format!("{label} {count}"), selected) {
                    self.lane_filter = filter;
                }
            }
            ui.add_space(4.0);
            ui.add(
                TextEdit::singleline(&mut self.search)
                    .hint_text("ip · /64 · colo · endpoint")
                    .desired_width(210.0),
            );
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                if text_button(ui, p, "Ротация пула") {
                    self.act(PoolAction::RotatePool);
                }
                ui.label(
                    RichText::new(format!("живых {} / {}", self.up(), self.total()))
                        .size(9.0)
                        .monospace()
                        .color(p.faint),
                );
            });
        });
        ui.add_space(6.0);
        let q = self.search.trim().to_ascii_lowercase();
        let backends: Vec<PoolBackend> = self
            .backends()
            .iter()
            .filter(|lane| {
                let state_match = match self.lane_filter {
                    LaneFilter::All => true,
                    LaneFilter::Up => lane.up(),
                    LaneFilter::Starting => lane.state.eq_ignore_ascii_case("starting"),
                    LaneFilter::Down => !lane.up() && !lane.state.eq_ignore_ascii_case("starting"),
                };
                let text_match = q.is_empty()
                    || lane.public_ip.to_ascii_lowercase().contains(&q)
                    || prefix64(&lane.public_ip).to_ascii_lowercase().contains(&q)
                    || lane.colo.to_ascii_lowercase().contains(&q)
                    || lane.endpoint.to_ascii_lowercase().contains(&q)
                    || lane.http_addr.to_ascii_lowercase().contains(&q);
                state_match && text_match
            })
            .cloned()
            .collect();
        surface(ui, p, |ui| {
            lane_header(ui, p);
            let height = (backends.len() as f32 * 28.0 + 16.0).clamp(90.0, 560.0);
            egui::ScrollArea::vertical()
                .id_salt("lane-table")
                .max_height(height)
                .auto_shrink([false, false])
                .show(ui, |ui| {
                    ui.spacing_mut().item_spacing.y = 0.0;
                    if backends.is_empty() {
                        ui.add_space(14.0);
                        empty_line(ui, p, "линий под этот фильтр нет");
                        ui.add_space(14.0);
                    }
                    for (index, lane) in backends.iter().enumerate() {
                        if lane_row(ui, p, index, lane) {
                            self.act(PoolAction::RedrawLane {
                                id: lane.id.clone(),
                            });
                        }
                    }
                });
            ui.add_space(4.0);
            ui.label(
                RichText::new(format!(
                    "показано {} · живых {} · вне пула {}",
                    backends.len(),
                    self.up(),
                    self.total().saturating_sub(self.up())
                ))
                .size(8.5)
                .monospace()
                .color(p.faint),
            );
        });
        let groups = prefix_groups(self.backends());
        if !groups.is_empty() {
            ui.add_space(8.0);
            surface(ui, p, |ui| {
                let dupes: usize = groups.iter().map(|group| group.1.saturating_sub(1)).sum();
                // Three columns of four rows fit 12 prefixes in the same
                // 139 px card; two columns of six clipped the last two.
                let columns = 3;
                let per_column = 4;
                let shown = groups.len().min(per_column * columns);
                section_row(
                    ui,
                    p,
                    "ПРЕФИКСЫ /64",
                    &format!("{} из {} · {} дублей", shown, groups.len(), dupes),
                );
                let divider_top = ui.cursor().top();
                let divider_left = ui.cursor().left();
                let divider_width = ui.available_width();
                let col_w = divider_width / columns as f32;
                let (header, _) =
                    ui.allocate_exact_size(Vec2::new(divider_width, 14.0), Sense::hover());
                for column in 0..columns {
                    let left = column as f32 * col_w + 6.0;
                    let right = left + col_w - 12.0;
                    ui.painter().text(
                        egui::pos2(header.left() + left, header.center().y),
                        Align2::LEFT_CENTER,
                        "ПРЕФИКС",
                        FontId::new(8.8, FontFamily::Monospace),
                        p.dim,
                    );
                    for (text, x) in [
                        ("ЛИН", right - 96.0),
                        ("ЖИВ", right - 64.0),
                        ("ЛУЧШИЙ", right),
                    ] {
                        ui.painter().text(
                            egui::pos2(header.left() + x, header.center().y),
                            Align2::RIGHT_CENTER,
                            text,
                            FontId::new(8.8, FontFamily::Monospace),
                            p.dim,
                        );
                    }
                }
                for row in 0..per_column {
                    let (rect, _) =
                        ui.allocate_exact_size(Vec2::new(divider_width, 17.0), Sense::hover());
                    for index in 0..columns {
                        let left = index as f32 * col_w + 6.0;
                        let right = left + col_w - 12.0;
                        let group = index * per_column + row;
                        let Some((prefix, total, up, best)) = groups.get(group) else {
                            continue;
                        };
                        draw_text(ui, rect, left, prefix, 8.6, p.text);
                        for (text, x, color) in [
                            (format!("{total}×"), right - 96.0, p.faint),
                            (
                                up.to_string(),
                                right - 64.0,
                                if *up == 0 { p.err } else { p.ok },
                            ),
                            (
                                if *best > 0 {
                                    format!("{best} ms")
                                } else {
                                    "—".to_owned()
                                },
                                right,
                                if *best > 0 { p.text } else { p.faint },
                            ),
                        ] {
                            ui.painter().text(
                                egui::pos2(rect.left() + x, rect.center().y),
                                Align2::RIGHT_CENTER,
                                text,
                                FontId::new(8.5, FontFamily::Monospace),
                                color,
                            );
                        }
                    }
                }
                for column in 1..columns {
                    let x = divider_left + divider_width * column as f32 / columns as f32;
                    ui.painter().vline(
                        x,
                        egui::Rangef::new(divider_top, ui.cursor().top() - 2.0),
                        Stroke::new(1.0, p.stroke),
                    );
                }
            });
        }
        page_footer_bottom(ui, p, self);
    }

    fn accounts_page(&mut self, ui: &mut Ui, p: &Palette) {
        self.header(
            ui,
            p,
            "03",
            "Аккаунты WARP",
            "активный аккаунт задаёт туннель; смена аккаунта — новый /64",
        );
        let accounts = self.accounts().to_vec();
        let active = self
            .snap
            .as_ref()
            .map(|snap| snap.active_account.clone())
            .unwrap_or_default();
        let public_prefix = self
            .status()
            .map(|status| prefix64(&status.public_ip))
            .unwrap_or_default();
        ui.horizontal(|ui| {
            let create = egui::Button::new(
                RichText::new("Создать")
                    .size(9.5)
                    .monospace()
                    .color(p.bg)
                    .strong(),
            )
            .fill(p.accent)
            .stroke(Stroke::new(1.0, p.accent));
            if ui.add(create).clicked() {
                self.act(PoolAction::CreateAccounts {
                    count: self.account_count,
                    delay_s: 1,
                });
            }
            ui.add_space(4.0);
            ui.label(
                RichText::new("КОЛИЧЕСТВО")
                    .size(8.5)
                    .monospace()
                    .color(p.faint),
            );
            ui.add(
                egui::DragValue::new(&mut self.account_count)
                    .range(1..=20)
                    .speed(1.0)
                    .suffix(" шт"),
            );
            ui.add_space(4.0);
            if text_button(ui, p, "Сменить IP") {
                self.act(PoolAction::SwapIp);
            }
            ui.label(
                RichText::new("смена аккаунта = новый /64")
                    .size(8.5)
                    .monospace()
                    .color(p.faint),
            );
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.label(
                    RichText::new(format!(
                        "{}/{} активно",
                        accounts.iter().filter(|a| a.active).count(),
                        accounts.len()
                    ))
                    .size(9.0)
                    .monospace()
                    .color(p.faint),
                );
            });
        });
        ui.add_space(6.0);
        surface(ui, p, |ui| {
            account_header(ui, p);
            let height = (accounts.len() as f32 * 34.0 + 6.0).clamp(80.0, 520.0);
            egui::ScrollArea::vertical()
                .id_salt("account-table")
                .max_height(height)
                .auto_shrink([false, false])
                .show(ui, |ui| {
                    ui.spacing_mut().item_spacing.y = 0.0;
                    if accounts.is_empty() {
                        ui.add_space(20.0);
                        empty_line(ui, p, "аккаунтов нет — создайте первый");
                        ui.add_space(20.0);
                    }
                    for account in &accounts {
                        let is_active = account.active || account.id == active;
                        match account_row(
                            ui,
                            p,
                            account,
                            is_active,
                            if is_active { &public_prefix } else { "" },
                        ) {
                            AccountAction::Activate(id) => {
                                self.act(PoolAction::SetActive { id });
                            }
                            AccountAction::Delete(id) => {
                                if self.delete_confirm.as_deref() == Some(id.as_str()) {
                                    self.delete_confirm = None;
                                    self.act(PoolAction::DeleteAccount { id });
                                } else {
                                    self.delete_confirm = Some(id);
                                }
                            }
                            AccountAction::None => {}
                        }
                    }
                });
        });
        if let Some(status) = self.status() {
            ui.add_space(8.0);
            surface(ui, p, |ui| {
                section_row(ui, p, "АКТИВНАЯ ИДЕНТИЧНОСТЬ", "текущая identity");
                ui.columns(2, |columns| {
                    let active_account = accounts.iter().find(|account| account.active);
                    kv(
                        &mut columns[0],
                        p,
                        "Аккаунт",
                        active_account
                            .map(|account| account.id.as_str())
                            .unwrap_or(active.as_str()),
                    );
                    kv(
                        &mut columns[0],
                        p,
                        "Виртуальный IP",
                        active_account
                            .map(|account| account.virtual_ip.as_str())
                            .unwrap_or("—"),
                    );
                    kv_atom(&mut columns[0], p, "Состояние", "АКТИВЕН", p.ok);
                    kv(&mut columns[1], p, "IP WARP", &status.public_ip);
                    kv(&mut columns[1], p, "Сеть /64", &prefix64(&status.public_ip));
                    kv(
                        &mut columns[1],
                        p,
                        "Задержка",
                        &format!("{} ms", status.latency_ms),
                    );
                });
                ui.add_space(5.0);
                ui.label(
                    RichText::new("пул подхватывает новый /64 автоматически")
                        .size(9.0)
                        .color(p.faint),
                );
                ui.add_space(8.0);
                ui.painter().hline(
                    ui.max_rect().x_range(),
                    ui.cursor().top(),
                    Stroke::new(1.0, p.stroke.gamma_multiply(0.7)),
                );
                ui.add_space(6.0);
                section_row(ui, p, "ПОСЛЕДНИЕ", "аккаунты + пул");
                let rows: Vec<_> = self
                    .snap
                    .as_ref()
                    .map(|snap| {
                        snap.activity
                            .iter()
                            .rev()
                            .filter(|entry| entry.action.starts_with("accounts."))
                            .take(6)
                            .collect()
                    })
                    .unwrap_or_default();
                for entry in rows {
                    let (rect, _) = ui
                        .allocate_exact_size(Vec2::new(ui.available_width(), 20.0), Sense::hover());
                    draw_text(ui, rect, 2.0, &clock_time(&entry.time), 8.6, p.faint);
                    ui.painter().circle_filled(
                        egui::pos2(rect.left() + 76.0, rect.center().y),
                        2.2,
                        if entry.ok { p.ok } else { p.err },
                    );
                    draw_text(ui, rect, 88.0, &entry.action, 8.8, p.text);
                    draw_text(ui, rect, 300.0, &truncate(&entry.detail, 96), 8.6, p.dim);
                    draw_text_right(
                        ui,
                        rect,
                        4.0,
                        if entry.ok { "ok" } else { "err" },
                        8.6,
                        if entry.ok { p.ok } else { p.err },
                    );
                }
                ui.add_space(8.0);
                ui.painter().hline(
                    ui.max_rect().x_range(),
                    ui.cursor().top(),
                    Stroke::new(1.0, p.stroke.gamma_multiply(0.7)),
                );
                ui.add_space(6.0);
                section_row(ui, p, "ПРАВИЛА", "контракт identity");
                for (color, text) in [
                    (p.ok, "1 аккаунт = 1 WARP identity и отдельный /64"),
                    (
                        p.info,
                        "смена IP пересоздаёт туннель, старый /64 уходит из пула",
                    ),
                    (p.warn, "удаление аккаунта возвращает его линии в общий пул"),
                ] {
                    ui.horizontal(|ui| {
                        dot(ui, color, 2.4);
                        ui.label(RichText::new(text).size(9.0).monospace().color(p.dim));
                    });
                }
            });
        }
        if let Some(id) = &self.delete_confirm {
            ui.add_space(4.0);
            ui.label(
                RichText::new(format!(
                    "удаление {}: нажмите «Удалить» ещё раз",
                    truncate(id, 18)
                ))
                .size(9.5)
                .monospace()
                .color(p.warn),
            );
        }
        page_footer_bottom(ui, p, self);
    }

    fn servers_page(&mut self, ui: &mut Ui, p: &Palette) {
        self.header(
            ui,
            p,
            "04",
            "Серверы WARP",
            "скан находит ближайшие edge-адреса; выбранный endpoint задаёт colo",
        );
        let servers = self.servers().to_vec();
        let selected_addr = self
            .status()
            .map(|status| status.server.clone())
            .unwrap_or_default();
        ui.horizontal_wrapped(|ui| {
            if text_button(ui, p, "скан") {
                self.act(PoolAction::ScanServers {
                    timeout_ms: 3_000,
                    ipv4: true,
                });
            }
            if text_button(ui, p, "глубокий скан") {
                self.act(PoolAction::DeepScanServers {
                    timeout_ms: 5_000,
                    ipv4: true,
                });
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.label(
                    RichText::new(format!(
                        "{} · мертв {}",
                        servers.len(),
                        servers.iter().filter(|server| server.dead).count()
                    ))
                    .size(9.0)
                    .monospace()
                    .color(p.faint),
                );
            });
        });
        ui.add_space(6.0);
        surface(ui, p, |ui| {
            server_header(ui, p);
            let height = (servers.len() as f32 * 30.0 + 6.0).clamp(80.0, 600.0);
            egui::ScrollArea::vertical()
                .id_salt("server-table")
                .max_height(height)
                // A short cache must not reserve the 600 px ceiling: that
                // blank strip pushed the endpoint passport a third of a
                // screen down and read as a broken card.
                .auto_shrink([false, true])
                .show(ui, |ui| {
                    ui.spacing_mut().item_spacing.y = 0.0;
                    if servers.is_empty() {
                        ui.add_space(20.0);
                        empty_line(ui, p, "endpoint-кэш пуст — запустите скан");
                        ui.add_space(20.0);
                    }
                    for server in servers.iter().take(300) {
                        let lines = self
                            .backends()
                            .iter()
                            .filter(|lane| lane.endpoint == server.addr)
                            .count();
                        if server_row(ui, p, server, server.addr == selected_addr, lines) {
                            self.act(PoolAction::SelectServer {
                                addr: server.addr.clone(),
                            });
                        }
                    }
                });
            if let Some(server) = servers
                .iter()
                .find(|server| server.addr == selected_addr)
                .or_else(|| servers.first())
            {
                ui.add_space(7.0);
                ui.painter().hline(
                    ui.max_rect().x_range(),
                    ui.cursor().top(),
                    Stroke::new(1.0, p.stroke.gamma_multiply(0.7)),
                );
                ui.add_space(6.0);
                section_row(
                    ui,
                    p,
                    "ПАСПОРТ ENDPOINT",
                    if server.addr == selected_addr {
                        "текущий выход"
                    } else {
                        "первый из кэша"
                    },
                );
                ui.columns(2, |columns| {
                    kv(&mut columns[0], p, "Адрес", &server.addr);
                    kv(&mut columns[0], p, "Colo", dash(&server.colo));
                    kv(&mut columns[0], p, "Страна", dash(&server.country));
                    kv(
                        &mut columns[0],
                        p,
                        "RTT",
                        &if server.dead || server.rtt_ms <= 0 {
                            "—".to_owned()
                        } else {
                            format!("{} ms", server.rtt_ms)
                        },
                    );
                    kv(
                        &mut columns[1],
                        p,
                        "Состояние",
                        if server.dead { "МЁРТВ" } else { "ОК" },
                    );
                    kv(&mut columns[1], p, "Ошибки", &server.fail_count.to_string());
                    let probe_at = if !server.last_probe.is_empty() {
                        server.last_probe.as_str()
                    } else {
                        server.scanned_at.as_str()
                    };
                    let probe_text = if probe_at.is_empty() {
                        "—".to_owned()
                    } else {
                        clock_time(probe_at)
                    };
                    kv(&mut columns[1], p, "Последняя проба", &probe_text);
                    kv(
                        &mut columns[1],
                        p,
                        "Линии",
                        &self
                            .backends()
                            .iter()
                            .filter(|lane| lane.endpoint == server.addr)
                            .count()
                            .to_string(),
                    );
                });
                ui.add_space(4.0);
                ui.label(
                    RichText::new(
                        "endpoint задаёт colo для новых handshake; выбор сохраняется в wrouter сразу",
                    )
                    .size(9.0)
                    .color(p.faint),
                );
            }
        });
        page_footer_bottom(ui, p, self);
    }

    fn journal_page(&mut self, ui: &mut Ui, p: &Palette) {
        self.header(
            ui,
            p,
            "05",
            "События и демон",
            "активность пула и stdout wrouter без догадок",
        );
        ui.horizontal(|ui| {
            for (tab, label) in [
                (JournalTab::Activity, "Активность"),
                (JournalTab::Daemon, "Демон"),
            ] {
                if chip(ui, p, label, self.journal_tab == tab) {
                    self.journal_tab = tab;
                }
            }
            let errors = self
                .snap
                .as_ref()
                .map(|s| s.activity.iter().filter(|row| !row.ok).count())
                .unwrap_or(0);
            ui.add_space(8.0);
            ui.separator();
            ui.label(RichText::new("ФИЛЬТР").size(8.4).monospace().color(p.faint));
            if chip(ui, p, "Все", !self.journal_errors_only) {
                self.journal_errors_only = false;
            }
            if chip(ui, p, &format!("Ошибки {errors}"), self.journal_errors_only) {
                self.journal_errors_only = true;
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                let refresh = egui::Button::new(
                    RichText::new("Обновить")
                        .size(9.0)
                        .monospace()
                        .color(p.text),
                )
                .fill(p.panel_alt)
                .stroke(Stroke::new(1.0, p.stroke));
                if ui.add(refresh).clicked() {
                    if let Some(session) = &self.session {
                        session.request_refresh();
                    }
                }
                let rows = self.snap.as_ref().map(|s| s.activity.len()).unwrap_or(0);
                let errors = self
                    .snap
                    .as_ref()
                    .map(|s| s.activity.iter().filter(|row| !row.ok).count())
                    .unwrap_or(0);
                ui.label(
                    RichText::new(format!("{rows} событий · {errors} {}", error_word(errors)))
                        .size(9.0)
                        .monospace()
                        .color(p.faint),
                );
            });
        });
        ui.add_space(6.0);
        ui.scope(|ui| {
            match self.journal_tab {
                JournalTab::Activity => {
                    let rows: Vec<_> = self
                        .snap
                        .as_ref()
                        .map(|snap| {
                            snap.activity
                                .iter()
                                .rev()
                                .filter(|entry| !self.journal_errors_only || !entry.ok)
                                .collect()
                        })
                        .unwrap_or_default();
                    stripe_head(ui, p, "ЛЕНТА СОБЫТИЙ", "события · по времени");
                    journal_ribbon(ui, p, &rows);
                    ui.add_space(4.0);
                    ui.spacing_mut().item_spacing.y = 2.0;
                    journal_header(ui, p);
                    if rows.is_empty() {
                        ui.add_space(8.0);
                        empty_line(ui, p, "activity пуст");
                    }
                    for entry in rows.iter().copied() {
                        let (rect, _) = ui.allocate_exact_size(
                            Vec2::new(ui.available_width(), 26.0),
                            Sense::hover(),
                        );
                        // The Go journal separates rows with hairlines rather
                        // than painting a second card or zebra background.
                        ui.painter().hline(
                            rect.x_range(),
                            rect.bottom(),
                            Stroke::new(1.0, p.stroke.gamma_multiply(0.42)),
                        );
                        draw_text(ui, rect, 8.0, &clock_time(&entry.time), 9.0, p.dim);
                        ui.painter().circle_filled(
                            egui::pos2(rect.left() + 154.0, rect.center().y),
                            2.3,
                            if entry.ok { p.ok } else { p.err },
                        );
                        draw_text(ui, rect, 168.0, &entry.action, 9.2, p.text);
                        draw_text(ui, rect, 350.0, &truncate(&entry.detail, 64), 9.0, p.dim);
                        if !entry.err.is_empty() {
                            draw_text(ui, rect, 780.0, &truncate(&entry.err, 72), 8.8, p.err);
                        }
                    }
                    if let Some(entry) = self.snap.as_ref().and_then(|snap| snap.activity.last()) {
                        // The block needs ~120 px; when the table already reaches
                        // the footer, drawing it pushed the footer below the clip
                        // rect (a one-line sliver at the bottom). Show it only
                        // when it genuinely fits; otherwise the table itself is
                        // the page.
                        if ui.available_height() >= 150.0 {
                            // Push the last-event block to the bottom instead of
                            // leaving dead graphite after the rows.
                            let gap = (ui.available_height() - 136.0).max(8.0);
                            ui.add_space(gap);
                            ui.painter().hline(
                                ui.max_rect().x_range(),
                                ui.cursor().top(),
                                Stroke::new(1.0, p.stroke.gamma_multiply(0.7)),
                            );
                            ui.add_space(6.0);
                            stripe_head(ui, p, "ПОСЛЕДНЕЕ СОБЫТИЕ", "live");
                            ui.columns(5, |columns| {
                                let error_text = if entry.err.is_empty() {
                                    "—".to_owned()
                                } else {
                                    truncate(&entry.err, 28)
                                };
                                for (index, (label, value, color)) in [
                                    ("ВРЕМЯ", clock_time(&entry.time), p.dim),
                                    ("ДЕЙСТВИЕ", entry.action.clone(), p.text),
                                    (
                                        "СОСТОЯНИЕ",
                                        if entry.ok {
                                            "ок".to_owned()
                                        } else {
                                            "ошибка".to_owned()
                                        },
                                        if entry.ok { p.ok } else { p.err },
                                    ),
                                    ("ДЕТАЛИ", truncate(&entry.detail, 28), p.dim),
                                    ("ОШИБКА", error_text, p.faint),
                                ]
                                .into_iter()
                                .enumerate()
                                {
                                    let column = &mut columns[index];
                                    column.label(
                                        RichText::new(label).size(8.2).monospace().color(p.faint),
                                    );
                                    column.label(
                                        RichText::new(value).size(9.4).monospace().color(color),
                                    );
                                }
                            });
                        }
                    }
                }
                JournalTab::Daemon => {
                    let logs = self
                        .snap
                        .as_ref()
                        .map(|snap| snap.logs.as_slice())
                        .unwrap_or(&[]);
                    stripe_head(ui, p, "STDOUT WROUTER", "демон");
                    if logs.is_empty() {
                        empty_line(ui, p, "лог демона пуст или недоступен");
                    } else {
                        egui::ScrollArea::vertical()
                            .id_salt("daemon-log")
                            .max_height(600.0)
                            .auto_shrink([false, false])
                            .show(ui, |ui| {
                                for line in logs.iter().rev().take(1400) {
                                    ui.label(
                                        RichText::new(line).size(9.0).monospace().color(p.dim),
                                    );
                                }
                            });
                    }
                }
            }
        });
        page_footer_bottom(ui, p, self);
    }

    fn settings_page(&mut self, ui: &mut Ui, p: &Palette) {
        self.header(
            ui,
            p,
            "06",
            "Control API и пул",
            "размер пула, ротация и каталог конфигурации",
        );
        let mut apply_pool = None;
        surface(ui, p, |ui| {
            let width = ui.available_width();
            let left_w = (width - 24.0) * 0.5;
            ui.allocate_ui_with_layout(
                Vec2::new(width, 0.0),
                Layout::left_to_right(Align::Min),
                |ui| {
                    ui.allocate_ui_with_layout(
                        Vec2::new(left_w, 0.0),
                        Layout::top_down(Align::Min),
                        |ui| {
                            section_row(ui, p, "ПОДКЛЮЧЕНИЕ", "control API");
                            kv(ui, p, "Адрес API", &self.endpoint);
                            kv(
                                ui,
                                p,
                                "Токен",
                                if self.demo {
                                    "демо-режим"
                                } else if self.token_configured {
                                    "задан"
                                } else {
                                    "не задан"
                                },
                            );
                            kv(ui, p, "Соединение", conn_label(self.conn));
                            if let Some(status) = self.status() {
                                kv(ui, p, "Версия", dash(&status.version));
                                kv(ui, p, "Публичный IP", dash(&status.public_ip));
                                kv(ui, p, "COLO", dash(&status.colo));
                                kv(ui, p, "Режим", mode_text(&status.mode));
                                kv(ui, p, "Ротация", rotation_text(&status.rotate_mode));
                                kv(
                                    ui,
                                    p,
                                    "Интервал, с",
                                    &format!("{} с", status.rotate_interval_s),
                                );
                            }
                            ui.add_space(6.0);
                            section_row(ui, p, "РАБОТА", "живой снимок");
                            kv(
                                ui,
                                p,
                                "Аптайм",
                                &format!("{} мин", self.started.elapsed().as_secs() / 60),
                            );
                            kv(
                                ui,
                                p,
                                "Обновление",
                                &format!("{:.0} с назад", self.last_refresh.elapsed().as_secs_f64()),
                            );
                            if let Some(status) = self.status() {
                                kv(ui, p, "API", &format!("{} мс", status.latency_ms));
                                kv(ui, p, "Линии", &format!("{} / {}", self.up(), self.total()));
                                kv(ui, p, "Префиксы", &self.unique_prefixes().to_string());
                            }
                            kv(
                                ui,
                                p,
                                "Аккаунты",
                                &format!("{} / {}", self.active_accounts(), self.accounts().len()),
                            );
                            let errors = self
                                .snap
                                .as_ref()
                                .map(|snap| snap.section_errors())
                                .unwrap_or_default();
                            if errors.is_empty() {
                                kv(ui, p, "Секции", "все ответили");
                            } else {
                                ui.add_space(6.0);
                                section_row(ui, p, "ДИАГНОСТИКА", "секции ответа");
                                for (name, err) in errors {
                                    ui.horizontal(|ui| {
                                        dot(
                                            ui,
                                            if err.unavailable() { p.warn } else { p.err },
                                            2.6,
                                        );
                                        ui.label(
                                            RichText::new(name)
                                                .size(9.0)
                                                .monospace()
                                                .color(p.dim),
                                        );
                                        ui.label(
                                            RichText::new(truncate(&err.render(), 56))
                                                .size(8.8)
                                                .monospace()
                                                .color(if err.unavailable() {
                                                    p.warn
                                                } else {
                                                    p.err
                                                }),
                                        );
                                    });
                                }
                            }
                            ui.add_space(5.0);
                            ui.label(
                                RichText::new(
                                    "Изменения уходят в wrouter сразу; GUI не перезапускает линии сам.",
                                )
                                .size(9.0)
                                .color(p.faint),
                            );
                            ui.add_space(8.0);
                            section_row(ui, p, "КОНТРАКТ", "control API");
                            // Two columns keep the five routes at three rows:
                            // a stacked list added 30 px to the tall left card
                            // while the right one stayed half empty.
                            ui.columns(2, |cols| {
                                for (index, (method, path)) in [
                                    ("GET", "/api/v1/pool"),
                                    ("POST", "/api/v1/pool/rotate"),
                                    ("POST", "/api/v1/pool/tunnels"),
                                    ("GET", "/api/v1/servers"),
                                    ("GET", "/api/v1/activity"),
                                ]
                                .into_iter()
                                .enumerate()
                                {
                                    let col = &mut cols[index % 2];
                                    col.horizontal(|ui| {
                                        ui.label(
                                            RichText::new(method)
                                                .size(8.4)
                                                .monospace()
                                                .color(p.info),
                                        );
                                        ui.label(
                                            RichText::new(path)
                                                .size(8.4)
                                                .monospace()
                                                .color(p.dim),
                                        );
                                    });
                                }
                            });
                        },
                    );
                    let sep_x = ui.cursor().left() + 8.0;
                    ui.add_space(16.0);
                    ui.allocate_ui_with_layout(
                        Vec2::new(ui.available_width(), 0.0),
                        Layout::top_down(Align::Min),
                        |ui| {
                            section_row(ui, p, "ПУЛ", "конфиг");
                            ui.horizontal(|ui| {
                                ui.label(RichText::new("слотов").size(10.0).color(p.dim));
                                ui.add_sized(
                                    [62.0, 21.0],
                                    egui::DragValue::new(&mut self.pool_size).range(1..=512),
                                );
                                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                    let apply = egui::Button::new(
                                        RichText::new("применить")
                                            .size(9.0)
                                            .monospace()
                                            .color(p.bg),
                                    )
                                    .fill(p.accent)
                                    .stroke(Stroke::new(1.0, p.accent))
                                    .min_size(Vec2::new(72.0, 21.0));
                                    if ui.add(apply).clicked() {
                                        apply_pool = Some(self.pool_size);
                                    }
                                });
                            });
                            ui.add_space(6.0);
                            ui.horizontal_wrapped(|ui| {
                                if text_button(ui, p, "Ротация пула") {
                                    self.act(PoolAction::RotatePool);
                                }
                                if text_button(ui, p, "Новые туннели") {
                                    self.act(PoolAction::RetunnelPool);
                                }
                                if text_button(ui, p, "Открыть каталог") {
                                    self.act(PoolAction::OpenConfigDir);
                                }
                            });
                            ui.add_space(10.0);
                            section_row(ui, p, "СОСТОЯНИЕ", "пул и аккаунты");
                            if let Some(status) = self.status() {
                                kv(
                                    ui,
                                    p,
                                    "Пул",
                                    &format!("{} / {}", status.pool_active, status.pool_size),
                                );
                                kv(ui, p, "Префиксы", &status.pool_unique.to_string());
                                kv(ui, p, "Anycast", &status.pool_anycast.to_string());
                                kv(ui, p, "Стратегия", rotation_text(&status.pool_rotation));
                            }
                            kv(
                                ui,
                                p,
                                "Аккаунты",
                                &format!("{} / {}", self.active_accounts(), self.accounts().len()),
                            );
                            if let Some(snap) = &self.snap {
                                if !snap.active_account.is_empty() {
                                    kv(ui, p, "Активный", &truncate(&snap.active_account, 30));
                                }
                            }
                            ui.add_space(8.0);
                            if let Some(status) = self.status() {
                                let total = status.pool_size.max(1) as f32;
                                let up = status.pool_active.clamp(0, status.pool_size) as f32;
                                let (rect, _) = ui.allocate_exact_size(
                                    Vec2::new(ui.available_width(), 5.0),
                                    Sense::hover(),
                                );
                                ui.painter().rect_filled(rect, 2, p.stroke);
                                if up > 0.0 {
                                    ui.painter().rect_filled(
                                        egui::Rect::from_min_size(
                                            rect.min,
                                            Vec2::new(rect.width() * up / total, rect.height()),
                                        ),
                                        2,
                                        p.ok,
                                    );
                                }
                                ui.add_space(4.0);
                                ui.horizontal(|ui| {
                                    dot(ui, p.ok, 2.4);
                                    ui.label(
                                        RichText::new(format!("{} живых", status.pool_active))
                                            .size(8.8)
                                            .monospace()
                                            .color(p.dim),
                                    );
                                    ui.add_space(6.0);
                                    dot(ui, p.warn, 2.4);
                                    ui.label(
                                        RichText::new(format!(
                                            "{} вне пула",
                                            (status.pool_size - status.pool_active).max(0)
                                        ))
                                        .size(8.8)
                                        .monospace()
                                        .color(p.dim),
                                    );
                                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                        ui.label(
                                            RichText::new(format!(
                                                "{} / {}",
                                                status.pool_active, status.pool_size
                                            ))
                                            .size(8.8)
                                            .monospace()
                                            .color(p.faint),
                                        );
                                    });
                                });
                            }
                            ui.add_space(12.0);
                            section_row(ui, p, "ПОСЛЕДНИЕ", "активность");
                            // Eight rows fill the fixed column without crossing
                            // its bottom edge; the full tail lives on Journal.
                            let recent: Vec<_> = self
                                .snap
                                .as_ref()
                                .map(|snap| {
                                    snap.activity
                                        .iter()
                                        .rev()
                                        .filter(|entry| !entry.action.is_empty())
                                        .take(8)
                                        .collect()
                                })
                                .unwrap_or_default();
                            if recent.is_empty() {
                                empty_line(ui, p, "операций пока нет");
                            }
                            for entry in recent {
                                let (rect, _) = ui.allocate_exact_size(
                                    Vec2::new(ui.available_width(), 20.0),
                                    Sense::hover(),
                                );
                                draw_text(
                                    ui,
                                    rect,
                                    2.0,
                                    &clock_time(&entry.time),
                                    8.8,
                                    p.faint,
                                );
                                ui.painter().circle_filled(
                                    egui::pos2(rect.left() + 62.0, rect.center().y),
                                    2.2,
                                    if entry.ok { p.ok } else { p.err },
                                );
                                draw_text(ui, rect, 72.0, &entry.action, 9.0, p.text);
                                draw_text(
                                    ui,
                                    rect,
                                    260.0,
                                    &truncate(&entry.detail, 76),
                                    8.8,
                                    p.dim,
                                );
                                draw_text_right(
                                    ui,
                                    rect,
                                    4.0,
                                    if entry.ok { "ok" } else { "err" },
                                    8.6,
                                    if entry.ok { p.ok } else { p.err },
                                );
                            }
                            // Fixed 560 px columns left a 100+ px dead floor
                            // under the shorter right column. The surface is
                            // now sized by its content; the note follows the
                            // last row instead of being pinned into the void.
                            ui.add_space(10.0);
                            ui.label(
                                RichText::new(
                                    "Изменения применяются к пулу без перезапуска линий.",
                                )
                                .size(8.8)
                                .monospace()
                                .color(p.faint),
                            );
                        },
                    );
                    ui.painter().vline(
                        sep_x,
                        egui::Rangef::new(ui.max_rect().top() + 2.0, ui.max_rect().bottom() - 2.0),
                        Stroke::new(1.0, p.stroke),
                    );
                },
            );
        });
        if let Some(size) = apply_pool {
            self.act(PoolAction::SetPool {
                enabled: true,
                size,
            });
        }
        page_footer_bottom(ui, p, self);
    }
}

impl eframe::App for WarpApp {
    fn ui(&mut self, ui: &mut Ui, _frame: &mut eframe::Frame) {
        self.render_ui(ui);
        maybe_capture_window(ui);
    }
}

/// Test/evidence hook: `RR_WPANEL_SHOT=<path>.bmp` captures the rendered
/// warp panel once and writes a 24-bit BMP. Inert unless the variable is set.
fn maybe_capture_window(ui: &Ui) {
    let Ok(path) = std::env::var("RR_WPANEL_SHOT") else {
        return;
    };
    let id = egui::Id::unique("rr_wpanel_shot_frame");
    let frame = ui.ctx().data(|data| data.get_temp::<u64>(id).unwrap_or(0));
    if frame >= 1000 {
        return;
    }
    if frame < 6 {
        ui.ctx().data_mut(|data| data.insert_temp(id, frame + 1));
        ui.ctx().request_repaint();
        return;
    }
    ui.ctx().data_mut(|data| data.insert_temp(id, 1000u64));
    let path = std::path::PathBuf::from(path);
    let callback = egui::ScreenshotCallback::new(move |image| {
        if let Err(err) = write_bmp(&path, &image) {
            eprintln!("RR_WPANEL_SHOT: save {}: {err}", path.display());
        } else {
            println!("RR_WPANEL_SHOT: wrote {}", path.display());
        }
    });
    ui.ctx()
        .send_viewport_cmd(egui::ViewportCommand::Screenshot(callback));
    ui.ctx().request_repaint();
}

fn write_bmp(path: &std::path::Path, image: &egui::ColorImage) -> std::io::Result<()> {
    use std::io::Write;
    let (width, height) = (image.resolution()[0], image.resolution()[1]);
    let row = width * 3;
    let pad = (4 - row % 4) % 4;
    let data_size = (row + pad) * height;
    let mut out = Vec::with_capacity(54 + data_size);
    out.extend_from_slice(b"BM");
    out.extend_from_slice(&((54 + data_size) as u32).to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&54u32.to_le_bytes());
    out.extend_from_slice(&40u32.to_le_bytes());
    out.extend_from_slice(&(width as i32).to_le_bytes());
    out.extend_from_slice(&(height as i32).to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&24u16.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&(data_size as u32).to_le_bytes());
    out.extend_from_slice(&2835u32.to_le_bytes());
    out.extend_from_slice(&2835u32.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    for y in (0..height).rev() {
        for x in 0..width {
            let color = image.pixels()[y * width + x];
            out.push(color.b());
            out.push(color.g());
            out.push(color.r());
        }
        for _ in 0..pad {
            out.push(0);
        }
    }
    std::fs::File::create(path)?.write_all(&out)
}

// ---------------------------------------------------------------------------
// Small view helpers
// ---------------------------------------------------------------------------

fn surface<R>(ui: &mut Ui, p: &Palette, add: impl FnOnce(&mut Ui) -> R) -> R {
    Frame::new()
        .fill(p.panel)
        .stroke(Stroke::new(1.0, p.stroke))
        .corner_radius(CornerRadius::same(CORNER))
        .inner_margin(Margin::symmetric(13, 10))
        .show(ui, |ui| {
            ui.set_min_width(ui.available_width());
            add(ui)
        })
        .inner
}

fn page_footer_bottom(ui: &mut Ui, p: &Palette, app: &WarpApp) {
    // The footer is a 7 px gap plus one 13 px row; 24 px left the baseline
    // clipped to a one-pixel sliver at the bottom of the journal page.
    let rest = (ui.available_height() - 48.0).max(0.0);
    ui.add_space(rest);
    page_footer(ui, p, app);
}

fn page_footer(ui: &mut Ui, p: &Palette, app: &WarpApp) {
    ui.add_space(7.0);
    ui.horizontal(|ui| {
        ui.label(
            RichText::new("wrouter · control API · интерфейс 3 с")
                .size(8.5)
                .monospace()
                .color(p.faint),
        );
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            ui.label(
                RichText::new(format!(
                    "пул {} / {} · {} {} · {}",
                    app.serving(),
                    app.total(),
                    app.unique_prefixes(),
                    plural(app.unique_prefixes(), "префикс", "префикса", "префиксов"),
                    app.status()
                        .map(|status| rotation_text(&status.pool_rotation))
                        .unwrap_or("—")
                ))
                .size(8.5)
                .monospace()
                .color(p.faint),
            );
        });
    });
}

fn stat_strip(app: &WarpApp, ui: &mut Ui, p: &Palette) {
    let latency = app
        .status()
        .map(|status| status.latency_ms)
        .filter(|ms| *ms > 0);
    let lane_color = if app.total() == 0 || app.up() == 0 {
        p.err
    } else if app.up() < app.total() {
        p.warn
    } else {
        p.ok
    };
    let latency_color = match latency {
        Some(ms) if ms <= 150 => p.ok,
        Some(ms) if ms <= 400 => p.warn,
        Some(_) => p.err,
        None => p.faint,
    };
    let account_value = if app.accounts().is_empty() {
        "—".to_owned()
    } else {
        format!("{} / {}", app.active_accounts(), app.accounts().len())
    };
    surface(ui, p, |ui| {
        let width = ui.available_width();
        // 46 px put the 9 px caption on the bottom border (measured y153–161
        // against a rule at 160). The strip needs 54 px of content height.
        let (rect, _) = ui.allocate_exact_size(Vec2::new(width, 54.0), Sense::hover());
        let cell = width / 4.0;
        for (index, (label, value, sub, color)) in [
            (
                "ЛИНИИ",
                format!("{} / {}", app.up(), app.total()),
                format!(
                    "живых {} · вне пула {}",
                    app.up(),
                    app.total().saturating_sub(app.up())
                ),
                lane_color,
            ),
            (
                "ПРЕФИКСЫ /64",
                app.unique_prefixes().to_string(),
                "разных адресов в пуле".to_owned(),
                p.info,
            ),
            (
                "АККАУНТ",
                account_value,
                "активный аккаунт".to_owned(),
                p.info,
            ),
            (
                "ЗАДЕРЖКА",
                latency
                    .map(|ms| format!("{ms} ms"))
                    .unwrap_or_else(|| "—".to_owned()),
                "последняя проверка".to_owned(),
                latency_color,
            ),
        ]
        .into_iter()
        .enumerate()
        {
            if index > 0 {
                ui.painter().vline(
                    rect.left() + cell * index as f32,
                    egui::Rangef::new(rect.top() + 6.0, rect.bottom() - 6.0),
                    Stroke::new(1.0, p.stroke.gamma_multiply(0.8)),
                );
            }
            let left = rect.left() + cell * index as f32 + 16.0;
            let right = rect.left() + cell * (index + 1) as f32 - 16.0;
            let mut child = ui.new_child(
                UiBuilder::new()
                    .max_rect(egui::Rect::from_min_max(
                        egui::pos2(left, rect.top()),
                        egui::pos2(right, rect.bottom()),
                    ))
                    .layout(Layout::top_down(Align::Min)),
            );
            child.label(RichText::new(label).size(9.0).color(p.faint));
            child.add_space(1.0);
            child.label(RichText::new(value).size(19.0).strong().color(color));
            child.add_space(1.0);
            child.label(
                RichText::new(sub)
                    .size(9.0)
                    .color(color.gamma_multiply(0.88)),
            );
        }
    });
}

fn section_row(ui: &mut Ui, p: &Palette, title: &str, right: &str) {
    ui.horizontal(|ui| {
        ui.label(RichText::new(title).size(9.0).monospace().color(p.accent));
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            ui.label(RichText::new(right).size(9.0).monospace().color(p.faint));
        });
    });
}

/// Section caption used outside a card: caption, right-aligned hint, then a
/// single hairline. Mirrors the Go panel's `section-head` rhythm and keeps
/// unboxed content from floating in the middle of the page.
fn stripe_head(ui: &mut Ui, p: &Palette, title: &str, right: &str) {
    ui.horizontal(|ui| {
        ui.label(RichText::new(title).size(9.5).monospace().color(p.dim));
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            ui.label(RichText::new(right).size(9.0).monospace().color(p.faint));
        });
    });
    ui.add_space(4.0);
    let (line, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 1.0), Sense::hover());
    ui.painter()
        .rect_filled(line, 0.0, p.stroke.gamma_multiply(0.7));
    ui.add_space(5.0);
}

fn chip(ui: &mut Ui, p: &Palette, label: &str, selected: bool) -> bool {
    ui.add(
        egui::Button::new(
            RichText::new(label)
                .size(9.0)
                .monospace()
                .color(if selected { p.text } else { p.dim }),
        )
        .selected(selected)
        .fill(if selected {
            p.accent.gamma_multiply(0.14)
        } else {
            Color32::TRANSPARENT
        })
        .stroke(Stroke::new(
            if selected { 1.0 } else { 0.0 },
            p.accent.gamma_multiply(0.55),
        ))
        .min_size(Vec2::new(58.0, 22.0)),
    )
    .clicked()
}

fn text_button(ui: &mut Ui, p: &Palette, label: &str) -> bool {
    ui.add(
        egui::Button::new(RichText::new(label).size(9.0).monospace().color(p.dim))
            .fill(Color32::TRANSPARENT)
            .stroke(Stroke::new(1.0, p.stroke))
            .min_size(Vec2::new(0.0, 21.0)),
    )
    .on_hover_cursor(egui::CursorIcon::PointingHand)
    .clicked()
}

fn pill(ui: &mut Ui, text: &str, color: Color32) {
    let galley = ui.painter().layout_no_wrap(
        text.to_owned(),
        FontId::new(8.0, FontFamily::Monospace),
        color,
    );
    let size = Vec2::new(galley.size().x + 14.0, 19.0);
    let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
    ui.painter()
        .rect_filled(rect, CornerRadius::same(4), color.gamma_multiply(0.10));
    ui.painter().rect_stroke(
        rect,
        CornerRadius::same(4),
        Stroke::new(1.0, color.gamma_multiply(0.45)),
        egui::StrokeKind::Inside,
    );
    ui.painter()
        .galley(rect.min + Vec2::new(7.0, 5.0), galley, color);
}

fn nav_icon(painter: &egui::Painter, rect: egui::Rect, screen: WScreen, color: Color32) {
    let c = egui::pos2(rect.left() + 18.0, rect.center().y);
    let s = 5.0;
    let stroke = Stroke::new(1.1, color);
    match screen {
        WScreen::Overview => {
            for (dx, dy) in [(-s, -s), (1.0, -s), (-s, 1.0), (1.0, 1.0)] {
                painter.rect_stroke(
                    egui::Rect::from_min_size(egui::pos2(c.x + dx, c.y + dy), Vec2::splat(4.0)),
                    CornerRadius::same(1),
                    stroke,
                    egui::StrokeKind::Inside,
                );
            }
        }
        WScreen::Lanes => {
            for (i, dy) in [-4.0, 0.0, 4.0].iter().enumerate() {
                painter.line_segment(
                    [
                        egui::pos2(c.x - 5.0, c.y + dy),
                        egui::pos2(c.x + 5.0, c.y + dy),
                    ],
                    stroke,
                );
                painter.circle_filled(egui::pos2(c.x + [-3.0, 2.0, -1.0][i], c.y + dy), 1.3, color);
            }
        }
        WScreen::Accounts => {
            painter.circle_stroke(egui::pos2(c.x, c.y - 2.5), 2.2, stroke);
            painter.line_segment(
                [
                    egui::pos2(c.x - 4.5, c.y + 4.5),
                    egui::pos2(c.x - 2.2, c.y + 1.0),
                ],
                stroke,
            );
            painter.line_segment(
                [
                    egui::pos2(c.x - 2.2, c.y + 1.0),
                    egui::pos2(c.x + 2.2, c.y + 1.0),
                ],
                stroke,
            );
            painter.line_segment(
                [
                    egui::pos2(c.x + 2.2, c.y + 1.0),
                    egui::pos2(c.x + 4.5, c.y + 4.5),
                ],
                stroke,
            );
        }
        WScreen::Servers => {
            for dy in [-4.0, 0.0, 4.0] {
                painter.rect_stroke(
                    egui::Rect::from_min_size(
                        egui::pos2(c.x - 5.0, c.y + dy - 1.5),
                        Vec2::new(10.0, 3.0),
                    ),
                    CornerRadius::same(1),
                    stroke,
                    egui::StrokeKind::Inside,
                );
            }
        }
        WScreen::Journal => {
            painter.rect_stroke(
                egui::Rect::from_min_size(egui::pos2(c.x - 4.5, c.y - 5.0), Vec2::new(9.0, 10.0)),
                CornerRadius::same(1),
                stroke,
                egui::StrokeKind::Inside,
            );
            for dy in [-2.0, 0.5, 3.0] {
                painter.line_segment(
                    [
                        egui::pos2(c.x - 2.5, c.y + dy),
                        egui::pos2(c.x + 2.5, c.y + dy),
                    ],
                    stroke,
                );
            }
        }
        WScreen::Settings => {
            painter.circle_stroke(c, 4.2, stroke);
            painter.circle_filled(c, 1.4, color);
            for step in 0..6 {
                let angle = std::f32::consts::TAU * step as f32 / 6.0;
                painter.line_segment(
                    [
                        egui::pos2(c.x + 4.2 * angle.cos(), c.y + 4.2 * angle.sin()),
                        egui::pos2(c.x + 6.0 * angle.cos(), c.y + 6.0 * angle.sin()),
                    ],
                    stroke,
                );
            }
        }
    }
}

fn state_stack(ui: &mut Ui, p: &Palette, lanes: &[PoolBackend]) {
    let up = lanes.iter().filter(|lane| lane.up()).count();
    let starting = lanes
        .iter()
        .filter(|lane| lane.state.eq_ignore_ascii_case("starting"))
        .count();
    let down = lanes.len().saturating_sub(up + starting);
    let total = lanes.len().max(1);
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 4.0), Sense::hover());
    let mut x = rect.left();
    for (count, color) in [(up, p.ok), (starting, p.info), (down, p.err)] {
        if count == 0 {
            continue;
        }
        let w = rect.width() * count as f32 / total as f32;
        ui.painter().rect_filled(
            egui::Rect::from_min_size(egui::pos2(x, rect.top()), Vec2::new(w - 1.0, 4.0)),
            CornerRadius::same(1),
            color,
        );
        x += w;
    }
    ui.add_space(4.0);
    ui.horizontal(|ui| {
        legend(ui, p, p.ok, &format!("живых {up}"));
        ui.add_space(9.0);
        legend(ui, p, p.info, &format!("запуск {starting}"));
        ui.add_space(9.0);
        legend(ui, p, p.err, &format!("мертвых {down}"));
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            ui.label(
                RichText::new(format!("{} префиксов /64", unique_prefix_count(lanes)))
                    .size(8.5)
                    .monospace()
                    .color(p.faint),
            );
        });
    });
}

fn mini_lane(ui: &mut Ui, p: &Palette, lane: &PoolBackend) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 18.0), Sense::hover());
    ui.painter().hline(
        rect.x_range(),
        rect.bottom(),
        Stroke::new(1.0, p.stroke.gamma_multiply(0.42)),
    );
    ui.painter().circle_filled(
        egui::pos2(rect.left() + 3.0, rect.center().y),
        2.2,
        if lane.up() {
            p.ok
        } else if lane.state.eq_ignore_ascii_case("starting") {
            p.info
        } else {
            p.err
        },
    );
    draw_text(ui, rect, 14.0, &lane.public_ip, 9.0, p.text);
    let tail = format!("{} · {} ms", dash(&lane.colo), lane.latency_ms.max(0));
    ui.painter().text(
        egui::pos2(rect.right() - 2.0, rect.center().y),
        Align2::RIGHT_CENTER,
        tail,
        FontId::new(8.5, FontFamily::Monospace),
        p.faint,
    );
}

/// Thin status strip plus a small event-count histogram. This is the same
/// visual grammar as the Go journal: a ribbon you can scan in one pass, then
/// a quiet chart, then the unboxed table.
fn journal_ribbon(ui: &mut Ui, p: &Palette, rows: &[&rr_ui::pool_api::ActivityEntry]) {
    if rows.is_empty() {
        return;
    }
    let ordered: Vec<&rr_ui::pool_api::ActivityEntry> = rows.iter().rev().copied().collect();
    let width = ui.available_width();
    let secs: Vec<u64> = ordered
        .iter()
        .filter_map(|entry| clock_secs(&entry.time))
        .collect();
    let (first, last) = match (secs.first(), secs.last()) {
        (Some(a), Some(b)) => (*a, *b),
        _ => (0, 0),
    };
    let (chart, _) = ui.allocate_exact_size(Vec2::new(width, 48.0), Sense::hover());
    let plot = egui::Rect::from_min_max(
        egui::pos2(chart.left() + 8.0, chart.top() + 13.0),
        egui::pos2(chart.right() - 8.0, chart.bottom() - 13.0),
    );
    ui.painter().hline(
        plot.x_range(),
        plot.bottom(),
        Stroke::new(1.0, p.stroke.gamma_multiply(0.55)),
    );
    if secs.len() >= 2 && last > first {
        // One tick per event, placed on the real time axis and coloured by
        // outcome. This is an event strip, not a frequency histogram: every
        // bar has the same height, so nothing here claims a count scale.
        let span = (last - first) as f32;
        for (index, entry) in ordered.iter().enumerate() {
            let Some(sec) = clock_secs(&entry.time) else {
                continue;
            };
            let x0 = plot.left() + (sec.saturating_sub(first) as f32 / span) * plot.width();
            let next = ordered
                .get(index + 1)
                .and_then(|next| clock_secs(&next.time));
            let x1 = match next {
                Some(next) if next > sec => {
                    plot.left() + (next.saturating_sub(first) as f32 / span) * plot.width()
                }
                _ => (x0 + 18.0).min(plot.right()),
            };
            let rect = egui::Rect::from_min_max(
                egui::pos2(x0 + 1.0, plot.top()),
                egui::pos2((x1 - 2.0).max(x0 + 3.0), plot.bottom()),
            );
            ui.painter().rect_filled(
                rect,
                CornerRadius::same(1),
                if entry.ok { p.ok } else { p.err },
            );
        }
        ui.painter().text(
            egui::pos2(plot.left(), chart.bottom() - 9.0),
            Align2::LEFT_TOP,
            clock_time(&ordered.first().map(|e| e.time.as_str()).unwrap_or("")),
            FontId::new(8.2, FontFamily::Monospace),
            p.faint,
        );
        ui.painter().text(
            egui::pos2(plot.right(), chart.bottom() - 9.0),
            Align2::RIGHT_TOP,
            clock_time(&ordered.last().map(|e| e.time.as_str()).unwrap_or("")),
            FontId::new(8.2, FontFamily::Monospace),
            p.faint,
        );
    }
    ui.add_space(2.0);
    ui.horizontal(|ui| {
        let errors = ordered.iter().filter(|entry| !entry.ok).count();
        ui.label(
            RichText::new(format!(
                "{} ок · {} {} · {} событий",
                ordered.len().saturating_sub(errors),
                errors,
                error_word(errors),
                ordered.len()
            ))
            .size(8.8)
            .monospace()
            .color(p.dim),
        );
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            dot(ui, p.err, 2.2);
            ui.label(RichText::new("ошибка").size(8.4).monospace().color(p.faint));
            dot(ui, p.ok, 2.2);
            ui.label(RichText::new("ок").size(8.4).monospace().color(p.faint));
        });
    });
}

fn clock_secs(raw: &str) -> Option<u64> {
    let mut parts = raw.split(':');
    let h = parts.next()?.parse::<u64>().ok()?;
    let m = parts.next()?.parse::<u64>().ok()?;
    let s = parts.next()?.parse::<u64>().ok()?;
    Some(h * 3600 + m * 60 + s)
}

fn journal_header(ui: &mut Ui, p: &Palette) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 16.0), Sense::hover());
    for (text, x) in [
        ("ВРЕМЯ", 8.0),
        ("СОБЫТИЕ", 168.0),
        ("ДЕТАЛИ", 350.0),
        ("ОШИБКА", 780.0),
    ] {
        ui.painter().text(
            egui::pos2(rect.left() + x, rect.center().y),
            Align2::LEFT_CENTER,
            text,
            FontId::new(8.8, FontFamily::Monospace),
            p.dim,
        );
    }
}

/// One column grid for the lanes table: the header and every row read the
/// same x positions, so an endpoint's `:port` can never be clipped by a
/// header that was laid out from a different formula.
fn lane_columns(w: f32) -> (f32, f32, f32, f32, f32, f32, f32) {
    let x_endpoint = (w - 330.0).max(610.0);
    let x_route = (w - 110.0).max(x_endpoint + 180.0);
    (74.0, 250.0, 392.0, 500.0, 518.0, x_endpoint, x_route)
}

fn lane_header(ui: &mut Ui, p: &Palette) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 16.0), Sense::hover());
    let (x_ip, x_prefix, x_colo, x_ms, x_front, x_endpoint, x_route) = lane_columns(rect.width());
    for (text, x, right) in [
        ("СТАТУС", 8.0, false),
        ("ПУБЛИЧНЫЙ IP", x_ip, false),
        ("/64", x_prefix, false),
        ("COLO", x_colo, false),
        ("MS", x_ms, true),
        ("ФРОНТ", x_front, false),
        ("ENDPOINT", x_endpoint, false),
        ("МАРШРУТ", x_route, false),
    ] {
        ui.painter().text(
            egui::pos2(rect.left() + x, rect.center().y),
            if right {
                Align2::RIGHT_CENTER
            } else {
                Align2::LEFT_CENTER
            },
            text,
            FontId::new(8.8, FontFamily::Monospace),
            p.dim,
        );
    }
    ui.painter().text(
        egui::pos2(rect.right() - 22.0, rect.center().y),
        Align2::CENTER_CENTER,
        "ДЕЙСТВИЕ",
        FontId::new(8.5, FontFamily::Monospace),
        p.dim,
    );
}

fn lane_row(ui: &mut Ui, p: &Palette, index: usize, lane: &PoolBackend) -> bool {
    let (rect, response) =
        ui.allocate_exact_size(Vec2::new(ui.available_width(), 28.0), Sense::click());
    if response.hovered() {
        ui.painter()
            .rect_filled(rect, CornerRadius::same(4), p.panel_alt);
    } else if index % 2 == 1 {
        ui.painter()
            .rect_filled(rect, CornerRadius::ZERO, p.panel.gamma_multiply(0.34));
    }
    let state_color = if lane.up() {
        p.ok
    } else if lane.state.eq_ignore_ascii_case("starting") {
        p.info
    } else {
        p.err
    };
    ui.painter().circle_filled(
        egui::pos2(rect.left() + 12.0, rect.center().y),
        2.6,
        state_color,
    );
    let (x_ip, x_prefix, x_colo, x_ms, x_front, x_endpoint, x_route) = lane_columns(rect.width());
    let state_label = if lane.up() {
        "ОК"
    } else if lane.state.eq_ignore_ascii_case("starting") {
        "СТАРТ"
    } else {
        "МЁРТВ"
    };
    draw_text(ui, rect, 22.0, state_label, 9.0, state_color);
    draw_text(ui, rect, x_ip, &truncate(&lane.public_ip, 30), 9.0, p.text);
    draw_text(
        ui,
        rect,
        x_prefix,
        &truncate(&prefix64(&lane.public_ip), 24),
        8.6,
        p.faint,
    );
    draw_text(ui, rect, x_colo, dash(&lane.colo), 9.0, p.dim);
    ui.painter().text(
        egui::pos2(rect.left() + x_ms, rect.center().y),
        Align2::RIGHT_CENTER,
        if lane.latency_ms > 0 {
            lane.latency_ms.to_string()
        } else {
            "—".to_owned()
        },
        FontId::new(9.0, FontFamily::Monospace),
        if lane.latency_ms > 1000 {
            p.warn
        } else {
            p.dim
        },
    );
    draw_text(
        ui,
        rect,
        x_front,
        &truncate(&lane.http_addr, 15),
        8.5,
        p.faint,
    );
    draw_text(
        ui,
        rect,
        x_endpoint,
        &truncate(&lane.endpoint, 30),
        8.5,
        p.faint,
    );
    draw_text(
        ui,
        rect,
        x_route,
        if lane.anycast { "anycast" } else { "direct" },
        8.5,
        if lane.anycast { p.dim } else { p.faint },
    );
    let action = egui::Rect::from_center_size(
        egui::pos2(rect.right() - 22.0, rect.center().y),
        Vec2::new(32.0, 20.0),
    );
    let response = ui
        .interact(
            action,
            ui.scope_id().with(("redraw", &lane.id)),
            Sense::click(),
        )
        .on_hover_text("перерисовать: свежий WARP handshake на этой линии")
        .on_hover_cursor(egui::CursorIcon::PointingHand);
    ui.painter()
        .rect_filled(action, CornerRadius::same(4), p.bg);
    ui.painter().rect_stroke(
        action,
        CornerRadius::same(4),
        Stroke::new(
            1.0,
            if response.hovered() {
                p.accent
            } else {
                p.stroke
            },
        ),
        egui::StrokeKind::Inside,
    );
    ui.painter().text(
        action.center(),
        Align2::CENTER_CENTER,
        "⟳",
        FontId::new(10.5, FontFamily::Proportional),
        if response.hovered() { p.text } else { p.dim },
    );
    response.clicked()
}

fn account_header(ui: &mut Ui, p: &Palette) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 16.0), Sense::hover());
    for (text, x) in [
        ("ID", 8.0),
        ("ВИРТ. IP", 200.0),
        ("СОЗДАН", 360.0),
        ("СОСТОЯНИЕ", 500.0),
        ("ПУБЛИЧНЫЙ /64", 600.0),
    ] {
        ui.painter().text(
            egui::pos2(rect.left() + x, rect.center().y),
            Align2::LEFT_CENTER,
            text,
            FontId::new(8.8, FontFamily::Monospace),
            p.dim,
        );
    }
    ui.painter().text(
        egui::pos2(rect.right() - 92.0, rect.center().y),
        Align2::CENTER_CENTER,
        "ДЕЙСТВИЯ",
        FontId::new(8.8, FontFamily::Monospace),
        p.dim,
    );
}

enum AccountAction {
    None,
    Activate(String),
    Delete(String),
}

fn account_row(
    ui: &mut Ui,
    p: &Palette,
    account: &PoolAccount,
    active: bool,
    public_prefix: &str,
) -> AccountAction {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 34.0), Sense::click());
    if active {
        ui.painter()
            .rect_filled(rect, CornerRadius::same(4), p.accent.gamma_multiply(0.06));
    }
    let color = if active { p.ok } else { p.faint };
    draw_text(ui, rect, 8.0, &truncate(&account.id, 26), 9.0, p.text);
    draw_text(ui, rect, 200.0, dash(&account.virtual_ip), 9.0, p.dim);
    draw_text(
        ui,
        rect,
        360.0,
        account.created_at.get(..10).unwrap_or(&account.created_at),
        8.8,
        p.faint,
    );
    ui.painter()
        .circle_filled(egui::pos2(rect.left() + 490.0, rect.center().y), 2.6, color);
    draw_text(
        ui,
        rect,
        500.0,
        if active {
            "АКТИВЕН"
        } else {
            "СВОБОДЕН"
        },
        9.0,
        color,
    );
    let public = if public_prefix.is_empty() {
        "—".to_owned()
    } else {
        truncate(public_prefix, 24)
    };
    draw_text(ui, rect, 600.0, &public, 8.8, p.dim);
    let mut result = AccountAction::None;
    // The ACTIVE state already lives in its own column; a second floating
    // "активен" chip over PUBLIC /64 only created a header gap and a 5 px
    // collision at 1180.
    if !active && small_button(ui, rect, rect.right() - 116.0, "Активировать") {
        result = AccountAction::Activate(account.id.clone());
    }
    if small_button(ui, rect, rect.right() - 24.0, "Удалить") {
        result = AccountAction::Delete(account.id.clone());
    }
    result
}

fn server_header(ui: &mut Ui, p: &Palette) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 16.0), Sense::hover());
    let w = rect.width();
    let x_lines = (w - 360.0).clamp(600.0, 660.0);
    for (text, x) in [
        ("АДРЕС", 8.0),
        ("COLO", 190.0),
        ("СТРАНА", 260.0),
        ("RTT", 380.0),
        ("СТАТУС", 430.0),
        ("СБОИ", 490.0),
        ("ПРОС", 540.0),
        ("ЛИНИИ", x_lines),
    ] {
        ui.painter().text(
            egui::pos2(rect.left() + x, rect.center().y),
            Align2::LEFT_CENTER,
            text,
            FontId::new(8.8, FontFamily::Monospace),
            p.dim,
        );
    }
    ui.painter().text(
        egui::pos2(rect.right() - 44.0, rect.center().y),
        Align2::CENTER_CENTER,
        "ДЕЙСТВИЕ",
        FontId::new(8.8, FontFamily::Monospace),
        p.dim,
    );
}

fn server_row(
    ui: &mut Ui,
    p: &Palette,
    server: &PoolEndpoint,
    selected: bool,
    lines: usize,
) -> bool {
    let (rect, response) =
        ui.allocate_exact_size(Vec2::new(ui.available_width(), 30.0), Sense::click());
    if response.hovered() {
        ui.painter()
            .rect_filled(rect, CornerRadius::same(4), p.panel_alt);
    }
    if selected {
        ui.painter()
            .rect_filled(rect, CornerRadius::same(4), p.accent.gamma_multiply(0.06));
        ui.painter().rect_filled(
            egui::Rect::from_min_size(rect.left_top(), Vec2::new(2.0, rect.height())),
            CornerRadius::ZERO,
            p.accent,
        );
    }
    let w = rect.width();
    let x_lines = (w - 360.0).clamp(600.0, 660.0);
    draw_text(ui, rect, 8.0, &server.addr, 9.0, p.text);
    draw_text(ui, rect, 190.0, dash(&server.colo), 9.0, p.dim);
    draw_text(ui, rect, 260.0, dash(&server.country), 9.0, p.dim);
    draw_text(
        ui,
        rect,
        380.0,
        &if server.dead || server.rtt_ms <= 0 {
            "—".to_owned()
        } else {
            format!("{} ms", server.rtt_ms)
        },
        9.0,
        p.dim,
    );
    let (state, color) = if server.dead {
        ("МЁРТВ", p.err)
    } else {
        ("ОК", p.ok)
    };
    ui.painter()
        .circle_filled(egui::pos2(rect.left() + 421.0, rect.center().y), 2.3, color);
    draw_text(ui, rect, 430.0, state, 9.0, color);
    draw_text(
        ui,
        rect,
        490.0,
        &server.fail_count.to_string(),
        9.0,
        if server.fail_count > 0 {
            p.warn
        } else {
            p.faint
        },
    );
    draw_text(
        ui,
        rect,
        540.0,
        &clock_time(&server.scanned_at),
        8.8,
        p.faint,
    );
    draw_text(ui, rect, x_lines, &lines.to_string(), 9.0, p.dim);
    if selected {
        ui.painter().text(
            egui::pos2(rect.right() - 44.0, rect.center().y),
            Align2::CENTER_CENTER,
            "ТЕКУЩИЙ",
            FontId::new(8.2, FontFamily::Monospace),
            p.ok,
        );
        false
    } else if server.dead {
        ui.painter().text(
            egui::pos2(rect.right() - 44.0, rect.center().y),
            Align2::CENTER_CENTER,
            "—",
            FontId::new(9.0, FontFamily::Monospace),
            p.faint,
        );
        false
    } else {
        small_button(ui, rect, rect.right() - 9.0, "выбрать")
    }
}

fn small_button(ui: &mut Ui, row: egui::Rect, right: f32, text: &str) -> bool {
    let rect = egui::Rect::from_min_size(
        egui::pos2(right - 70.0, row.center().y - 8.5),
        Vec2::new(70.0, 17.0),
    );
    let response = ui.interact(
        rect,
        ui.scope_id().with((text, row.top() as i32)),
        Sense::click(),
    );
    let p = warp_palette();
    let danger = text == "Удалить";
    ui.painter().rect_filled(
        rect,
        CornerRadius::same(4),
        if response.hovered() {
            if danger {
                p.err.gamma_multiply(0.18)
            } else {
                p.raised
            }
        } else {
            Color32::TRANSPARENT
        },
    );
    ui.painter().rect_stroke(
        rect,
        CornerRadius::same(4),
        Stroke::new(
            1.0,
            if danger {
                p.err.gamma_multiply(0.55)
            } else {
                p.stroke
            },
        ),
        egui::StrokeKind::Inside,
    );
    ui.painter().text(
        rect.center(),
        Align2::CENTER_CENTER,
        text,
        FontId::new(8.0, FontFamily::Monospace),
        if danger {
            p.err
        } else if response.hovered() {
            p.text
        } else {
            p.dim
        },
    );
    response.clicked()
}

fn draw_text(ui: &Ui, rect: egui::Rect, x: f32, text: &str, size: f32, color: Color32) {
    ui.painter().text(
        egui::pos2(rect.left() + x, rect.center().y),
        Align2::LEFT_CENTER,
        text,
        FontId::new(size, FontFamily::Monospace),
        color,
    );
}

fn draw_text_right(ui: &Ui, rect: egui::Rect, inset: f32, text: &str, size: f32, color: Color32) {
    ui.painter().text(
        egui::pos2(rect.right() - inset, rect.center().y),
        Align2::RIGHT_CENTER,
        text,
        FontId::new(size, FontFamily::Monospace),
        color,
    );
}

fn error_word(count: usize) -> &'static str {
    let tail = count % 100;
    if (11..=14).contains(&tail) {
        "ошибок"
    } else {
        match count % 10 {
            1 => "ошибка",
            2..=4 => "ошибки",
            _ => "ошибок",
        }
    }
}

fn kv(ui: &mut Ui, p: &Palette, key: &str, value: &str) {
    kvw(ui, p, key, value, 100.0);
}

/// Key/value row with a state dot before a coloured value. Used where the
/// same state also appears as a dot in a table, so the two readings match.
fn kv_atom(ui: &mut Ui, p: &Palette, key: &str, value: &str, color: Color32) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 15.0), Sense::hover());
    ui.painter().text(
        egui::pos2(rect.left(), rect.center().y),
        Align2::LEFT_CENTER,
        key,
        FontId::new(9.2, FontFamily::Monospace),
        p.faint,
    );
    let galley = ui.painter().layout_no_wrap(
        truncate(value, 48),
        FontId::new(9.6, FontFamily::Monospace),
        color,
    );
    let value_x = (rect.right() - galley.size().x).max(rect.left() + 108.0);
    ui.painter()
        .circle_filled(egui::pos2(value_x - 10.0, rect.center().y), 2.2, color);
    ui.painter().galley(
        egui::pos2(value_x, rect.center().y - galley.size().y * 0.5),
        galley,
        color,
    );
    let mut x = rect.left() + 106.0;
    let end = (value_x - 16.0).max(x);
    while x < end {
        ui.painter()
            .circle_filled(egui::pos2(x, rect.center().y), 0.55, p.stroke);
        x += 4.0;
    }
}

fn kvw(ui: &mut Ui, p: &Palette, key: &str, value: &str, key_w: f32) {
    kvr(ui, p, key, value, key_w);
}

/// Full-width key/value row: the value is pinned to the column edge and a
/// faint leader fills the gap. Without this every spec block stopped after its
/// longest string and left a 100-600 px dead band inside the card.
fn kvr(ui: &mut Ui, p: &Palette, key: &str, value: &str, key_w: f32) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 15.0), Sense::hover());
    let color = if value == "не задан" || value == "—" {
        p.warn
    } else {
        p.text
    };
    let galley = ui.painter().layout_no_wrap(
        truncate(value, 48).to_owned(),
        FontId::new(9.6, FontFamily::Monospace),
        color,
    );
    ui.painter().text(
        egui::pos2(rect.left(), rect.center().y),
        Align2::LEFT_CENTER,
        key,
        FontId::new(9.2, FontFamily::Monospace),
        p.faint,
    );
    let value_x = (rect.right() - galley.size().x).max(rect.left() + key_w + 8.0);
    ui.painter().galley(
        egui::pos2(value_x, rect.center().y - galley.size().y * 0.5),
        galley,
        color,
    );
    let mut x = rect.left() + key_w + 6.0;
    let end = (value_x - 6.0).max(x);
    while x < end {
        ui.painter()
            .circle_filled(egui::pos2(x, rect.center().y), 0.55, p.stroke);
        x += 4.0;
    }
}

fn empty_line(ui: &mut Ui, p: &Palette, text: &str) {
    ui.label(RichText::new(text).size(9.5).monospace().color(p.faint));
}

fn legend(ui: &mut Ui, p: &Palette, color: Color32, text: &str) {
    dot(ui, color, 2.2);
    ui.label(RichText::new(text).size(8.5).monospace().color(p.dim));
}

fn dash(value: &str) -> &str {
    if value.is_empty() {
        "—"
    } else {
        value
    }
}

fn truncate(text: &str, max: usize) -> String {
    let count = text.chars().count();
    if count <= max {
        return text.to_owned();
    }
    let cut: String = text.chars().take(max.saturating_sub(1)).collect();
    format!("{cut}…")
}

fn clock_time(value: &str) -> String {
    let tail = value.split_once('T').map(|(_, tail)| tail).unwrap_or(value);
    tail.chars().take(8).collect()
}

fn ip_tail(ip: &str, chars: usize) -> String {
    let mut tail: Vec<char> = ip.chars().rev().take(chars).collect();
    tail.reverse();
    tail.into_iter().collect()
}

fn prefix64(ip: &str) -> String {
    if ip.is_empty() {
        return "—".to_owned();
    }
    if ip.contains(':') {
        let parts: Vec<&str> = ip.split(':').collect();
        if parts.len() >= 4 {
            return format!("{}::/64", parts[..4].join(":"));
        }
        return format!("{ip}/64");
    }
    let parts: Vec<&str> = ip.split('.').collect();
    if parts.len() == 4 {
        return format!("{}.{}.{}.0/24", parts[0], parts[1], parts[2]);
    }
    ip.to_owned()
}

fn unique_prefix_count(backends: &[PoolBackend]) -> usize {
    let mut set: BTreeSet<String> = BTreeSet::new();
    for lane in backends {
        if !lane.public_ip.is_empty() {
            set.insert(prefix64(&lane.public_ip));
        }
    }
    set.len()
}

fn prefix_groups(backends: &[PoolBackend]) -> Vec<(String, usize, usize, u64)> {
    let mut map: BTreeMap<String, (usize, usize, u64)> = BTreeMap::new();
    for lane in backends {
        if lane.public_ip.is_empty() {
            continue;
        }
        let entry = map.entry(prefix64(&lane.public_ip)).or_insert((0, 0, 0));
        entry.0 += 1;
        // "starting" is not serving: counting it as live made the prefix
        // table show 1 live / no best latency next to a START lane row.
        if lane.state.eq_ignore_ascii_case("up") {
            entry.1 += 1;
            if lane.latency_ms > 0 {
                entry.2 = if entry.2 == 0 {
                    lane.latency_ms
                } else {
                    entry.2.min(lane.latency_ms)
                };
            }
        }
    }
    let mut rows: Vec<_> = map
        .into_iter()
        .map(|(prefix, (total, up, best))| (prefix, total, up, best))
        .collect();
    rows.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    rows
}

fn colo_counts(backends: &[PoolBackend]) -> Vec<(String, usize)> {
    let mut map: BTreeMap<String, usize> = BTreeMap::new();
    for lane in backends.iter().filter(|lane| lane.up()) {
        let key = if !lane.colo.is_empty() {
            lane.colo.clone()
        } else if !lane.country.is_empty() {
            lane.country.clone()
        } else {
            "—".to_owned()
        };
        *map.entry(key).or_default() += 1;
    }
    let mut rows: Vec<(String, usize)> = map.into_iter().collect();
    rows.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    rows
}

fn radar(ui: &mut Ui, p: &Palette, lanes: &[PoolBackend], time: f32) {
    let width = ui.available_width();
    let (rect, _) = ui.allocate_exact_size(Vec2::new(width, 202.0), Sense::hover());
    let center = egui::pos2(rect.center().x, rect.center().y - 2.0);
    let rx = rect.width() * 0.46;
    let ry = rect.height() * 0.42;
    for ring in 1..=4 {
        let mut points = Vec::with_capacity(97);
        for step in 0..=96 {
            let angle = step as f32 / 96.0 * std::f32::consts::TAU;
            points.push(egui::pos2(
                center.x + rx * ring as f32 / 4.0 * angle.cos(),
                center.y + ry * ring as f32 / 4.0 * angle.sin(),
            ));
        }
        ui.painter().add(egui::Shape::closed_line(
            points,
            Stroke::new(1.0, p.stroke.gamma_multiply(0.62)),
        ));
    }
    ui.painter().line_segment(
        [
            egui::pos2(center.x - rx, center.y),
            egui::pos2(center.x + rx, center.y),
        ],
        Stroke::new(0.5, p.stroke.gamma_multiply(0.55)),
    );
    ui.painter().line_segment(
        [
            egui::pos2(center.x, center.y - ry),
            egui::pos2(center.x, center.y + ry),
        ],
        Stroke::new(0.5, p.stroke.gamma_multiply(0.55)),
    );
    // One thin radial line, not a 26-segment fan: the fan read as an
    // unexplained translucent wedge on top of the map.
    let sweep = time * 0.62;
    ui.painter().line_segment(
        [
            egui::pos2(
                center.x + rx * 0.06 * sweep.cos(),
                center.y + ry * 0.06 * sweep.sin(),
            ),
            egui::pos2(center.x + rx * sweep.cos(), center.y + ry * sweep.sin()),
        ],
        Stroke::new(1.0, p.accent.gamma_multiply(0.08)),
    );
    if lanes.is_empty() {
        ui.painter().text(
            center,
            Align2::CENTER_CENTER,
            "пул выключен",
            FontId::new(11.0, FontFamily::Proportional),
            p.faint,
        );
        return;
    }
    let max_latency = lanes
        .iter()
        .map(|lane| lane.latency_ms)
        .max()
        .unwrap_or(1000)
        .max(250);
    let mut colo_points: BTreeMap<String, (egui::Pos2, usize)> = BTreeMap::new();
    for lane in lanes {
        let hash = fnv(&lane.public_ip);
        let angle = (hash % 10_000) as f32 / 10_000.0 * std::f32::consts::TAU;
        let r = 0.30 + 0.66 * (lane.latency_ms.clamp(0, max_latency) as f32 / max_latency as f32);
        let pos = egui::pos2(
            center.x + rx * r * angle.cos(),
            center.y + ry * r * angle.sin(),
        );
        let color = if lane.up() {
            p.ok
        } else if lane.state.eq_ignore_ascii_case("starting") {
            p.info
        } else {
            p.err
        };
        let pulse = 0.55 + 0.45 * (time * 1.8 + (hash % 360) as f32 * 0.017).sin();
        ui.painter()
            .circle_filled(pos, 5.2, color.gamma_multiply(0.07 * pulse));
        ui.painter().circle_filled(pos, 2.1, color);
        if lane.up() && !lane.colo.is_empty() {
            let entry = colo_points.entry(lane.colo.clone()).or_insert((pos, 0));
            entry.0.x = (entry.0.x + pos.x) * 0.5;
            entry.0.y = (entry.0.y + pos.y) * 0.5;
            entry.1 += 1;
        }
    }
    ui.painter().circle_filled(center, 1.8, p.accent);
    let mut placed: Vec<egui::Pos2> = Vec::new();
    for (colo, (anchor, count)) in colo_points {
        let label = if count > 1 {
            format!("{colo} {count}")
        } else {
            colo
        };
        let mut pos = anchor + Vec2::new(5.0, -5.0);
        for _ in 0..6 {
            if placed.iter().all(|other| other.distance(pos) > 24.0) {
                break;
            }
            pos.y += 11.0;
        }
        placed.push(pos);
        ui.painter().text(
            pos,
            Align2::LEFT_BOTTOM,
            label,
            FontId::new(7.0, FontFamily::Monospace),
            p.faint,
        );
    }
    let mut legend_x = rect.right() - 6.0;
    for (label, color) in [("мёртвые", p.err), ("запуск", p.info), ("живые", p.ok)]
    {
        let galley = ui.painter().layout_no_wrap(
            label.to_owned(),
            FontId::new(7.5, FontFamily::Monospace),
            p.faint,
        );
        legend_x -= galley.size().x + 7.0;
        ui.painter()
            .circle_filled(egui::pos2(legend_x, rect.bottom() - 9.0), 2.0, color);
        ui.painter().galley(
            egui::pos2(legend_x + 4.0, rect.bottom() - 13.0),
            galley,
            p.faint,
        );
        legend_x -= 4.0;
    }
    ui.painter().text(
        egui::pos2(rect.left() + 2.0, rect.bottom() - 9.0),
        Align2::LEFT_CENTER,
        format!(
            "{} {} / {} {}",
            lanes.len(),
            plural(lanes.len(), "линия", "линии", "линий"),
            unique_prefix_count(lanes),
            plural(
                unique_prefix_count(lanes),
                "префикс",
                "префикса",
                "префиксов"
            )
        ),
        FontId::new(8.0, FontFamily::Monospace),
        p.faint,
    );
}

fn conn_label(state: PoolConnectionState) -> &'static str {
    match state {
        PoolConnectionState::Connected => "ПОДКЛЮЧЕН",
        PoolConnectionState::Connecting => "ПОДКЛЮЧЕНИЕ",
        PoolConnectionState::Partial => "ЧАСТИЧНО",
        PoolConnectionState::Unavailable => "НЕДОСТУПЕН",
        PoolConnectionState::Stopped => "ОСТАНОВЛЕН",
    }
}

fn mode_text(mode: &str) -> &str {
    match mode {
        "" => "—",
        "vpn" => "VPN",
        "proxy" => "прокси",
        other => other,
    }
}

fn rotation_text(mode: &str) -> &str {
    match mode {
        "" => "—",
        "manual" => "вручную",
        "round_robin" | "roundrobin" => "по кругу",
        "sticky_destination" => "липкая",
        other => other,
    }
}

fn plural<'a>(count: usize, one: &'a str, few: &'a str, many: &'a str) -> &'a str {
    let n = count % 100;
    if n >= 11 && n <= 14 {
        many
    } else {
        match count % 10 {
            1 => one,
            2..=4 => few,
            _ => many,
        }
    }
}

fn fnv(text: &str) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in text.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn backdrop(ui: &mut Ui, p: &Palette) {
    let rect = ui.max_rect();
    let mut mesh = egui::Mesh::default();
    mesh.colored_vertex(rect.left_top(), p.paper);
    mesh.colored_vertex(rect.right_top(), p.paper);
    mesh.colored_vertex(rect.left_bottom(), p.bg);
    mesh.colored_vertex(rect.right_bottom(), p.bg);
    mesh.add_triangle(0, 1, 2);
    mesh.add_triangle(1, 3, 2);
    ui.painter().add(egui::Shape::mesh(mesh));
    let glow = egui::pos2(rect.right() - 120.0, rect.top() + 6.0);
    for step in (1..=11).rev() {
        let radius = step as f32 * 15.0;
        let alpha = (1.0 + (11 - step) as f32 * 0.32) as u8;
        ui.painter().circle_filled(
            glow,
            radius,
            Color32::from_rgba_unmultiplied(p.accent.r(), p.accent.g(), p.accent.b(), alpha),
        );
    }
}

/// Run the native warp panel on the calling thread. Used by the standalone
/// `wpanel` binary and by the embedded `--gui` mode of `wrouter` (one process
/// per module: daemon + panel share the same OS process).
pub fn run_native(app: WarpApp, size: (f32, f32)) -> eframe::Result<()> {
    // Same renderer selection as the AI panel: RR_PANEL_RENDERER=auto picks
    // Mesa on RDP/VM sessions, and `software` forces it on broken GPU drivers.
    let requested = std::env::var("RR_PANEL_RENDERER")
        .or_else(|_| std::env::var("RR_WPANEL_RENDERER"))
        .ok()
        .and_then(|value| RendererChoice::parse(&value))
        .unwrap_or_default();
    let plan = plan_renderer(requested);
    print_renderer_plan(&plan);
    prepare_renderer(&plan);
    let mut viewport = egui::ViewportBuilder::default()
        .with_title("OmniGate · WARP EGRESS")
        .with_inner_size([size.0, size.1])
        .with_min_inner_size([920.0, 620.0]);
    if std::env::var_os("RR_WPANEL_OFFSCREEN").is_some() {
        viewport = viewport.with_position([-20000.0, -20000.0]);
    }
    let options = eframe::NativeOptions {
        viewport,
        renderer: eframe::Renderer::Glow,
        ..Default::default()
    };
    eframe::run_native(
        "OmniGate · WARP EGRESS",
        options,
        Box::new(move |cc| {
            let mut app = app;
            if let Some(gl) = &cc.gl {
                use eframe::glow::HasContext;
                // SAFETY: the GL context is current on this thread during
                // CreationContext; these queries take no pointers.
                let (vendor, renderer, version) = unsafe {
                    (
                        gl.get_parameter_string(eframe::glow::VENDOR),
                        gl.get_parameter_string(eframe::glow::RENDERER),
                        gl.get_parameter_string(eframe::glow::VERSION),
                    )
                };
                println!("wpanel: GL vendor={vendor} renderer={renderer} version={version}");
            }
            if std::env::var_os("RR_WPANEL_NO_TRAY").is_none() {
                app.attach_tray(tray::Tray::start_with(&cc.egui_ctx));
            }
            Ok(Box::new(app) as Box<dyn eframe::App>)
        }),
    )
}

fn demo_snapshot() -> PoolSnapshot {
    use rr_ui::model::{PoolStatusView, WrouterStatus};
    use rr_ui::pool_api::ActivityEntry;

    let lanes = [
        ("2a09:bac5:48f0:682::a6:13", "FRA", "up", 84, true),
        ("2a09:bac5:48f1:682::a6:11", "FRA", "up", 96, true),
        ("2a09:bac1:47a0:170::a6:12", "AMS", "up", 142, true),
        ("2a09:bac1:4780:170::a6:8", "AMS", "starting", 0, false),
        ("2a09:bac5:27bb:246e::3a1:5e", "WAW", "up", 221, false),
        ("2a09:bac5:4e22:3450::536:2f", "VIE", "down", 0, false),
        ("2a09:bac1:5540:170::a6:4", "FRA", "up", 118, true),
        ("2a09:bac1:5560:170::a6:9", "PRG", "up", 176, true),
        ("2a09:bac1:4a20:170::a6:5", "AMS", "up", 155, true),
        ("2a09:bac5:48f2:682::a6:b", "FRA", "up", 108, true),
        ("2a09:bac5:48f3:682::a6:7", "FRA", "starting", 0, false),
        ("2a09:bac1:7680:480::a6:6", "BUD", "up", 265, true),
    ];
    let backends: Vec<PoolBackend> = lanes
        .iter()
        .enumerate()
        .map(|(i, (ip, colo, state, ms, anycast))| PoolBackend {
            id: format!("slot-{i}"),
            socks_addr: format!("127.0.0.1:{}", 16000 + i),
            http_addr: format!("127.0.0.1:{}", 21000 + i),
            public_ip: (*ip).to_owned(),
            colo: (*colo).to_owned(),
            country: "DE".to_owned(),
            state: (*state).to_owned(),
            endpoint: format!("162.159.192.{}:2408", 1 + i),
            err: String::new(),
            anycast: *anycast,
            latency_ms: *ms,
        })
        .collect();
    let accounts = (0..3)
        .map(|i| PoolAccount {
            id: format!("acct-{i:04}-6b2b36d3"),
            created_at: format!("2026-12-{:02}T09:14:00Z", 10 + i),
            virtual_ip: format!("172.16.0.{}", 2 + i),
            active: i == 0,
            healthy: Some(true),
        })
        .collect();
    let servers = vec![
        PoolEndpoint {
            addr: "162.159.192.1:2408".to_owned(),
            rtt_ms: 18,
            scanned_at: "2026-12-13T04:30:00Z".to_owned(),
            colo: "FRA".to_owned(),
            country: "DE".to_owned(),
            ..Default::default()
        },
        PoolEndpoint {
            addr: "162.159.192.2:2408".to_owned(),
            rtt_ms: 42,
            scanned_at: "2026-12-13T04:30:00Z".to_owned(),
            colo: "AMS".to_owned(),
            country: "NL".to_owned(),
            ..Default::default()
        },
        PoolEndpoint {
            addr: "162.159.192.3:500".to_owned(),
            dead: true,
            fail_count: 3,
            ..Default::default()
        },
        PoolEndpoint {
            addr: "162.159.192.4:2408".to_owned(),
            rtt_ms: 55,
            scanned_at: "2026-12-13T04:30:00Z".to_owned(),
            colo: "AMS".to_owned(),
            country: "NL".to_owned(),
            ..Default::default()
        },
        PoolEndpoint {
            addr: "162.159.192.5:2408".to_owned(),
            rtt_ms: 61,
            scanned_at: "2026-12-13T04:30:00Z".to_owned(),
            colo: "FRA".to_owned(),
            country: "DE".to_owned(),
            ..Default::default()
        },
        PoolEndpoint {
            addr: "162.159.192.6:2408".to_owned(),
            rtt_ms: 88,
            scanned_at: "2026-12-13T04:30:00Z".to_owned(),
            colo: "WAW".to_owned(),
            country: "PL".to_owned(),
            ..Default::default()
        },
        PoolEndpoint {
            addr: "162.159.192.2:2408".to_owned(),
            rtt_ms: 97,
            scanned_at: "2026-12-13T04:30:00Z".to_owned(),
            colo: "PRG".to_owned(),
            country: "CZ".to_owned(),
            ..Default::default()
        },
        PoolEndpoint {
            addr: "162.159.192.8:2408".to_owned(),
            rtt_ms: 112,
            scanned_at: "2026-12-13T04:30:00Z".to_owned(),
            colo: "BUD".to_owned(),
            country: "HU".to_owned(),
            ..Default::default()
        },
        PoolEndpoint {
            addr: "162.159.192.9:2408".to_owned(),
            rtt_ms: 124,
            scanned_at: "2026-12-13T04:30:00Z".to_owned(),
            colo: "VIE".to_owned(),
            country: "AT".to_owned(),
            ..Default::default()
        },
        PoolEndpoint {
            addr: "162.159.192.10:2408".to_owned(),
            rtt_ms: 133,
            scanned_at: "2026-12-13T04:30:00Z".to_owned(),
            colo: "AMS".to_owned(),
            country: "NL".to_owned(),
            ..Default::default()
        },
        PoolEndpoint {
            addr: "162.159.192.11:2408".to_owned(),
            rtt_ms: 147,
            scanned_at: "2026-12-13T04:30:00Z".to_owned(),
            colo: "FRA".to_owned(),
            country: "DE".to_owned(),
            ..Default::default()
        },
        PoolEndpoint {
            addr: "162.159.192.12:500".to_owned(),
            dead: true,
            fail_count: 5,
            ..Default::default()
        },
    ];
    PoolSnapshot {
        status: Some(WrouterStatus {
            connected: true,
            public_ip: "2a09:bac5:48f0:682::a6:13".to_owned(),
            warp_on: true,
            latency_ms: 84,
            socks_addr: "127.0.0.1:16000".to_owned(),
            http_addr: "127.0.0.1:21000".to_owned(),
            server: "162.159.192.1:2408".to_owned(),
            colo: "FRA".to_owned(),
            rotate_mode: "manual".to_owned(),
            mode: "proxy".to_owned(),
            version: "0.1.0-demo".to_owned(),
            pool_enabled: true,
            pool_active: 9,
            pool_size: 12,
            pool_unique: 12,
            pool_anycast: 9,
            pool_rotation: "round_robin".to_owned(),
            ..Default::default()
        }),
        pool: Some(PoolStatusView {
            enabled: true,
            state: "running".to_owned(),
            size: 12,
            backends,
            epoch: Some(12),
        }),
        accounts,
        active_account: "acct-0000-6b2b36d3".to_owned(),
        servers,
        activity: {
            let mut rows = vec![
                ActivityEntry {
                    time: "04:31:12".to_owned(),
                    action: "pool.rotate".to_owned(),
                    detail: "respawned=6".to_owned(),
                    ok: true,
                    err: String::new(),
                },
                ActivityEntry {
                    time: "04:29:48".to_owned(),
                    action: "accounts.swap_ip".to_owned(),
                    detail: "active=acct-0000".to_owned(),
                    ok: true,
                    err: String::new(),
                },
                ActivityEntry {
                    time: "04:27:03".to_owned(),
                    action: "servers.scan".to_owned(),
                    detail: "found=42".to_owned(),
                    ok: true,
                    err: String::new(),
                },
                ActivityEntry {
                    time: "04:24:51".to_owned(),
                    action: "pool.redraw".to_owned(),
                    detail: "slot=4".to_owned(),
                    ok: false,
                    err: "handshake timeout".to_owned(),
                },
                ActivityEntry {
                    time: "04:21:18".to_owned(),
                    action: "pool.start".to_owned(),
                    detail: "lanes=12".to_owned(),
                    ok: true,
                    err: String::new(),
                },
                ActivityEntry {
                    time: "04:19:02".to_owned(),
                    action: "accounts.register".to_owned(),
                    detail: "acct-0002".to_owned(),
                    ok: true,
                    err: String::new(),
                },
                ActivityEntry {
                    time: "04:16:40".to_owned(),
                    action: "pool.redraw".to_owned(),
                    detail: "slot=7".to_owned(),
                    ok: true,
                    err: String::new(),
                },
                ActivityEntry {
                    time: "04:14:22".to_owned(),
                    action: "accounts.swap_ip".to_owned(),
                    detail: "active=acct-0001".to_owned(),
                    ok: true,
                    err: String::new(),
                },
                ActivityEntry {
                    time: "04:11:08".to_owned(),
                    action: "pool.rotate".to_owned(),
                    detail: "respawned=4".to_owned(),
                    ok: true,
                    err: String::new(),
                },
                ActivityEntry {
                    time: "04:08:55".to_owned(),
                    action: "pool.redraw".to_owned(),
                    detail: "slot=9".to_owned(),
                    ok: false,
                    err: "handshake timeout".to_owned(),
                },
                ActivityEntry {
                    time: "04:05:31".to_owned(),
                    action: "servers.scan".to_owned(),
                    detail: "found=42".to_owned(),
                    ok: true,
                    err: String::new(),
                },
                ActivityEntry {
                    time: "04:02:14".to_owned(),
                    action: "pool.start".to_owned(),
                    detail: "lanes=12".to_owned(),
                    ok: true,
                    err: String::new(),
                },
                ActivityEntry {
                    time: "03:58:40".to_owned(),
                    action: "accounts.register".to_owned(),
                    detail: "acct-0001".to_owned(),
                    ok: true,
                    err: String::new(),
                },
                ActivityEntry {
                    time: "03:55:02".to_owned(),
                    action: "pool.redraw".to_owned(),
                    detail: "slot=2".to_owned(),
                    ok: true,
                    err: String::new(),
                },
                ActivityEntry {
                    time: "03:51:37".to_owned(),
                    action: "accounts.register".to_owned(),
                    detail: "acct-0000".to_owned(),
                    ok: true,
                    err: String::new(),
                },
            ];
            rows.reverse();
            rows
        },
        logs: vec![
            "wrouter: pool enabled size=12 driver=warp".to_owned(),
            "wrouter: lane 0 up 2a09:bac5:48f0:682::a6:13 colo=FRA".to_owned(),
            "wrouter: lane 4 starting endpoint=162.159.192.2:2408".to_owned(),
        ],
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix64_reduces_ipv6_to_first_four_hextets() {
        assert_eq!(
            prefix64("2a09:bac5:48f0:682::a6:13"),
            "2a09:bac5:48f0:682::/64"
        );
        assert_eq!(prefix64(""), "—");
        assert_eq!(prefix64("192.0.2.17"), "192.0.2.0/24");
    }

    #[test]
    fn unique_prefix_counts_distinct_prefixes() {
        let snapshot = demo_snapshot();
        let backends = &snapshot.pool.as_ref().unwrap().backends;
        assert_eq!(unique_prefix_count(backends), 12);
    }

    #[test]
    fn colo_counts_sort_by_live_lanes() {
        let snapshot = demo_snapshot();
        let rows = colo_counts(&snapshot.pool.as_ref().unwrap().backends);
        assert_eq!(rows.first().map(|row| row.0.as_str()), Some("FRA"));
        assert!(rows.iter().all(|(_, count)| *count > 0));
    }
}
