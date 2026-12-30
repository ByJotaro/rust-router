//! rr-wui: the warp-router panel.
//!
//! A deliberately compact sibling of the AI gateway panel: same graphite and
//! ember palette, same card geometry and masthead. It shares the visual kit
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
use rr_ui::home::{spaced_job, window_active, window_visible, AMBIENT_FRAME};
use rr_ui::model::{PoolAccount, PoolBackend, PoolEndpoint, PoolSnapshot};
use rr_ui::pool_api::{PoolAction, PoolConnectionState, PoolMsg, PoolSession};
use rr_ui::theme::{
    self, Palette, CARD_PAD_X, CARD_PAD_Y, CORNER, CORNER_SM, PAGE_PAD_X, PAGE_PAD_Y,
    PAGE_RIGHT_GUTTER, PALETTE,
};
use rr_ui::widgets::{dot, masthead, route_icon, status_pill, window_button, WindowGlyph};

pub mod tray;

const SIDEBAR: f32 = 208.0;
const REFRESH_INTERVAL: Duration = Duration::from_secs(3);
const RESPONSE_POLL: Duration = Duration::from_millis(250);
const BACKGROUND_POLL: Duration = Duration::from_millis(500);
const NOTICE_TTL: Duration = Duration::from_secs(12);

/// Warp router is the sibling module of the AI router, so it now uses the
/// same graphite + ember instrument palette instead of the old steel accent.
/// Failure stays a brighter red; the accent only marks identity and selection.
pub fn warp_palette() -> Palette {
    PALETTE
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
        if std::env::var_os("RR_WPANEL_SHOT").is_some() {
            return 1.0;
        }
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
        // Rebuilding FontDefinitions + Visuals every frame forced a fresh
        // font atlas and style pass on each repaint. Apply once per egui
        // context (kittest/headless contexts each get their own marker).
        let marker = egui::Id::unique("rr-wui-theme-applied");
        if ctx.data(|data| data.get_temp::<bool>(marker)).is_none() {
            theme::apply_with(&ctx, p);
            // Same wheel step as the AI panel: the default 40 px notch crawls
            // on a dense page, 180 px moves a card row or a few table rows.
            ctx.options_mut(|options| {
                options.input_options.line_scroll_speed = 180.0;
            });
            ctx.data_mut(|data| data.insert_temp(marker, true));
        }
        self.sidebar(ui, &p);
        egui::CentralPanel::default()
            .frame(
                Frame::new()
                    .fill(p.bg)
                    .inner_margin(Margin::symmetric(0, 0)),
            )
            .show(ui, |ui| {
                backdrop(ui, &p);
                self.app_header(ui, &p);
                self.header_notice(ui, &p);
                let content_rect = ui
                    .available_rect_before_wrap()
                    .shrink2(egui::vec2(PAGE_PAD_X, PAGE_PAD_Y));
                ui.scope_builder(UiBuilder::new().max_rect(content_rect), |ui| {
                    // Clip against the content rect: scrolled cards must not
                    // paint through the fixed masthead.
                    ui.set_clip_rect(content_rect);
                    let reveal = self.reveal();
                    ui.set_opacity(reveal);
                    ui.add_space((1.0 - reveal) * 8.0);
                    egui::ScrollArea::vertical()
                        .id_salt("warp-page")
                        .auto_shrink([false, false])
                        .max_height(content_rect.height())
                        .scroll_bar_visibility(
                            egui::scroll_area::ScrollBarVisibility::AlwaysVisible,
                        )
                        .show(ui, |ui| {
                            // Root spacing is explicit in WARP: helpers and
                            // add_space calls must not silently accumulate the
                            // default 7 px item gap on top of every row.
                            ui.spacing_mut().item_spacing.y = 0.0;
                            let width = ui.available_width();
                            ui.set_max_width((width - PAGE_RIGHT_GUTTER).max(320.0));
                            match self.screen {
                                WScreen::Overview => self.overview(ui, &p),
                                WScreen::Lanes => self.lanes(ui, &p),
                                WScreen::Accounts => self.accounts_page(ui, &p),
                                WScreen::Servers => self.servers_page(ui, &p),
                                WScreen::Journal => self.journal_page(ui, &p),
                                WScreen::Settings => self.settings_page(ui, &p),
                            }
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
            .frame(
                Frame::new()
                    .fill(p.panel)
                    .stroke(Stroke::new(1.0, p.stroke))
                    .inner_margin(Margin {
                        left: 12,
                        right: 12,
                        top: 16,
                        bottom: 10,
                    }),
            )
            .show(ui, |ui| {
                let full = ui.max_rect();
                ui.allocate_ui_with_layout(
                    Vec2::new(ui.available_width(), ui.available_height()),
                    Layout::top_down(Align::Min),
                    |ui| {
                        ui.spacing_mut().item_spacing.y = 0.0;
                        ui.horizontal(|ui| {
                            ui.spacing_mut().item_spacing.x = 0.0;
                            ui.add_space(8.0);
                            let (mark, _) =
                                ui.allocate_exact_size(Vec2::new(28.0, 37.3), Sense::hover());
                            let logo = egui::Rect::from_min_size(
                                egui::pos2(mark.left(), mark.top() + 4.65),
                                Vec2::new(28.0, 28.0),
                            );
                            ui.painter()
                                .rect_filled(logo, CornerRadius::same(8), p.accent);
                            ui.painter().circle_stroke(
                                logo.center(),
                                6.6,
                                Stroke::new(2.2, p.panel),
                            );
                            ui.add_space(8.0);
                            ui.vertical(|ui| {
                                ui.spacing_mut().item_spacing.y = 0.0;
                                ui.label(
                                    RichText::new("OmniGate")
                                        .font(theme::semibold(17.0))
                                        .color(p.text),
                                );
                                ui.add_space(2.0);
                                ui.label(
                                    RichText::new("WARP EGRESS")
                                        .size(8.5)
                                        .monospace()
                                        .color(p.faint),
                                );
                            });
                        });
                        ui.add_space(18.7);
                        // The footer is drawn in its own child Ui anchored to
                        // the panel bottom. A nested Panel::bottom followed by
                        // CentralPanel painted the nav fill over the top ~60 px
                        // of the footer (measured 2026-12-22), so the pool
                        // card lives in a dedicated child rect.
                        const FOOTER_H: f32 = 92.0;
                        let footer_rect = egui::Rect::from_min_max(
                            egui::pos2(full.left(), full.bottom() - FOOTER_H),
                            full.right_bottom(),
                        );
                        let inner = footer_rect.shrink2(Vec2::new(0.0, 6.0));
                        let mut footer_ui = ui.new_child(
                            UiBuilder::new()
                                .id_salt("warp-sidebar-footer")
                                .max_rect(inner)
                                .layout(Layout::top_down(Align::Min)),
                        );
                        footer_ui.set_width(full.width());
                        footer_ui.spacing_mut().item_spacing.y = 0.0;
                        footer_ui.set_clip_rect(inner);
                        self.sidebar_footer(&mut footer_ui, p);
                        for (screen, label) in SCREENS {
                            if ui.cursor().top() + 49.0 > footer_rect.top() - 4.0 {
                                break;
                            }
                            let selected = self.screen == screen;
                            if nav_row(ui, p, label, screen, selected).clicked() {
                                target = screen;
                            }
                            ui.add_space(1.0);
                        }
                    },
                );
            });
        self.set_screen(target);
    }

    fn sidebar_footer(&self, ui: &mut Ui, p: &Palette) {
        // Same rail grammar as the AI panel: one compact pool card pinned to
        // the bottom and the version line under it. The old footer stacked a
        // caption, 26 px counter, meter, prefixes, rotation, active exit,
        // connection state and version; at 240 px it read as a second page
        // and squeezed the navigation list.
        let width = ui.available_width();
        let (rule, _) = ui.allocate_exact_size(Vec2::new(width, 1.0), Sense::hover());
        ui.painter()
            .rect_filled(rule, CornerRadius::ZERO, p.stroke.gamma_multiply(0.7));
        ui.add_space(7.0);
        let total = self.total().max(1);
        let up = self.up();
        let color = if up == 0 {
            p.err
        } else if up < total {
            p.warn
        } else {
            p.ok
        };
        let status = self.status();
        let (rect, _) = ui.allocate_exact_size(Vec2::new(width, 50.0), Sense::hover());
        ui.painter()
            .rect_filled(rect, CornerRadius::same(8), p.panel_alt);
        let inner = rect.shrink2(Vec2::new(9.0, 6.0));
        let mut child = ui.new_child(
            UiBuilder::new()
                .id_salt("warp-sidebar-pool")
                .max_rect(inner)
                .layout(Layout::top_down(Align::Min)),
        );
        child.set_width(inner.width());
        child.spacing_mut().item_spacing.y = 0.0;
        child.horizontal(|ui| {
            ui.spacing_mut().item_spacing.x = 4.0;
            dot(ui, color, 2.5);
            ui.label(RichText::new("пул").size(10.0).monospace().color(p.faint));
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.label(
                    RichText::new(format!("{} / {}", up, self.total()))
                        .size(11.0)
                        .monospace()
                        .strong()
                        .color(p.text),
                );
            });
        });
        child.add_space(4.0);
        let (meter, _) = child.allocate_exact_size(Vec2::new(inner.width(), 3.0), Sense::hover());
        child.painter().rect_filled(meter, 2.0, p.stroke);
        let alive = up.min(total);
        if alive > 0 {
            child.painter().rect_filled(
                egui::Rect::from_min_size(
                    meter.min,
                    Vec2::new(meter.width() * alive as f32 / total as f32, 3.0),
                ),
                2.0,
                color,
            );
        }
        child.add_space(5.0);
        let latency = status
            .filter(|s| s.latency_ms > 0)
            .map(|s| format!("{} ms", s.latency_ms))
            .unwrap_or_else(|| "— ms".to_owned());
        child.horizontal(|ui| {
            ui.label(
                RichText::new(format!("{} /64", self.unique_prefixes()))
                    .size(9.5)
                    .monospace()
                    .color(p.faint),
            );
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.label(RichText::new(latency).size(9.5).monospace().color(p.dim));
            });
        });
        ui.add_space(6.0);
        let version = self
            .status()
            .map(|status| warp_version_label(&status.version))
            .unwrap_or_else(|| "—".to_owned());
        ui.label(
            RichText::new(format!("{version} · wrouter"))
                .size(9.5)
                .monospace()
                .color(p.faint),
        );
    }

    fn screen_meta(&self) -> (&'static str, &'static str, &'static str) {
        match self.screen {
            WScreen::Overview => (
                "ОБЗОР",
                "Пул egress",
                "WARP-линии, префиксы /64 и ротация в одном контуре",
            ),
            WScreen::Lanes => (
                "ЛИНИИ",
                "Линии и префиксы",
                "каждая линия — отдельный туннель; слабый префикс уходит в перерисовку",
            ),
            WScreen::Accounts => (
                "АККАУНТЫ",
                "Аккаунты WARP",
                "активный аккаунт задаёт туннель; смена аккаунта — новый /64",
            ),
            WScreen::Servers => (
                "СЕРВЕРЫ",
                "Серверы WARP",
                "скан находит ближайшие edge-адреса; выбранный endpoint задаёт colo",
            ),
            WScreen::Journal => (
                "ЖУРНАЛ",
                "События и демон",
                "активность пула и stdout wrouter без догадок",
            ),
            WScreen::Settings => (
                "НАСТРОЙКИ",
                "Control API и пул",
                "размер пула, ротация и каталог конфигурации",
            ),
        }
    }

    /// Fixed masthead shared with the AI panel: full-width paper band, the
    /// page title on the left, live connection state and OS window controls
    /// on the right. The eyebrow (`WARP ROUTER / section`) and the API URL
    /// moved out of the band: at the fixed 1180 px window they stole width
    /// from the title and made the two sibling panels read differently.
    fn app_header(&mut self, ui: &mut Ui, p: &Palette) {
        let (_, title, sub) = self.screen_meta();
        let mut window_command: Option<egui::ViewportCommand> = None;
        masthead(ui, p, |ui| {
            ui.spacing_mut().item_spacing.x = 0.0;
            ui.label(
                RichText::new(title)
                    .font(theme::bold_sans(22.0))
                    .color(p.text),
            );
            if !sub.is_empty() {
                ui.add_space(10.0);
                ui.add(
                    egui::Label::new(
                        RichText::new(truncate_text(sub, 78))
                            .size(11.5)
                            .color(p.dim),
                    )
                    .truncate(),
                );
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.spacing_mut().item_spacing.x = 6.0;
                for glyph in [
                    WindowGlyph::Close,
                    WindowGlyph::Maximize,
                    WindowGlyph::Minimize,
                ] {
                    if let Some(command) = window_button(ui, p, glyph) {
                        window_command = Some(command);
                    }
                }
                let (rule, _) = ui.allocate_exact_size(Vec2::new(1.0, 26.0), Sense::hover());
                ui.painter()
                    .rect_filled(rule, CornerRadius::ZERO, p.stroke.gamma_multiply(0.8));
                ui.add_space(2.0);
                let mode = self
                    .status()
                    .map(|status| status.mode.as_str())
                    .unwrap_or("proxy");
                status_pill(
                    ui,
                    if mode.eq_ignore_ascii_case("vpn") {
                        "VPN"
                    } else {
                        "ПРОКСИ"
                    },
                    p.info,
                );
                let (text, color) = self.conn_badge();
                status_pill(ui, text, color);
                if self.busy {
                    ui.spinner();
                }
            });
        });
        if let Some(command) = window_command {
            ui.ctx().send_viewport_cmd(command);
        }
    }

    /// Transient notices float above the page instead of entering the flow:
    /// an API error must not push a viewport-tight page like Accounts down.
    fn header_notice(&self, ui: &mut Ui, p: &Palette) {
        let mut payload: Option<(String, Color32)> = None;
        if let Some(notice) = &self.notice {
            if notice.at.elapsed() < Duration::from_secs(12) {
                payload = Some((notice.text.clone(), if notice.error { p.err } else { p.ok }));
            }
        }
        if payload.is_none()
            && !self.conn_detail.is_empty()
            && self.conn == PoolConnectionState::Unavailable
        {
            payload = Some((self.conn_detail.clone(), p.err));
        }
        let Some((text, color)) = payload else {
            return;
        };
        let text = truncate_text(&text.replace('\n', " "), 128);
        egui::Area::new(egui::Id::unique("warp-notice"))
            .order(egui::Order::Foreground)
            .anchor(Align2::CENTER_BOTTOM, [0.0, -14.0])
            .show(ui.ctx(), |ui| {
                Frame::new()
                    .fill(p.raised)
                    .stroke(Stroke::new(1.0, color.gamma_multiply(0.55)))
                    .corner_radius(CORNER_SM)
                    .inner_margin(Margin::symmetric(12, 7))
                    .show(ui, |ui| {
                        ui.label(RichText::new(text).size(10.5).monospace().color(color));
                    });
            });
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
            let gap = 24.0;
            let left_w = ((width - gap) * 0.54).max(320.0);
            let right_w = (width - left_w - gap).max(220.0);
            let top = ui.cursor().top();
            let start = ui.cursor().left();
            let sep_x = start + left_w + gap * 0.5;
            ui.allocate_ui_with_layout(
                Vec2::new(width, 260.0),
                Layout::left_to_right(Align::Min),
                |ui| {
                    ui.spacing_mut().item_spacing.x = 0.0;
                    ui.allocate_ui_with_layout(
                        Vec2::new(left_w, 260.0),
                        Layout::top_down(Align::Min),
                        |ui| {
                            ui.spacing_mut().item_spacing.y = 0.0;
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
                    ui.add_space(gap);
                    ui.allocate_ui_with_layout(
                        Vec2::new(right_w, 260.0),
                        Layout::top_down(Align::Min),
                        |ui| {
                            ui.spacing_mut().item_spacing.y = 0.0;
                            section_row(
                                ui,
                                p,
                                "ТЕКУЩИЙ ВЫХОД",
                                &format!(
                                    "обновлено {:.0} с назад",
                                    self.last_refresh.elapsed().as_secs_f64()
                                ),
                            );
                            let status = self.status().cloned().unwrap_or_default();
                            let active_account = self
                                .snap
                                .as_ref()
                                .map(|snap| snap.active_account.clone())
                                .unwrap_or_default();
                            ui.add_space(6.0);
                            ui.horizontal(|ui| {
                                dot(ui, if status.warp_on { p.ok } else { p.warn }, 3.2);
                                ui.add_space(7.0);
                                ui.label(
                                    RichText::new(dash(&status.public_ip))
                                        .size(15.0)
                                        .monospace()
                                        .color(p.text),
                                );
                                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                    let label = if status.warp_on {
                                        "WARP активен"
                                    } else {
                                        "WARP неактивен"
                                    };
                                    ui.label(
                                        RichText::new(label).size(11.0).color(if status.warp_on {
                                            p.ok
                                        } else {
                                            p.warn
                                        }),
                                    );
                                });
                            });
                            ui.add_space(10.0);
                            kvw(ui, p, "COLO", dash(&status.colo), 78.0);
                            kvw(ui, p, "Сервер", dash(host_only(&status.server)), 78.0);
                            kvw(ui, p, "SOCKS", dash(&status.socks_addr), 78.0);
                            kvw(ui, p, "HTTP", dash(&status.http_addr), 78.0);
                            kvw(
                                ui,
                                p,
                                "Аккаунт",
                                &if active_account.is_empty() {
                                    "—".to_owned()
                                } else {
                                    truncate(&active_account, 28)
                                },
                                78.0,
                            );
                            kvw(
                                ui,
                                p,
                                "Задержка",
                                &if status.latency_ms > 0 {
                                    format!("{} ms", status.latency_ms)
                                } else {
                                    "—".to_owned()
                                },
                                78.0,
                            );
                            let footer_top = ui.max_rect().bottom() - 48.0;
                            if ui.cursor().top() < footer_top {
                                ui.add_space(footer_top - ui.cursor().top());
                            }
                            ui.label(
                                RichText::new(format!(
                                    "{} активных аккаунтов · {} /64 в пуле",
                                    self.active_accounts(),
                                    self.unique_prefixes()
                                ))
                                .size(10.5)
                                .color(p.faint),
                            );
                            ui.add_space(4.0);
                            ui.horizontal(|ui| {
                                let rotate = egui::Button::new(
                                    RichText::new("Ротация").size(11.0).monospace().color(p.bg),
                                )
                                .fill(p.accent)
                                .stroke(Stroke::new(1.0, p.accent))
                                .min_size(Vec2::new(0.0, 28.0));
                                if ui.add(rotate).clicked() {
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
                        egui::Rangef::new(top + 2.0, top + 258.0),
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
        let gap = 24.0;
        let left_w = ((width - gap) * 0.58).floor();
        let right_w = (width - left_w - gap).max(220.0);
        let top = ui.cursor().top();
        let start = ui.cursor().left();
        let sep_x = start + left_w + gap * 0.5;
        let mut go_lanes = false;
        let mut go_journal = false;
        ui.allocate_ui_with_layout(
            Vec2::new(width, 226.0),
            Layout::left_to_right(Align::Min),
            |ui| {
                ui.spacing_mut().item_spacing.x = 0.0;
                ui.allocate_ui_with_layout(
                    Vec2::new(left_w, 226.0),
                    Layout::top_down(Align::Min),
                    |ui| {
                        ui.spacing_mut().item_spacing.y = 0.0;
                        let shown = 7;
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
                        ui.scope(|ui| {
                            ui.spacing_mut().item_spacing.y = 0.0;
                            for lane in lanes.iter().take(shown) {
                                mini_lane(ui, p, lane);
                            }
                        });
                        ui.with_layout(Layout::bottom_up(Align::Min), |ui| {
                            if text_button_small(ui, p, "все линии →") {
                                go_lanes = true;
                            }
                        });
                    },
                );
                ui.add_space(gap);
                ui.allocate_ui_with_layout(
                    Vec2::new(right_w, 226.0),
                    Layout::top_down(Align::Min),
                    |ui| {
                        ui.spacing_mut().item_spacing.y = 0.0;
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
                            ui.spacing_mut().item_spacing.y = 0.0;
                            for entry in rows {
                                let (rect, _) = ui.allocate_exact_size(
                                    Vec2::new(ui.available_width(), 23.0),
                                    Sense::hover(),
                                );
                                draw_text(ui, rect, 0.0, &clock_time(&entry.time), 10.6, p.faint);
                                ui.painter().circle_filled(
                                    egui::pos2(rect.left() + 58.0, rect.center().y),
                                    2.4,
                                    if entry.ok { p.ok } else { p.err },
                                );
                                let action = fit_text(ui, &entry.action, 10.6, 124.0);
                                draw_text(ui, rect, 68.0, &action, 10.6, p.dim);
                                let has_err = !entry.err.is_empty();
                                let err_col = if has_err { 104.0 } else { 0.0 };
                                let detail_w = (rect.width() - 200.0 - err_col - 8.0).max(24.0);
                                let detail = fit_text(ui, &entry.detail, 10.6, detail_w);
                                draw_text(ui, rect, 200.0, &detail, 10.6, p.dim);
                                if has_err {
                                    let err = fit_text(ui, &entry.err, 10.2, 100.0);
                                    draw_text_right(ui, rect, 4.0, &err, 10.2, p.err);
                                }
                            }
                        });
                        ui.with_layout(Layout::bottom_up(Align::Min), |ui| {
                            if text_button_small(ui, p, "журнал →") {
                                go_journal = true;
                            }
                        });
                    },
                );
                ui.painter().vline(
                    sep_x,
                    egui::Rangef::new(top + 2.0, top + 224.0),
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
        ui.horizontal_wrapped(|ui| {
            ui.label(
                RichText::new("ФИЛЬТР")
                    .size(10.5)
                    .monospace()
                    .color(p.faint),
            );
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
                        .size(10.0)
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
            let avail = ui.available_height();
            lane_header(ui, p);
            // Whole-row viewport capped by the space left after the summary,
            // prefix card and footer, so long lane lists never push them off.
            let max_table = (avail - 200.0).max(56.0);
            let height = (backends.len().max(1) as f32 * 32.0).min(max_table);
            ui.spacing_mut().item_spacing.y = 0.0;
            if backends.is_empty() {
                ui.add_space(14.0);
                empty_line(
                    ui,
                    p,
                    if self.snap.is_none() {
                        "загрузка снимка пула…"
                    } else {
                        "линий под этот фильтр нет"
                    },
                );
                ui.add_space(14.0);
            } else {
                // 256 live lanes made the old eager loop paint every row each
                // frame. show_rows keeps the same 28 px rows but only builds
                // the visible slice.
                egui::ScrollArea::vertical()
                    .id_salt("lane-table")
                    .max_height(height)
                    .min_scrolled_height(height)
                    .scroll_bar_visibility(egui::scroll_area::ScrollBarVisibility::AlwaysVisible)
                    .auto_shrink([false, false])
                    .show_rows(ui, 32.0, backends.len(), |ui, range| {
                        for (index, lane) in backends
                            .iter()
                            .enumerate()
                            .skip(range.start)
                            .take(range.len())
                        {
                            if lane_row(ui, p, index, lane) {
                                self.act(PoolAction::RedrawLane {
                                    id: lane.id.clone(),
                                });
                            }
                        }
                    });
            }
            ui.add_space(4.0);
            ui.label(
                RichText::new(format!(
                    "показано {} · живых {} · вне пула {}",
                    backends.len(),
                    self.up(),
                    self.total().saturating_sub(self.up())
                ))
                .size(10.0)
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
                    &format!(
                        "{} из {} · {} {}",
                        shown,
                        groups.len(),
                        dupes,
                        prefix_dupe_word(dupes)
                    ),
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
                        FontId::new(10.0, FontFamily::Monospace),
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
                            FontId::new(10.0, FontFamily::Monospace),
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
                        draw_text(ui, rect, left, prefix, 9.6, p.text);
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
                                FontId::new(9.6, FontFamily::Monospace),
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
            ui.spacing_mut().item_spacing.x = 8.0;
            let create = egui::Button::new(
                RichText::new("Создать")
                    .size(11.2)
                    .monospace()
                    .color(p.bg)
                    .strong(),
            )
            .fill(p.accent)
            .stroke(Stroke::new(1.0, p.accent))
            .min_size(Vec2::new(0.0, 28.0));
            if ui.add(create).clicked() {
                self.act(PoolAction::CreateAccounts {
                    count: self.account_count,
                    delay_s: 1,
                });
            }
            ui.label(
                RichText::new("КОЛИЧЕСТВО")
                    .size(10.2)
                    .monospace()
                    .color(p.faint),
            );
            ui.add_sized(
                [72.0, 28.0],
                egui::DragValue::new(&mut self.account_count)
                    .range(1..=20)
                    .speed(1.0)
                    .suffix(" шт"),
            );
            if text_button(ui, p, "Сменить IP") {
                self.act(PoolAction::SwapIp);
            }
            ui.label(
                RichText::new("смена аккаунта = новый /64")
                    .size(10.6)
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
                    .size(10.8)
                    .monospace()
                    .color(p.dim),
                );
            });
        });
        ui.add_space(8.0);
        if let Some(id) = self.delete_confirm.clone() {
            ui.horizontal(|ui| {
                ui.spacing_mut().item_spacing.x = 8.0;
                ui.label(
                    RichText::new(format!("удалить {}?", truncate(&id, 24)))
                        .size(10.2)
                        .monospace()
                        .color(p.warn),
                );
                if text_button(ui, p, "Удалить") {
                    self.delete_confirm = None;
                    self.act(PoolAction::DeleteAccount { id });
                }
                if text_button(ui, p, "Отмена") {
                    self.delete_confirm = None;
                }
            });
            ui.add_space(8.0);
        }
        surface(ui, p, |ui| {
            account_header(ui, p);
            // Three 48 px rows fill the same vertical budget as the old four
            // cramped 36 px rows; longer lists scroll inside the table.
            let visible_rows = accounts.len().clamp(1, 3);
            let height = visible_rows as f32 * 48.0;
            ui.spacing_mut().item_spacing.y = 0.0;
            if accounts.is_empty() {
                ui.add_space(14.0);
                empty_line(ui, p, "аккаунтов нет — создайте первый");
                ui.add_space(14.0);
            } else {
                egui::ScrollArea::vertical()
                    .id_salt("account-table")
                    .max_height(height)
                    .min_scrolled_height(height)
                    .scroll_bar_visibility(egui::scroll_area::ScrollBarVisibility::AlwaysVisible)
                    .auto_shrink([false, false])
                    .show_rows(ui, 48.0, accounts.len(), |ui, range| {
                        for account in accounts.iter().skip(range.start).take(range.len()) {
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
                                    self.delete_confirm = Some(id);
                                }
                                AccountAction::None => {}
                            }
                        }
                    });
            }
        });
        if let Some(status) = self.status() {
            ui.add_space(8.0);
            surface(ui, p, |ui| {
                section_row(ui, p, "АКТИВНАЯ ИДЕНТИЧНОСТЬ", "аккаунт + выход");
                let active_account = accounts.iter().find(|account| account.active);
                let active_id = active_account
                    .map(|account| account.id.as_str())
                    .unwrap_or(active.as_str());
                let active_virtual = active_account
                    .map(|account| account.virtual_ip.as_str())
                    .unwrap_or("—");
                let col_w = (ui.available_width() - 24.0) * 0.5;
                let (rect, _) =
                    ui.allocate_exact_size(Vec2::new(ui.available_width(), 92.0), Sense::hover());
                let left = egui::Rect::from_min_size(rect.min, Vec2::new(col_w, rect.height()));
                let right = egui::Rect::from_min_size(
                    egui::pos2(rect.right() - col_w, rect.top()),
                    Vec2::new(col_w, rect.height()),
                );
                ui.painter().vline(
                    rect.center().x,
                    egui::Rangef::new(rect.top() + 4.0, rect.bottom() - 4.0),
                    Stroke::new(1.0, p.stroke.gamma_multiply(0.8)),
                );
                let mut draw_identity = |line_rect: egui::Rect, caption: &str, value: &str| {
                    let mut child = ui.new_child(
                        UiBuilder::new()
                            .max_rect(line_rect)
                            .layout(Layout::top_down(Align::Min)),
                    );
                    child.spacing_mut().item_spacing.y = 2.0;
                    child.add(egui::Label::new(spaced_job(
                        &caption.to_uppercase(),
                        10.0,
                        p.dim,
                        1.4,
                    )));
                    child.label(
                        RichText::new(fit_text(&child, value, 17.0, col_w))
                            .font(FontId::monospace(17.0))
                            .color(p.text),
                    );
                };
                draw_identity(
                    egui::Rect::from_min_size(left.min, Vec2::new(col_w, 42.0)),
                    "Виртуальный IP",
                    active_virtual,
                );
                draw_identity(
                    egui::Rect::from_min_size(
                        egui::pos2(left.left(), left.top() + 46.0),
                        Vec2::new(col_w, 42.0),
                    ),
                    "WARP /64",
                    &prefix64(&status.public_ip),
                );
                draw_identity(
                    egui::Rect::from_min_size(right.min, Vec2::new(col_w, 42.0)),
                    "Аккаунт",
                    active_id,
                );
                let mut exit_child = ui.new_child(
                    UiBuilder::new()
                        .max_rect(egui::Rect::from_min_size(
                            egui::pos2(right.left(), right.top() + 46.0),
                            Vec2::new(col_w, 42.0),
                        ))
                        .layout(Layout::top_down(Align::Min)),
                );
                exit_child.spacing_mut().item_spacing.y = 2.0;
                exit_child.horizontal(|ui| {
                    dot(ui, if status.warp_on { p.ok } else { p.warn }, 2.8);
                    ui.add_space(2.0);
                    ui.label(
                        RichText::new(format!(
                            "{} · {} ms",
                            dash(&status.colo),
                            if status.latency_ms > 0 {
                                status.latency_ms.to_string()
                            } else {
                                "—".to_owned()
                            }
                        ))
                        .size(13.0)
                        .monospace()
                        .color(if status.warp_on { p.ok } else { p.warn }),
                    );
                });
                exit_child.label(
                    RichText::new(truncate(&status.public_ip, 28))
                        .size(12.0)
                        .monospace()
                        .color(p.dim),
                );
                ui.add_space(6.0);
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
                            .take(5)
                            .collect()
                    })
                    .unwrap_or_default();
                if rows.is_empty() {
                    empty_line(ui, p, "операций с аккаунтами пока нет");
                }
                for entry in rows {
                    let (rect, _) = ui
                        .allocate_exact_size(Vec2::new(ui.available_width(), 24.0), Sense::hover());
                    draw_text(ui, rect, 2.0, &clock_time(&entry.time), 10.4, p.faint);
                    ui.painter().circle_filled(
                        egui::pos2(rect.left() + 84.0, rect.center().y),
                        2.4,
                        if entry.ok { p.ok } else { p.err },
                    );
                    draw_text(ui, rect, 98.0, &entry.action, 11.0, p.text);
                    draw_text(ui, rect, 310.0, &truncate(&entry.detail, 82), 10.8, p.dim);
                    draw_text_right(
                        ui,
                        rect,
                        4.0,
                        if entry.ok { "ok" } else { "err" },
                        10.2,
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
                        dot(ui, color, 2.6);
                        ui.add_space(2.0);
                        ui.label(RichText::new(text).size(10.8).monospace().color(p.dim));
                    });
                    ui.add_space(2.0);
                }
            });
        }
        page_footer_bottom(ui, p, self);
    }

    fn servers_page(&mut self, ui: &mut Ui, p: &Palette) {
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
                    .size(10.0)
                    .monospace()
                    .color(p.faint),
                );
            });
        });
        ui.add_space(6.0);
        surface(ui, p, |ui| {
            server_header(ui, p);
            let visible_rows = servers.len().clamp(1, 10);
            let height = visible_rows as f32 * 38.0;
            // One pass over 256 lanes instead of an O(servers x lanes) scan
            // inside every row (300 endpoints would have done ~77k comparisons
            // per frame on the live pool).
            let mut lane_counts: BTreeMap<String, usize> = BTreeMap::new();
            for lane in self.backends() {
                *lane_counts.entry(lane.endpoint.clone()).or_default() += 1;
            }
            ui.spacing_mut().item_spacing.y = 0.0;
            if servers.is_empty() {
                ui.add_space(20.0);
                empty_line(
                    ui,
                    p,
                    if self.snap.is_none() {
                        "загрузка снимка пула…"
                    } else {
                        "endpoint-кэш пуст — запустите скан"
                    },
                );
                ui.add_space(20.0);
            } else {
                let visible = servers.iter().take(300).collect::<Vec<_>>();
                egui::ScrollArea::vertical()
                    .id_salt("server-table")
                    .max_height(height)
                    .min_scrolled_height(height)
                    .scroll_bar_visibility(egui::scroll_area::ScrollBarVisibility::AlwaysVisible)
                    // A short cache must not reserve the 600 px ceiling: that
                    // blank strip pushed the endpoint passport a third of a
                    // screen down and read as a broken card.
                    .auto_shrink([false, true])
                    .show_rows(ui, 38.0, visible.len(), |ui, range| {
                        for server in visible.iter().skip(range.start).take(range.len()) {
                            let lines = lane_counts.get(&server.addr).copied().unwrap_or(0);
                            if server_row(ui, p, server, server.addr == selected_addr, lines) {
                                self.act(PoolAction::SelectServer {
                                    addr: server.addr.clone(),
                                });
                            }
                        }
                    });
            }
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
                split_columns(
                    ui,
                    28.0,
                    0.5,
                    80.0,
                    |ui| {
                        kv(ui, p, "Адрес", &server.addr);
                        kv(ui, p, "Colo", dash(&server.colo));
                        kv(ui, p, "Страна", dash(&server.country));
                        kv(
                            ui,
                            p,
                            "RTT",
                            &if server.dead || server.rtt_ms <= 0 {
                                "—".to_owned()
                            } else {
                                format!("{} ms", server.rtt_ms)
                            },
                        );
                    },
                    |ui| {
                        kv(ui, p, "Состояние", if server.dead { "МЁРТВ" } else { "ОК" });
                        kv(ui, p, "Ошибки", &server.fail_count.to_string());
                        kv(ui, p, "Последняя проба", &server_probe_time(server));
                        kv(
                            ui,
                            p,
                            "Линии",
                            &self
                                .backends()
                                .iter()
                                .filter(|lane| lane.endpoint == server.addr)
                                .count()
                                .to_string(),
                        );
                    },
                );
                ui.add_space(4.0);
                ui.label(
                    RichText::new(
                        "endpoint задаёт colo для новых handshake; выбор сохраняется в wrouter сразу",
                    )
                    .size(9.4)
                    .color(p.faint),
                );
            }
        });
        page_footer_bottom(ui, p, self);
    }

    fn journal_page(&mut self, ui: &mut Ui, p: &Palette) {
        let activity_rows = self.snap.as_ref().map(|s| s.activity.len()).unwrap_or(0);
        let errors = self
            .snap
            .as_ref()
            .map(|s| s.activity.iter().filter(|row| !row.ok).count())
            .unwrap_or(0);
        // Flat underline tabs as in the AI journal: section switches are
        // information outside cards, so no rounded boxes around the tabs.
        ui.horizontal(|ui| {
            ui.spacing_mut().item_spacing.x = 20.0;
            for (tab, label, count) in [
                (JournalTab::Activity, "Активность", activity_rows),
                (
                    JournalTab::Daemon,
                    "Демон",
                    self.snap.as_ref().map(|s| s.logs.len()).unwrap_or(0),
                ),
            ] {
                let selected = self.journal_tab == tab;
                let response = ui.add(
                    egui::Button::new(
                        RichText::new(format!("{label}  {count}"))
                            .size(11.5)
                            .color(if selected { p.text } else { p.dim }),
                    )
                    .frame(false)
                    .min_size(Vec2::new(0.0, 23.0)),
                );
                if selected {
                    let rect = response.rect;
                    let y = rect.bottom() - 1.0;
                    ui.painter().rect_filled(
                        egui::Rect::from_min_max(
                            egui::pos2(rect.left(), y - 2.0),
                            egui::pos2(rect.right(), y),
                        ),
                        CornerRadius::ZERO,
                        p.accent,
                    );
                }
                if response.clicked() {
                    self.journal_tab = tab;
                }
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.spacing_mut().item_spacing.x = 6.0;
                let refresh = egui::Button::new(
                    RichText::new("Обновить")
                        .size(10.5)
                        .monospace()
                        .color(p.text),
                )
                .fill(p.panel_alt)
                .stroke(Stroke::new(1.0, p.stroke))
                .min_size(Vec2::new(78.0, 24.0));
                if ui.add(refresh).clicked() {
                    if let Some(session) = &self.session {
                        session.request_refresh();
                    }
                }
            });
        });
        let (rule, _) =
            ui.allocate_exact_size(Vec2::new(ui.available_width(), 1.0), Sense::hover());
        ui.painter()
            .rect_filled(rule, CornerRadius::ZERO, p.stroke.gamma_multiply(0.65));
        ui.add_space(7.0);
        ui.horizontal(|ui| {
            if chip(ui, p, "Все", !self.journal_errors_only) {
                self.journal_errors_only = false;
            }
            if chip(ui, p, &format!("Ошибки {errors}"), self.journal_errors_only) {
                self.journal_errors_only = true;
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                let shown = if self.journal_errors_only {
                    errors
                } else {
                    activity_rows
                };
                ui.label(
                    RichText::new(format!(
                        "{shown} из {activity_rows} {} · {errors} {}",
                        event_word(activity_rows),
                        error_word(errors)
                    ))
                    .size(10.0)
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
                    stripe_head(
                        ui,
                        p,
                        "ЛЕНТА СОБЫТИЙ",
                        &format!("{} · по времени", event_word(rows.len())),
                    );
                    journal_ribbon(ui, p, &rows);
                    ui.add_space(4.0);
                    ui.spacing_mut().item_spacing.y = 2.0;
                    journal_header(ui, p);
                    if rows.is_empty() {
                        ui.add_space(14.0);
                        empty_line(ui, p, "activity пуст");
                    } else {
                        ui.spacing_mut().item_spacing.y = 0.0;
                        let max_h = (ui.available_height() - 30.0).max(84.0);
                        let table_h = (rows.len() as f32 * 28.0).min(max_h);
                        egui::ScrollArea::vertical()
                            .id_salt("journal-table")
                            .max_height(table_h)
                            .min_scrolled_height(table_h)
                            .auto_shrink([false, false])
                            .show_rows(ui, 28.0, rows.len(), |ui, range| {
                                for index in range {
                                    let entry = rows[index];
                                    let (rect, _) = ui.allocate_exact_size(
                                        Vec2::new(ui.available_width(), 28.0),
                                        Sense::hover(),
                                    );
                                    // The Go journal separates rows with hairlines rather
                                    // than painting a second card or zebra background.
                                    ui.painter().hline(
                                        rect.x_range(),
                                        rect.bottom(),
                                        Stroke::new(1.0, p.stroke.gamma_multiply(0.42)),
                                    );
                                    draw_text(ui, rect, 8.0, &clock_time(&entry.time), 10.5, p.dim);
                                    ui.painter().circle_filled(
                                        egui::pos2(rect.left() + 104.0, rect.center().y),
                                        2.3,
                                        if entry.ok { p.ok } else { p.err },
                                    );
                                    let action = fit_text(ui, &entry.action, 11.0, 164.0);
                                    draw_text(ui, rect, 116.0, &action, 11.0, p.text);
                                    let detail = fit_text(ui, &entry.detail, 10.5, 336.0);
                                    draw_text(ui, rect, 292.0, &detail, 10.5, p.dim);
                                    if !entry.err.is_empty() {
                                        let err_w =
                                            (rect.right() - (rect.left() + 640.0) - 8.0).max(24.0);
                                        let err = fit_text(ui, &entry.err, 10.2, err_w);
                                        draw_text(ui, rect, 640.0, &err, 10.2, p.err);
                                    }
                                }
                            });
                    }
                    if let Some(entry) = rows.first().copied() {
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
                                    let value = fit_text(
                                        column,
                                        &value,
                                        10.0,
                                        (column.available_width() - 4.0).max(16.0),
                                    );
                                    column.label(
                                        RichText::new(label).size(9.4).monospace().color(p.faint),
                                    );
                                    column.label(
                                        RichText::new(value).size(10.0).monospace().color(color),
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
                        let shown = logs.len().min(1400);
                        let max_h = (ui.available_height() - 30.0).max(80.0);
                        let log_h = (shown as f32 * 16.0).min(max_h);
                        egui::ScrollArea::vertical()
                            .id_salt("daemon-log")
                            .max_height(log_h)
                            .min_scrolled_height(log_h)
                            .auto_shrink([false, false])
                            .show(ui, |ui| {
                                ui.spacing_mut().item_spacing.y = 2.0;
                                for line in logs.iter().rev().take(1400) {
                                    ui.label(
                                        RichText::new(line).size(10.5).monospace().color(p.dim),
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
        let mut apply_pool = None;
        let width = ui.available_width();
        let gap = 24.0;
        let left_w = ((width - gap) * 0.5).floor();
        let right_w = (width - left_w - gap).max(220.0);
        ui.horizontal_top(|ui| {
            ui.spacing_mut().item_spacing.x = 0.0;
            ui.allocate_ui_with_layout(
                Vec2::new(left_w, 0.0),
                Layout::top_down(Align::Min),
                |ui| {
                    ui.spacing_mut().item_spacing.y = 0.0;
                    surface(ui, p, |ui| {
                        settings_section(ui, p, "Подключение", "control API");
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
                                "Интервал",
                                &format!("{} с", status.rotate_interval_s),
                            );
                        }
                    });
                    ui.add_space(8.0);
                    surface(ui, p, |ui| {
                        settings_section(ui, p, "Работа", "живой снимок");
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
                            settings_section(ui, p, "Диагностика", "секции ответа");
                            for (name, err) in errors {
                                ui.horizontal(|ui| {
                                    dot(ui, if err.unavailable() { p.warn } else { p.err }, 2.6);
                                    ui.label(
                                        RichText::new(name).size(9.6).monospace().color(p.dim),
                                    );
                                    ui.label(
                                        RichText::new(truncate(&err.render(), 56))
                                            .size(9.4)
                                            .monospace()
                                            .color(if err.unavailable() { p.warn } else { p.err }),
                                    );
                                });
                            }
                        }
                        ui.add_space(5.0);
                        ui.label(
                            RichText::new(
                                "Изменения уходят в wrouter сразу; GUI не перезапускает линии сам.",
                            )
                            .size(9.8)
                            .color(p.faint),
                        );
                    });
                    ui.add_space(8.0);
                    surface(ui, p, |ui| {
                        settings_section(ui, p, "Контракт", "control API");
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
                                        RichText::new(method).size(10.8).monospace().color(p.info),
                                    );
                                    ui.label(
                                        RichText::new(path).size(10.8).monospace().color(p.dim),
                                    );
                                });
                            }
                        });
                    });
                },
            );
            ui.add_space(gap);
            ui.allocate_ui_with_layout(
                Vec2::new(right_w, 0.0),
                Layout::top_down(Align::Min),
                |ui| {
                    ui.spacing_mut().item_spacing.y = 0.0;
                    surface(ui, p, |ui| {
                        settings_section(ui, p, "Пул", "конфиг");
                        ui.horizontal(|ui| {
                            ui.spacing_mut().item_spacing.x = 8.0;
                            ui.label(RichText::new("цель линий").size(11.5).color(p.dim));
                            ui.add_sized(
                                [72.0, 28.0],
                                egui::DragValue::new(&mut self.pool_size).range(1..=512),
                            );
                            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                let apply = egui::Button::new(
                                    RichText::new("применить")
                                        .size(11.0)
                                        .monospace()
                                        .color(p.bg),
                                )
                                .fill(p.accent)
                                .stroke(Stroke::new(1.0, p.accent))
                                .min_size(Vec2::new(84.0, 28.0));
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
                        settings_section(ui, p, "Состояние", "пул и аккаунты");
                        if let Some(status) = self.status() {
                            kv(
                                ui,
                                p,
                                "Пул",
                                &format!("{} / {}", status.pool_active, self.total()),
                            );
                            kv(ui, p, "Цель", &status.pool_size.to_string());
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
                            let lines = self.total().max(status.pool_active).max(1);
                            let total = lines as f32;
                            let up = status.pool_active.min(lines) as f32;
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
                                        .size(10.2)
                                        .monospace()
                                        .color(p.dim),
                                );
                                ui.add_space(6.0);
                                dot(ui, p.warn, 2.4);
                                ui.label(
                                    RichText::new(format!(
                                        "{} вне пула",
                                        self.total().saturating_sub(status.pool_active)
                                    ))
                                    .size(10.2)
                                    .monospace()
                                    .color(p.dim),
                                );
                                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                    ui.label(
                                        RichText::new(format!(
                                            "{} / {}",
                                            status.pool_active,
                                            self.total()
                                        ))
                                        .size(10.2)
                                        .monospace()
                                        .color(p.faint),
                                    );
                                });
                            });
                        }
                    });
                    ui.add_space(8.0);
                    surface(ui, p, |ui| {
                        settings_section(ui, p, "Последние", "активность");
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
                            ui.add_space(14.0);
                            empty_line(ui, p, "операций пока нет");
                            ui.add_space(14.0);
                        }
                        for entry in recent {
                            let (rect, _) = ui.allocate_exact_size(
                                Vec2::new(ui.available_width(), 23.0),
                                Sense::hover(),
                            );
                            let time = fit_text(ui, &clock_time(&entry.time), 10.2, 54.0);
                            draw_text(ui, rect, 2.0, &time, 10.2, p.faint);
                            ui.painter().circle_filled(
                                egui::pos2(rect.left() + 62.0, rect.center().y),
                                2.2,
                                if entry.ok { p.ok } else { p.err },
                            );
                            let action = fit_text(ui, &entry.action, 10.5, 166.0);
                            draw_text(ui, rect, 72.0, &action, 10.5, p.text);
                            let detail_w = (rect.width() - 248.0 - 32.0).max(24.0);
                            let detail = fit_text(ui, &entry.detail, 10.0, detail_w);
                            draw_text(ui, rect, 248.0, &detail, 10.0, p.dim);
                            draw_text_right(
                                ui,
                                rect,
                                4.0,
                                if entry.ok { "ok" } else { "err" },
                                10.0,
                                if entry.ok { p.ok } else { p.err },
                            );
                        }
                        // Fixed 560 px columns left a 100+ px dead floor
                        // under the shorter right column. The surface is
                        // now sized by its content; the note follows the
                        // last row instead of being pinned into the void.
                        ui.add_space(10.0);
                        ui.label(
                            RichText::new("Изменения применяются к пулу без перезапуска линий.")
                                .size(9.4)
                                .monospace()
                                .color(p.faint),
                        );
                    });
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
    // Same settle contract as the AI panel: default to 36 frames, allow QA
    // to force a specific frame through RR_WPANEL_SHOT_FRAME.
    let settle = std::env::var("RR_WPANEL_SHOT_FRAME")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(36)
        .clamp(1, 900);
    if frame < settle {
        ui.ctx().data_mut(|data| data.insert_temp(id, frame + 1));
        ui.ctx().request_repaint();
        return;
    }
    // Screenshot QA often needs the first live API snapshot, which arrives
    // after the initial six frames. An optional delay keeps the default
    // behavior (capture immediately at frame 6) unchanged.
    let delay_ms = std::env::var("RR_WPANEL_SHOT_DELAY_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    if delay_ms > 0 {
        let started_id = egui::Id::unique("rr_wpanel_shot_started");
        let started = ui
            .ctx()
            .data_mut(|data| *data.get_temp_mut_or_insert_with(started_id, Instant::now));
        if started.elapsed() < Duration::from_millis(delay_ms) {
            ui.ctx().request_repaint_after(Duration::from_millis(100));
            return;
        }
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

fn warp_version_label(version: &str) -> String {
    let clean = version.trim().trim_end_matches("-demo");
    if clean.starts_with(|c: char| c.is_ascii_digit()) {
        format!("v{clean}")
    } else if clean.is_empty() {
        "—".to_owned()
    } else {
        clean.to_owned()
    }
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
        out.resize(out.len() + pad, 0);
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
        .corner_radius(CORNER)
        .inner_margin(Margin::symmetric(CARD_PAD_X, CARD_PAD_Y))
        .show(ui, |ui| {
            ui.set_min_width(ui.available_width());
            add(ui)
        })
        .inner
}

/// Exact footer placement inside the page scroller. The page root keeps
/// `item_spacing.y = 0`, so the footer row is the only height we reserve.
fn page_footer_bottom(ui: &mut Ui, p: &Palette, app: &WarpApp) {
    const FOOTER_H: f32 = 15.0;
    let available = ui.available_height();
    if available > FOOTER_H + 8.0 {
        ui.add_space(available - FOOTER_H);
    } else {
        ui.add_space(8.0);
    }
    page_footer(ui, p, app);
}

fn page_footer(ui: &mut Ui, p: &Palette, app: &WarpApp) {
    ui.horizontal(|ui| {
        ui.label(
            RichText::new("wrouter · control API · интерфейс 3 с")
                .size(9.5)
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
                .size(9.5)
                .monospace()
                .color(p.faint),
            );
        });
    });
}

fn stat_strip(app: &WarpApp, ui: &mut Ui, p: &Palette) {
    let status = app.status();
    let latency = status.map(|status| status.latency_ms).filter(|ms| *ms > 0);
    let lane_color = if app.total() == 0 || app.up() == 0 {
        p.err
    } else if app.up() < app.total() {
        p.warn
    } else {
        p.ok
    };
    let latency_color = match latency {
        Some(ms) if ms <= 150 => p.text,
        Some(ms) if ms <= 400 => p.warn,
        Some(_) => p.err,
        None => p.faint,
    };
    let account_value = if app.accounts().is_empty() {
        "—".to_owned()
    } else {
        format!("{} / {}", app.active_accounts(), app.accounts().len())
    };
    let lanes = app.total().max(1) as f32;
    let up_ratio = (app.up() as f32 / lanes).clamp(0.0, 1.0);
    let accounts_total = app.accounts().len().max(1) as f32;
    let account_ratio = (app.active_accounts() as f32 / accounts_total).clamp(0.0, 1.0);
    let lane_sub = if app.total() == 0 {
        "пул не настроен".to_owned()
    } else {
        format!(
            "цель {} · вне пула {}",
            app.total(),
            app.total().saturating_sub(app.up())
        )
    };
    let prefix_sub = format!(
        "{} регионов · {} anycast",
        colo_counts(app.backends()).len(),
        status.map(|s| s.pool_anycast).unwrap_or(0)
    );
    let active_id = app
        .snap
        .as_ref()
        .map(|snap| snap.active_account.as_str())
        .filter(|id| !id.is_empty())
        .unwrap_or("—");
    let account_sub = if app.accounts().is_empty() {
        "аккаунтов пока нет".to_owned()
    } else {
        format!("активен {}", truncate(active_id, 18))
    };
    let latency_sub = match status {
        Some(s) => format!(
            "{} · проверка {:.0} с назад",
            dash(&s.colo),
            app.last_refresh.elapsed().as_secs_f64()
        ),
        None => "нет данных контроля".to_owned(),
    };
    surface(ui, p, |ui| {
        let width = ui.available_width();
        let (rect, _) = ui.allocate_exact_size(Vec2::new(width, 82.0), Sense::hover());
        let clip = ui.clip_rect();
        let cell = width / 4.0;
        let cells = [
            (
                "ЛИНИИ",
                format!("{} / {}", app.up(), app.total()),
                lane_sub,
                lane_color,
                Some((up_ratio, lane_color)),
            ),
            (
                "ПРЕФИКСЫ /64",
                app.unique_prefixes().to_string(),
                prefix_sub,
                p.text,
                None,
            ),
            (
                "АККАУНТЫ",
                account_value,
                account_sub,
                p.text,
                Some((account_ratio, p.ok)),
            ),
            (
                "ЗАДЕРЖКА",
                latency
                    .map(|ms| format!("{ms} ms"))
                    .unwrap_or_else(|| "—".to_owned()),
                latency_sub,
                latency_color,
                None,
            ),
        ];
        for (index, (label, value, sub, color, bar)) in cells.into_iter().enumerate() {
            if index > 0 {
                ui.painter().vline(
                    rect.left() + cell * index as f32,
                    egui::Rangef::new(rect.top() + 10.0, rect.bottom() - 10.0),
                    Stroke::new(1.0, p.stroke.gamma_multiply(0.8)),
                );
            }
            let left = rect.left() + cell * index as f32 + 18.0;
            let right = rect.left() + cell * (index + 1) as f32 - 18.0;
            let cell_rect = egui::Rect::from_min_max(
                egui::pos2(left, rect.top()),
                egui::pos2(right, rect.bottom()),
            );
            let mut child = ui.new_child(
                UiBuilder::new()
                    .max_rect(cell_rect)
                    .layout(Layout::top_down(Align::Min)),
            );
            child.set_clip_rect(cell_rect.intersect(clip));
            child.spacing_mut().item_spacing.y = 1.0;
            child.add(egui::Label::new(spaced_job(
                &label.to_uppercase(),
                10.0,
                p.dim,
                1.5,
            )));
            child.add_space(2.0);
            child.label(
                RichText::new(value)
                    .font(FontId::monospace(27.0))
                    .color(color),
            );
            child.add_space(1.0);
            child.label(RichText::new(sub).size(10.5).color(p.dim));
            if let Some((ratio, bar_color)) = bar {
                child.add_space(4.0);
                let (track, _) = child
                    .allocate_exact_size(Vec2::new(child.available_width(), 3.0), Sense::hover());
                ui.painter().rect_filled(
                    track,
                    CornerRadius::same(1),
                    p.stroke.gamma_multiply(0.75),
                );
                let fill_w = (track.width() * ratio).max(if ratio > 0.0 { 3.0 } else { 0.0 });
                if fill_w > 0.0 {
                    ui.painter().rect_filled(
                        egui::Rect::from_min_size(track.min, Vec2::new(fill_w, track.height())),
                        CornerRadius::same(1),
                        bar_color,
                    );
                }
            }
        }
    });
}

fn section_row(ui: &mut Ui, p: &Palette, title: &str, right: &str) {
    ui.horizontal(|ui| {
        ui.add(egui::Label::new(spaced_job(
            &title.to_uppercase(),
            10.5,
            p.dim,
            1.6,
        )));
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            ui.add(egui::Label::new(spaced_job(
                &right.to_uppercase(),
                9.5,
                p.faint,
                1.0,
            )));
        });
    });
}

/// Card heading in the AI Settings grammar: sentence-case 13 px title with a
/// quiet right-aligned hint. Used by the WARP settings card so the panel reads
/// as a sibling of the AI config screen instead of a spec sheet.
fn settings_section(ui: &mut Ui, p: &Palette, title: &str, hint: &str) {
    ui.add_space(2.0);
    ui.horizontal(|ui| {
        ui.label(RichText::new(title).size(14.0).strong().color(p.text));
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            ui.label(RichText::new(hint).size(10.0).color(p.faint));
        });
    });
    ui.add_space(4.0);
}

/// Section caption used outside a card: caption, right-aligned hint, then a
/// single hairline. Mirrors the Go panel's `section-head` rhythm and keeps
/// unboxed content from floating in the middle of the page.
fn stripe_head(ui: &mut Ui, p: &Palette, title: &str, right: &str) {
    ui.add_space(4.0);
    ui.horizontal(|ui| {
        ui.add(egui::Label::new(spaced_job(
            &title.to_uppercase(),
            11.0,
            p.dim,
            2.0,
        )));
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            ui.add(egui::Label::new(spaced_job(
                &right.to_uppercase(),
                10.0,
                p.faint,
                1.2,
            )));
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
                .size(10.5)
                .monospace()
                .color(if selected { p.text } else { p.dim }),
        )
        .selected(selected)
        .fill(if selected {
            p.accent.gamma_multiply(0.14)
        } else {
            p.bg
        })
        .stroke(Stroke::new(
            1.0,
            if selected {
                p.accent.gamma_multiply(0.55)
            } else {
                p.stroke
            },
        ))
        .min_size(Vec2::new(64.0, 25.0)),
    )
    .clicked()
}

fn text_button(ui: &mut Ui, p: &Palette, label: &str) -> bool {
    ui.add(
        egui::Button::new(RichText::new(label).size(11.2).monospace().color(p.dim))
            .fill(p.panel_alt)
            .stroke(Stroke::new(1.0, p.stroke))
            .min_size(Vec2::new(0.0, 28.0)),
    )
    .on_hover_cursor(egui::CursorIcon::PointingHand)
    .clicked()
}

/// Footer links inside the overview columns sit under a fixed-height row list;
/// 20 px keeps the last row and the link on separate lines.
fn text_button_small(ui: &mut Ui, p: &Palette, label: &str) -> bool {
    ui.add(
        egui::Button::new(RichText::new(label).size(10.5).monospace().color(p.dim))
            .fill(Color32::TRANSPARENT)
            .stroke(Stroke::new(1.0, p.stroke.gamma_multiply(0.8)))
            .min_size(Vec2::new(0.0, 23.0)),
    )
    .on_hover_cursor(egui::CursorIcon::PointingHand)
    .clicked()
}

fn truncate_text(text: &str, max: usize) -> String {
    let mut out: String = text.chars().take(max).collect();
    if text.chars().count() > max {
        out.push('…');
    }
    out
}

/// Fit a monospaced string to a pixel budget. Character caps alone let long
/// IPs/endpoints bleed into the next table column.
fn fit_text(ui: &Ui, text: &str, size: f32, max_width: f32) -> String {
    if max_width <= 0.0 || text.is_empty() {
        return String::new();
    }
    let font = FontId::new(size, FontFamily::Monospace);
    let width = |s: &str| {
        ui.painter()
            .layout_no_wrap(s.to_owned(), font.clone(), Color32::WHITE)
            .size()
            .x
    };
    if width(text) <= max_width {
        return text.to_owned();
    }
    let mut chars: Vec<char> = text.chars().collect();
    while chars.len() > 1 {
        chars.pop();
        let candidate: String = chars.iter().collect::<String>() + "…";
        if width(&candidate) <= max_width {
            return candidate;
        }
    }
    "…".to_owned()
}

/// Two explicit columns with a real gutter. `ui.columns` gives right-aligned
/// KV values no breathing room against the next column's labels.
fn split_columns<R>(
    ui: &mut Ui,
    gap: f32,
    ratio: f32,
    height: f32,
    left: impl FnOnce(&mut Ui) -> R,
    right: impl FnOnce(&mut Ui) -> R,
) -> (R, R) {
    let width = ui.available_width();
    let usable = (width - gap).max(0.0);
    let left_w = (usable * ratio).floor();
    let right_w = (usable - left_w).max(0.0);
    let mut left_out = None;
    let mut right_out = None;
    let top = ui.cursor().top();
    ui.horizontal_top(|ui| {
        ui.spacing_mut().item_spacing.x = 0.0;
        let start = ui.cursor().left();
        let out = ui.allocate_ui_with_layout(
            Vec2::new(left_w, height),
            Layout::top_down(Align::Min),
            |ui| {
                ui.spacing_mut().item_spacing.y = 0.0;
                left(ui)
            },
        );
        left_out = Some(out.inner);
        ui.add_space(gap);
        let out = ui.allocate_ui_with_layout(
            Vec2::new(right_w, height),
            Layout::top_down(Align::Min),
            |ui| {
                ui.spacing_mut().item_spacing.y = 0.0;
                right(ui)
            },
        );
        right_out = Some(out.inner);
        ui.painter().vline(
            start + left_w + gap * 0.5,
            egui::Rangef::new(top + 2.0, top + height.max(1.0) - 2.0),
            Stroke::new(1.0, p_stroke(ui)),
        );
    });
    (
        left_out.unwrap_or_else(|| unreachable!()),
        right_out.unwrap_or_else(|| unreachable!()),
    )
}

fn p_stroke(ui: &Ui) -> Color32 {
    ui.visuals().widgets.noninteractive.bg_stroke.color
}

/// Full-width navigation row with a hand-drawn line icon. Same geometry as
/// the AI panel: 48 px row, 12 px radius, a red rail on the active row and a
/// 4 px hover shift, so the two shells cannot drift apart.
fn nav_row(
    ui: &mut Ui,
    p: &Palette,
    label: &str,
    screen: WScreen,
    selected: bool,
) -> egui::Response {
    let (rect, response) =
        ui.allocate_exact_size(Vec2::new(ui.available_width(), 48.0), Sense::click());
    let hover = ui.ctx().animate_bool_with_time(
        egui::Id::unique(("warp-nav-hover", label)),
        response.hovered() && !selected,
        0.15,
    );
    let rail = ui.ctx().animate_bool_with_time(
        egui::Id::unique(("warp-nav-rail", label)),
        selected || response.hovered(),
        0.18,
    );
    let shift = Vec2::new(4.0 * hover, -hover);
    let painter = ui.painter();
    if selected {
        painter.rect_filled(
            rect,
            CornerRadius::same(12),
            mix_color(p.panel_alt, p.accent, 0.11),
        );
        painter.rect_stroke(
            rect,
            CornerRadius::same(12),
            Stroke::new(1.0, mix_color(p.stroke, p.accent, 0.36)),
            egui::StrokeKind::Inside,
        );
    } else if hover > 0.0 {
        painter.rect_filled(
            rect,
            CornerRadius::same(12),
            mix_color(p.panel, p.panel_alt, hover),
        );
        painter.rect_stroke(
            rect,
            CornerRadius::same(12),
            Stroke::new(1.0, p.stroke.gamma_multiply(hover)),
            egui::StrokeKind::Inside,
        );
    }
    if rail > 0.0 {
        let height = rect.height() * 0.6 * rail;
        painter.rect_filled(
            egui::Rect::from_center_size(
                egui::pos2(rect.left() + 5.5 + shift.x, rect.center().y),
                Vec2::new(3.0, height),
            ),
            CornerRadius::same(2),
            p.accent,
        );
    }
    let icon_rect = egui::Rect::from_center_size(
        egui::pos2(rect.left() + 25.0 + shift.x, rect.center().y + shift.y),
        Vec2::splat(17.0),
    );
    let ink = mix_color(p.dim, p.text, if selected { 1.0 } else { hover });
    nav_icon(painter, icon_rect, screen, ink);
    painter.text(
        egui::pos2(rect.left() + 46.0 + shift.x, rect.center().y + shift.y),
        Align2::LEFT_CENTER,
        label,
        theme::semibold(13.0),
        ink,
    );
    response
}

fn nav_icon(painter: &egui::Painter, rect: egui::Rect, screen: WScreen, color: Color32) {
    let l = rect.left();
    let r = rect.right();
    let t = rect.top();
    let b = rect.bottom();
    let c = rect.center();
    let stroke = Stroke::new(1.25, color);
    match screen {
        WScreen::Overview => {
            for (x, y) in [
                (l + 1.5, t + 1.5),
                (c.x + 1.0, t + 1.5),
                (l + 1.5, c.y + 1.0),
                (c.x + 1.0, c.y + 1.0),
            ] {
                painter.rect_stroke(
                    egui::Rect::from_min_size(egui::pos2(x, y), Vec2::splat(6.0)),
                    CornerRadius::same(1),
                    stroke,
                    egui::StrokeKind::Inside,
                );
            }
        }
        WScreen::Lanes => {
            for (y, dot_x) in [(t + 4.0, l + 5.0), (c.y, l + 10.0), (b - 4.0, l + 7.0)] {
                painter.line_segment([egui::pos2(l + 2.0, y), egui::pos2(r - 2.0, y)], stroke);
                painter.circle_filled(egui::pos2(dot_x, y), 1.5, color);
            }
        }
        WScreen::Accounts => {
            painter.circle_stroke(egui::pos2(c.x, t + 5.0), 2.8, stroke);
            painter.line_segment(
                [egui::pos2(l + 3.0, b - 2.0), egui::pos2(l + 4.5, b - 7.0)],
                stroke,
            );
            painter.line_segment(
                [egui::pos2(l + 4.5, b - 7.0), egui::pos2(r - 4.5, b - 7.0)],
                stroke,
            );
            painter.line_segment(
                [egui::pos2(r - 4.5, b - 7.0), egui::pos2(r - 3.0, b - 2.0)],
                stroke,
            );
        }
        WScreen::Servers => {
            for y in [t + 2.0, c.y - 2.0, b - 6.0] {
                painter.rect_stroke(
                    egui::Rect::from_min_size(egui::pos2(l + 2.0, y), Vec2::new(r - l - 4.0, 4.0)),
                    CornerRadius::same(1),
                    stroke,
                    egui::StrokeKind::Inside,
                );
            }
        }
        WScreen::Journal => {
            painter.rect_stroke(
                egui::Rect::from_min_size(
                    egui::pos2(l + 2.5, t + 1.5),
                    Vec2::new(r - l - 5.0, b - t - 3.0),
                ),
                CornerRadius::same(1),
                stroke,
                egui::StrokeKind::Inside,
            );
            for y in [t + 5.0, c.y + 0.5, b - 4.0] {
                painter.line_segment([egui::pos2(l + 5.0, y), egui::pos2(r - 5.0, y)], stroke);
            }
        }
        WScreen::Settings => {
            painter.circle_stroke(c, 4.8, stroke);
            painter.circle_filled(c, 1.5, color);
            for step in 0..6 {
                let angle = std::f32::consts::TAU * step as f32 / 6.0;
                painter.line_segment(
                    [
                        egui::pos2(c.x + 4.8 * angle.cos(), c.y + 4.8 * angle.sin()),
                        egui::pos2(c.x + 6.9 * angle.cos(), c.y + 6.9 * angle.sin()),
                    ],
                    stroke,
                );
            }
        }
    }
}

fn mix_color(a: Color32, b: Color32, t: f32) -> Color32 {
    let t = t.clamp(0.0, 1.0);
    let mix = |x: u8, y: u8| (x as f32 + (y as f32 - x as f32) * t).round() as u8;
    Color32::from_rgba_unmultiplied(
        mix(a.r(), b.r()),
        mix(a.g(), b.g()),
        mix(a.b(), b.b()),
        mix(a.a(), b.a()),
    )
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
        legend(ui, p, p.err, &format!("мёртвых {down}"));
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            ui.label(
                RichText::new(format!("{} префиксов /64", unique_prefix_count(lanes)))
                    .size(10.0)
                    .monospace()
                    .color(p.faint),
            );
        });
    });
}

fn mini_lane(ui: &mut Ui, p: &Palette, lane: &PoolBackend) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 22.0), Sense::hover());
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
    let tail = if lane.latency_ms > 0 {
        format!("{} · {} ms", dash(&lane.colo), lane.latency_ms)
    } else {
        format!("{} · —", dash(&lane.colo))
    };
    let tail_w = ui
        .painter()
        .layout_no_wrap(
            tail.clone(),
            FontId::new(10.6, FontFamily::Monospace),
            Color32::WHITE,
        )
        .size()
        .x;
    let ip = fit_text(
        ui,
        &lane.public_ip,
        11.2,
        rect.width() - 16.0 - tail_w - 10.0,
    );
    draw_text(ui, rect, 14.0, &ip, 11.2, p.text);
    ui.painter().text(
        egui::pos2(rect.right() - 2.0, rect.center().y),
        Align2::RIGHT_CENTER,
        tail,
        FontId::new(10.6, FontFamily::Monospace),
        p.dim,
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
    let secs: Vec<Option<i64>> = ordered
        .iter()
        .map(|entry| clock_secs(&entry.time))
        .collect();
    let valid: Vec<i64> = secs.iter().flatten().copied().collect();
    let (first, last) = match (valid.first(), valid.last()) {
        (Some(a), Some(b)) => (*a, *b),
        _ => (0, 0),
    };
    let multi_day = first.div_euclid(86_400) != last.div_euclid(86_400);
    // A quiet event rail, not a histogram of blocks: every event is one thin
    // tick on the real time axis, errors are taller. The strip must read in
    // one pass and leave the table as the page's focus.
    let (chart, _) = ui.allocate_exact_size(Vec2::new(width, 34.0), Sense::hover());
    let plot = egui::Rect::from_min_max(
        egui::pos2(chart.left() + 8.0, chart.top() + 4.0),
        egui::pos2(chart.right() - 8.0, chart.bottom() - 12.0),
    );
    ui.painter().hline(
        plot.x_range(),
        plot.bottom(),
        Stroke::new(1.0, p.stroke.gamma_multiply(0.55)),
    );
    if !ordered.is_empty() {
        let span = last.saturating_sub(first) as f32;
        for (index, entry) in ordered.iter().enumerate() {
            let x = if span > 0.0 {
                secs[index]
                    .map(|sec| {
                        plot.left() + ((sec - first) as f32 / span).clamp(0.0, 1.0) * plot.width()
                    })
                    .unwrap_or(plot.left())
            } else {
                plot.left() + (index as f32 / ordered.len().max(1) as f32) * plot.width()
            };
            let height = if entry.ok { 11.0 } else { 17.0 };
            ui.painter().rect_filled(
                egui::Rect::from_min_max(
                    egui::pos2(x, plot.bottom() - height),
                    egui::pos2((x + 2.2).min(plot.right()), plot.bottom()),
                ),
                CornerRadius::same(1),
                if entry.ok {
                    p.ok.gamma_multiply(0.72)
                } else {
                    p.err
                },
            );
        }
        ui.painter().text(
            egui::pos2(plot.left(), chart.bottom() - 8.0),
            Align2::LEFT_TOP,
            ribbon_time(
                ordered.first().map(|e| e.time.as_str()).unwrap_or(""),
                multi_day,
            ),
            FontId::new(9.4, FontFamily::Monospace),
            p.faint,
        );
        ui.painter().text(
            egui::pos2(plot.right(), chart.bottom() - 8.0),
            Align2::RIGHT_TOP,
            ribbon_time(
                ordered.last().map(|e| e.time.as_str()).unwrap_or(""),
                multi_day,
            ),
            FontId::new(9.4, FontFamily::Monospace),
            p.faint,
        );
    }
    ui.add_space(2.0);
    ui.horizontal(|ui| {
        let errors = ordered.iter().filter(|entry| !entry.ok).count();
        ui.label(
            RichText::new(format!(
                "{} ок · {} {} · {} {}",
                ordered.len().saturating_sub(errors),
                errors,
                error_word(errors),
                ordered.len(),
                event_word(ordered.len())
            ))
            .size(10.0)
            .monospace()
            .color(p.dim),
        );
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            ui.spacing_mut().item_spacing.x = 4.0;
            ui.label(RichText::new("ошибка").size(9.8).monospace().color(p.faint));
            dot(ui, p.err, 2.2);
            ui.add_space(8.0);
            ui.label(RichText::new("ок").size(9.8).monospace().color(p.faint));
            dot(ui, p.ok, 2.2);
        });
    });
}

fn ribbon_time(raw: &str, multi_day: bool) -> String {
    if multi_day {
        if let Some((date, _)) = raw.split_once('T') {
            if date.len() >= 10 {
                return format!("{} {}", &date[5..10], clock_time(raw));
            }
        }
    }
    clock_time(raw)
}

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn clock_secs(raw: &str) -> Option<i64> {
    // Activity rows arrive as RFC3339 (`2026-12-22T14:13:24.470Z`), while the
    // demo snapshot uses bare `HH:MM:SS`. Keep the calendar day; stripping it
    // folded multi-day journals onto a single 24-hour wrap.
    let (date, time) = match raw.split_once('T') {
        Some((date, tail)) => (Some(date), tail),
        None => (None, raw),
    };
    let mut parts = time.split(':');
    let h = parts.next()?.parse::<i64>().ok()?;
    let m = parts.next()?.parse::<i64>().ok()?;
    let s = parts
        .next()?
        .chars()
        .take(2)
        .collect::<String>()
        .parse::<i64>()
        .ok()?;
    let day = if let Some(date) = date {
        let mut dparts = date.split('-');
        let y = dparts.next()?.parse::<i64>().ok()?;
        let mo = dparts.next()?.parse::<i64>().ok()?;
        let d = dparts.next()?.parse::<i64>().ok()?;
        days_from_civil(y, mo, d)
    } else {
        0
    };
    Some(day * 86_400 + h * 3600 + m * 60 + s)
}

fn journal_header(ui: &mut Ui, p: &Palette) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 14.0), Sense::hover());
    for (text, x) in [
        ("ВРЕМЯ", 8.0),
        ("СОБЫТИЕ", 116.0),
        ("ДЕТАЛИ", 292.0),
        ("ОШИБКА", 640.0),
    ] {
        ui.painter().text(
            egui::pos2(rect.left() + x, rect.center().y),
            Align2::LEFT_CENTER,
            text,
            FontId::new(10.5, FontFamily::Monospace),
            p.dim,
        );
    }
}

/// One column grid for the lanes table: the header and every row read the
/// same x positions, so an endpoint's `:port` can never be clipped by a
/// header that was laid out from a different formula.
fn lane_columns(w: f32) -> (f32, f32, f32, f32, f32, f32) {
    let x_route = (w - 126.0).max(650.0);
    let x_endpoint = (x_route - 238.0).max(540.0);
    (72.0, 320.0, 388.0, 402.0, x_endpoint, x_route)
}

fn lane_header(ui: &mut Ui, p: &Palette) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 22.0), Sense::hover());
    let (x_ip, x_colo, x_ms, x_front, x_endpoint, x_route) = lane_columns(rect.width());
    for (text, x, right) in [
        ("СТАТУС", 8.0, false),
        ("ПУБЛИЧНЫЙ IP", x_ip, false),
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
            FontId::new(10.4, FontFamily::Monospace),
            p.dim,
        );
    }
    ui.painter().text(
        egui::pos2(rect.right() - 28.0, rect.center().y),
        Align2::CENTER_CENTER,
        "ДЕЙСТВИЕ",
        FontId::new(10.4, FontFamily::Monospace),
        p.dim,
    );
}

fn lane_row(ui: &mut Ui, p: &Palette, index: usize, lane: &PoolBackend) -> bool {
    let (rect, response) =
        ui.allocate_exact_size(Vec2::new(ui.available_width(), 32.0), Sense::click());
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
    let (x_ip, x_colo, x_ms, x_front, x_endpoint, x_route) = lane_columns(rect.width());
    let state_label = if lane.up() {
        "ОК"
    } else if lane.state.eq_ignore_ascii_case("starting") {
        "СТАРТ"
    } else {
        "МЁРТВ"
    };
    draw_text(ui, rect, 22.0, state_label, 10.4, state_color);
    let ip = fit_text(ui, &lane.public_ip, 10.6, x_colo - x_ip - 14.0);
    draw_text(ui, rect, x_ip, &ip, 10.6, p.text);
    draw_text(ui, rect, x_colo, dash(&lane.colo), 10.6, p.dim);
    ui.painter().text(
        egui::pos2(rect.left() + x_ms, rect.center().y),
        Align2::RIGHT_CENTER,
        if lane.latency_ms > 0 {
            lane.latency_ms.to_string()
        } else {
            "—".to_owned()
        },
        FontId::new(10.6, FontFamily::Monospace),
        if lane.latency_ms > 1000 {
            p.warn
        } else {
            p.dim
        },
    );
    let front = fit_text(ui, &lane.http_addr, 10.0, x_endpoint - x_front - 8.0);
    draw_text(ui, rect, x_front, &front, 10.0, p.faint);
    let endpoint = fit_text(ui, &lane.endpoint, 10.0, x_route - x_endpoint - 8.0);
    draw_text(ui, rect, x_endpoint, &endpoint, 10.0, p.faint);
    draw_text(
        ui,
        rect,
        x_route,
        if lane.anycast { "anycast" } else { "direct" },
        10.2,
        if lane.anycast { p.dim } else { p.faint },
    );
    let action = egui::Rect::from_center_size(
        egui::pos2(rect.right() - 28.0, rect.center().y),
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
    paint_redraw_glyph(
        ui.painter(),
        action.center(),
        if response.hovered() { p.text } else { p.dim },
    );
    response.clicked()
}

/// A vector refresh arc with an arrowhead. The old `⟳` glyph was missing from
/// both bundled fonts and rendered as a tofu box in the lane action column.
fn paint_redraw_glyph(painter: &egui::Painter, center: egui::Pos2, color: Color32) {
    use std::f32::consts::PI;
    let radius = 4.6;
    let steps = 20;
    let start = -PI * 0.65;
    let sweep = PI * 1.45;
    let point = |i: usize| {
        let angle = start + sweep * i as f32 / steps as f32;
        center + Vec2::new(angle.cos() * radius, angle.sin() * radius)
    };
    let points = (0..=steps).map(point).collect::<Vec<_>>();
    painter.add(egui::Shape::line(points.clone(), Stroke::new(1.35, color)));
    let tip = points[steps];
    let before = points[steps - 2];
    let dir = (tip - before).normalized();
    let normal = Vec2::new(-dir.y, dir.x);
    let base = tip - dir * 3.1;
    painter.line_segment([tip, base + normal * 2.2], Stroke::new(1.35, color));
    painter.line_segment([tip, base - normal * 2.2], Stroke::new(1.35, color));
}

fn account_header(ui: &mut Ui, p: &Palette) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 24.0), Sense::hover());
    for (text, x) in [
        ("ID", 8.0),
        ("ВИРТ. IP", 200.0),
        ("СОЗДАН", 360.0),
        ("СОСТОЯНИЕ", 512.0),
        ("ПУБЛИЧНЫЙ /64", 600.0),
    ] {
        ui.painter().text(
            egui::pos2(rect.left() + x, rect.center().y),
            Align2::LEFT_CENTER,
            text,
            FontId::new(10.5, FontFamily::Monospace),
            p.dim,
        );
    }
    ui.painter().text(
        egui::pos2(rect.right() - 95.0, rect.center().y),
        Align2::CENTER_CENTER,
        "ДЕЙСТВИЯ",
        FontId::new(10.5, FontFamily::Monospace),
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
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 48.0), Sense::click());
    if active {
        ui.painter()
            .rect_filled(rect, CornerRadius::same(5), p.accent.gamma_multiply(0.07));
    }
    let color = if active { p.ok } else { p.faint };
    let id = fit_text(ui, &account.id, 11.5, 176.0);
    draw_text(ui, rect, 8.0, &id, 11.5, p.text);
    let virtual_ip = fit_text(ui, dash(&account.virtual_ip), 11.5, 146.0);
    draw_text(ui, rect, 200.0, &virtual_ip, 11.5, p.dim);
    draw_text(
        ui,
        rect,
        360.0,
        account.created_at.get(..10).unwrap_or(&account.created_at),
        10.8,
        p.faint,
    );
    ui.painter()
        .circle_filled(egui::pos2(rect.left() + 500.0, rect.center().y), 2.8, color);
    draw_text(
        ui,
        rect,
        512.0,
        if active {
            "АКТИВЕН"
        } else {
            "СВОБОДЕН"
        },
        11.0,
        color,
    );
    let public = if public_prefix.is_empty() {
        "—".to_owned()
    } else {
        fit_text(ui, public_prefix, 10.8, 200.0)
    };
    draw_text(ui, rect, 600.0, &public, 10.8, p.dim);
    let mut result = AccountAction::None;
    // The ACTIVE state already lives in its own column; a second floating
    // "активен" chip over PUBLIC /64 only created a header gap and a 5 px
    // collision at 1180.
    let delete_left = rect.right() - 18.0 - small_button_width("Удалить");
    if !active && small_button(ui, rect, delete_left - 8.0, "Активировать") {
        result = AccountAction::Activate(account.id.clone());
    }
    if small_button(ui, rect, rect.right() - 18.0, "Удалить") {
        result = AccountAction::Delete(account.id.clone());
    }
    result
}

fn server_columns(w: f32) -> (f32, f32, f32, f32, f32, f32, f32, f32, f32, f32) {
    // Distribute the data columns across the card instead of leaving one
    // ~170 px hole before the final two columns. The action column is
    // anchored to the right edge; the header centre and row text/button share
    // that anchor (see server_header/server_row).
    let x_action = (w - 43.0).max(760.0);
    let x_lines = (x_action - 108.0).max(710.0);
    let x_probe = (x_lines - 93.0).max(610.0);
    let x_fail = (x_probe - 93.0).max(520.0);
    let x_status = (x_fail - 93.0).max(440.0);
    let x_dot = x_status - 8.0;
    let x_rtt = (x_status - 93.0).max(360.0);
    let x_country = (x_rtt - 93.0).max(280.0);
    let x_colo = (x_country - 93.0).max(188.0);
    (
        8.0, x_colo, x_country, x_rtt, x_dot, x_status, x_fail, x_probe, x_lines, x_action,
    )
}

fn server_probe_time(server: &PoolEndpoint) -> String {
    let raw = if !server.last_probe.is_empty() {
        server.last_probe.as_str()
    } else {
        server.scanned_at.as_str()
    };
    if raw.is_empty() {
        "—".to_owned()
    } else {
        clock_time(raw)
    }
}

fn server_header(ui: &mut Ui, p: &Palette) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 24.0), Sense::hover());
    let (_, x_colo, x_country, x_rtt, _, x_status, x_fail, x_probe, x_lines, x_action) =
        server_columns(rect.width());
    for (text, x) in [
        ("АДРЕС", 8.0),
        ("COLO", x_colo),
        ("СТРАНА", x_country),
        ("RTT", x_rtt),
        ("СТАТУС", x_status),
        ("СБОИ", x_fail),
        ("ПРОБА", x_probe),
        ("ЛИНИИ", x_lines),
    ] {
        ui.painter().text(
            egui::pos2(rect.left() + x, rect.center().y),
            Align2::LEFT_CENTER,
            text,
            FontId::new(10.8, FontFamily::Monospace),
            p.dim,
        );
    }
    ui.painter().text(
        egui::pos2(rect.left() + x_action, rect.center().y),
        Align2::CENTER_CENTER,
        "ДЕЙСТВИЕ",
        FontId::new(10.8, FontFamily::Monospace),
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
        ui.allocate_exact_size(Vec2::new(ui.available_width(), 38.0), Sense::click());
    if response.hovered() {
        ui.painter()
            .rect_filled(rect, CornerRadius::same(5), p.panel_alt);
    }
    if selected {
        ui.painter()
            .rect_filled(rect, CornerRadius::same(5), p.accent.gamma_multiply(0.06));
        ui.painter().rect_filled(
            egui::Rect::from_min_size(rect.left_top(), Vec2::new(2.0, rect.height())),
            CornerRadius::ZERO,
            p.accent,
        );
    }
    let (x_addr, x_colo, x_country, x_rtt, x_dot, x_status, x_fail, x_probe, x_lines, _) =
        server_columns(rect.width());
    let addr = fit_text(ui, &server.addr, 11.2, x_colo - x_addr - 12.0);
    draw_text(ui, rect, x_addr, &addr, 11.2, p.text);
    draw_text(ui, rect, x_colo, dash(&server.colo), 11.2, p.dim);
    draw_text(ui, rect, x_country, dash(&server.country), 11.2, p.dim);
    let rtt = if server.dead || server.rtt_ms <= 0 {
        "—".to_owned()
    } else {
        format!("{} ms", server.rtt_ms)
    };
    draw_text(ui, rect, x_rtt, &rtt, 11.2, p.dim);
    let (state, color) = if server.dead {
        ("МЁРТВ", p.err)
    } else {
        ("ОК", p.ok)
    };
    ui.painter()
        .circle_filled(egui::pos2(rect.left() + x_dot, rect.center().y), 2.3, color);
    draw_text(ui, rect, x_status, state, 11.0, color);
    draw_text(
        ui,
        rect,
        x_fail,
        &server.fail_count.to_string(),
        11.0,
        if server.fail_count > 0 {
            p.warn
        } else {
            p.faint
        },
    );
    draw_text(ui, rect, x_probe, &server_probe_time(server), 10.6, p.faint);
    draw_text(ui, rect, x_lines, &lines.to_string(), 11.2, p.dim);
    if selected {
        draw_text_right(ui, rect, 12.0, "ТЕКУЩИЙ", 9.6, p.ok);
        false
    } else if server.dead {
        draw_text_right(ui, rect, 12.0, "—", 9.0, p.faint);
        false
    } else {
        small_button(ui, rect, rect.right() - 12.0, "выбрать")
    }
}

fn small_button_width(text: &str) -> f32 {
    (text.chars().count() as f32 * 6.2 + 18.0).clamp(60.0, 96.0)
}

fn small_button(ui: &mut Ui, row: egui::Rect, right: f32, text: &str) -> bool {
    let width = small_button_width(text);
    let rect = egui::Rect::from_min_size(
        egui::pos2(right - width, row.center().y - 12.0),
        Vec2::new(width, 24.0),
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
        FontId::new(10.2, FontFamily::Monospace),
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

fn prefix_dupe_word(count: usize) -> &'static str {
    let tail = count % 100;
    if (11..=14).contains(&tail) {
        "дублей"
    } else {
        match count % 10 {
            1 => "дубль",
            2..=4 => "дубля",
            _ => "дублей",
        }
    }
}

fn event_word(count: usize) -> &'static str {
    let tail = count % 100;
    if (11..=14).contains(&tail) {
        "событий"
    } else {
        match count % 10 {
            1 => "событие",
            2..=4 => "события",
            _ => "событий",
        }
    }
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

fn kvw(ui: &mut Ui, p: &Palette, key: &str, value: &str, key_w: f32) {
    kvr(ui, p, key, value, key_w);
}

/// Full-width key/value row: the value is pinned to the column edge and a
/// faint leader fills the gap. Without this every spec block stopped after its
/// longest string and left a 100-600 px dead band inside the card.
fn kvr(ui: &mut Ui, p: &Palette, key: &str, value: &str, key_w: f32) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 22.0), Sense::hover());
    let color = if value == "не задан" || value == "—" || value.is_empty() {
        p.faint
    } else {
        p.text
    };
    let raw = truncate(value, 48);
    let available = (rect.right() - (rect.left() + key_w + 8.0)).max(48.0);
    let mut font_size = 13.0_f32;
    let mut galley = ui.painter().layout_no_wrap(
        raw.clone(),
        FontId::new(font_size, FontFamily::Monospace),
        color,
    );
    if galley.size().x > available {
        // A long endpoint must never paint over the neighbour column. Shrink
        // the value slightly first; if even the readable floor is too wide,
        // truncate with an ellipsis rather than clipping into the next field.
        font_size = (font_size * available / galley.size().x).max(11.0);
        galley =
            ui.painter()
                .layout_no_wrap(raw, FontId::new(font_size, FontFamily::Monospace), color);
        if galley.size().x > available {
            let char_w = (font_size * 0.602).max(1.0);
            let limit = ((available / char_w).floor() as usize).max(4);
            galley = ui.painter().layout_no_wrap(
                truncate(value, limit),
                FontId::new(font_size, FontFamily::Monospace),
                color,
            );
        }
    }
    ui.painter().text(
        egui::pos2(rect.left(), rect.center().y),
        Align2::LEFT_CENTER,
        key,
        FontId::new(12.2, FontFamily::Proportional),
        p.dim,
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
    ui.label(RichText::new(text).size(10.2).monospace().color(p.faint));
}

fn legend(ui: &mut Ui, p: &Palette, color: Color32, text: &str) {
    dot(ui, color, 2.2);
    ui.label(RichText::new(text).size(10.0).monospace().color(p.dim));
}

fn dash(value: &str) -> &str {
    if value.is_empty() {
        "—"
    } else {
        value
    }
}

/// Drop a numeric port from a host:port endpoint. The hero summary shows the
/// server node; the full endpoint with its port stays on the Servers page.
fn host_only(addr: &str) -> &str {
    if let Some((host, port)) = addr.rsplit_once(':') {
        if !host.contains(':') && !port.is_empty() && port.chars().all(|c| c.is_ascii_digit()) {
            return host;
        }
    }
    addr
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
    let up_latencies: Vec<u64> = lanes
        .iter()
        .filter(|lane| lane.up() && lane.latency_ms > 0)
        .map(|lane| lane.latency_ms)
        .collect();
    let raw_max = up_latencies.iter().max().copied().unwrap_or(0);
    let raw_min = up_latencies.iter().min().copied().unwrap_or(0);
    let spread = raw_max.saturating_sub(raw_min);
    let max_latency = raw_max.max(1);
    let use_latency = raw_max > 0;
    let dense = lanes.len() > 64;
    let mut colo_points: BTreeMap<String, (egui::Pos2, usize, f32)> = BTreeMap::new();
    for lane in lanes {
        let hash = fnv(&lane.public_ip);
        let angle = (hash % 10_000) as f32 / 10_000.0 * std::f32::consts::TAU;
        let radius_frac = if use_latency {
            0.16 + 0.78 * (lane.latency_ms.min(max_latency) as f32 / max_latency as f32)
        } else {
            // No latency sample is available (all zero or the driver has not
            // measured yet): distribute lanes through the disk by their
            // identity hash instead of drawing one solid ring at the inner
            // radius. This keeps 256-lane live pools legible.
            let jitter = ((hash >> 17) % 1000) as f32 / 1000.0;
            0.18 + 0.74 * jitter
        };
        let pos = egui::pos2(
            center.x + rx * radius_frac * angle.cos(),
            center.y + ry * radius_frac * angle.sin(),
        );
        let color = if lane.up() {
            p.ok
        } else if lane.state.eq_ignore_ascii_case("starting") {
            p.info
        } else {
            p.err
        };
        if dense {
            ui.painter().circle_filled(pos, 1.6, color);
        } else {
            let pulse = 0.55 + 0.45 * (time * 1.8 + (hash % 360) as f32 * 0.017).sin();
            ui.painter()
                .circle_filled(pos, 5.2, color.gamma_multiply(0.07 * pulse));
            ui.painter().circle_filled(pos, 2.1, color);
        }
        if lane.up() && !lane.colo.is_empty() {
            let distance = pos.distance(center);
            let entry = colo_points
                .entry(lane.colo.clone())
                .or_insert((pos, 0, -1.0));
            entry.1 += 1;
            if distance > entry.2 {
                entry.0 = pos;
                entry.2 = distance;
            }
        }
    }
    ui.painter().circle_filled(center, 1.8, p.accent);
    let mut labels: Vec<(String, egui::Pos2, usize)> = colo_points
        .into_iter()
        .map(|(colo, (pos, count, _))| (colo, pos, count))
        .collect();
    labels.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.0.cmp(&b.0)));
    let mut placed: Vec<egui::Pos2> = Vec::new();
    for (colo, anchor, count) in labels.into_iter().take(8) {
        let label = if count > 1 {
            format!("{colo} {count}")
        } else {
            colo
        };
        let mut pos = anchor + Vec2::new(6.0, -5.0);
        pos.x = pos.x.min(rect.right() - 58.0).max(rect.left() + 6.0);
        let mut chosen = None;
        for attempt in 0..9 {
            let step = ((attempt + 1) / 2) as f32 * 11.0;
            let candidate = egui::pos2(
                pos.x,
                (pos.y + if attempt % 2 == 0 { step } else { -step })
                    .clamp(rect.top() + 12.0, rect.bottom() - 24.0),
            );
            if placed.iter().all(|other| {
                (other.x - candidate.x).abs() >= 34.0 || (other.y - candidate.y).abs() >= 10.0
            }) {
                chosen = Some(candidate);
                break;
            }
        }
        let Some(pos) = chosen else {
            continue;
        };
        placed.push(pos);
        ui.painter().text(
            pos,
            Align2::LEFT_BOTTOM,
            label,
            FontId::new(8.0, FontFamily::Monospace),
            p.faint,
        );
    }
    ui.painter().text(
        egui::pos2(rect.left() + 2.0, rect.bottom() - 9.0),
        Align2::LEFT_CENTER,
        if use_latency {
            format!("разброс {spread} мс")
        } else {
            "задержка не измерена".to_owned()
        },
        FontId::new(9.0, FontFamily::Monospace),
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
    if (11..=14).contains(&n) {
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
    // Same graphite material as the AI panel: one flat surface and a very
    // sparse diagonal grain. The old vertical wash plus accent bloom made the
    // warp content area read as a different product.
    let rect = ui.max_rect();
    ui.painter().rect_filled(rect, CornerRadius::ZERO, p.bg);
    for (spacing, alpha, width, start) in [(64.0_f32, 6_u8, 0.7_f32, 0.0_f32), (64.0, 2, 0.5, 32.0)]
    {
        let mut x = rect.left() - rect.height() + start;
        let mut i = 0;
        while x < rect.right() {
            let offset = (i * 37 % 23) as f32;
            ui.painter().line_segment(
                [
                    egui::pos2(x + offset, rect.bottom()),
                    egui::pos2(x + offset + rect.height(), rect.top()),
                ],
                Stroke::new(width, Color32::from_rgba_unmultiplied(255, 255, 255, alpha)),
            );
            x += spacing;
            i += 1;
        }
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
    // Same fixed 1180×760 canvas as the AI panel: the sibling modules must
    // not drift in size when the desktop resolution changes. On desktops
    // smaller than the canvas the window shrinks and egui zooms the same
    // logical layout instead of reflowing it.
    let base = [size.0, size.1];
    let fit = if std::env::var_os("RR_WPANEL_OFFSCREEN").is_some()
        || std::env::var_os("RR_UI_NO_FIT").is_some()
    {
        rr_ui::fit::Fit {
            window: base,
            zoom: 1.0,
        }
    } else {
        rr_ui::fit::fit_base(base)
    };
    let size = fit.window;
    let mut viewport = egui::ViewportBuilder::default()
        .with_title("OmniGate · WARP EGRESS")
        .with_inner_size([size[0], size[1]])
        .with_min_inner_size([size[0], size[1]])
        .with_max_inner_size([size[0], size[1]])
        .with_resizable(false)
        .with_icon(route_icon(PALETTE.accent))
        // Undecorated sibling shell with the same in-app caption buttons as
        // the AI panel. Keep the taskbar entry so a minimized window is
        // findable; QA mode below removes it again.
        .with_decorations(false)
        .with_taskbar(true);
    let offscreen = std::env::var_os("RR_WPANEL_OFFSCREEN").is_some();
    if offscreen {
        viewport = viewport
            .with_position([-20000.0, -20000.0])
            .with_taskbar(false);
    }
    let options = eframe::NativeOptions {
        viewport,
        renderer: eframe::Renderer::Glow,
        centered: !offscreen,
        ..Default::default()
    };
    eframe::run_native(
        "OmniGate · WARP EGRESS",
        options,
        Box::new(move |cc| {
            let mut app = app;
            if fit.zoom != 1.0 {
                cc.egui_ctx.set_zoom_factor(fit.zoom);
            }
            rr_ui::app::schedule_start_minimized("OmniGate · WARP EGRESS");
            if let Ok(value) = std::env::var("RR_WPANEL_EXIT_AFTER_MS") {
                if let Ok(ms) = value.parse::<u64>() {
                    let ctx = cc.egui_ctx.clone();
                    std::thread::spawn(move || {
                        std::thread::sleep(Duration::from_millis(ms));
                        ctx.send_viewport_cmd(egui::ViewportCommand::Close);
                    });
                }
            }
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

    #[test]
    fn clock_secs_reads_live_rfc3339_and_demo_times() {
        // RFC3339 rows keep their calendar day so multi-day journals sort in
        // order; bare demo clocks start at day zero.
        assert_eq!(
            clock_secs("2026-12-22T14:13:24.470044800Z"),
            Some(1_797_948_804)
        );
        assert_eq!(clock_secs("14:13:24"), Some(14 * 3600 + 13 * 60 + 24));
        assert_eq!(clock_secs(""), None);
    }
}
