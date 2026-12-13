//! rr-wui: the warp-router panel.
//!
//! A deliberately compact sibling of the AI gateway panel: one cold accent,
//! fewer surfaces, the egress map as the hero. It shares only the visual kit
//! (`rr-ui::theme`, `rr-ui::widgets`) and the blocking wrouter client; pages,
//! navigation and radar belong to this binary. The daemon stays a separate
//! process on its own port.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use rr_ui::egui::{
    self, Align, Align2, Color32, CornerRadius, FontFamily, FontId, Frame, Label, Layout, Margin,
    RichText, Sense, Stroke, TextEdit, Ui, UiBuilder, Vec2,
};
use rr_ui::model::{PoolAccount, PoolBackend, PoolEndpoint, PoolSnapshot};
use rr_ui::pool_api::{PoolAction, PoolConnectionState, PoolMsg, PoolSession};
use rr_ui::theme::{self, Palette, PALETTE};
use rr_ui::widgets::dot;

const SIDEBAR: f32 = 192.0;
const CORNER: u8 = 7;

/// Cold graphite + steel accent: the same instrument family as the gateway
/// panel, but not its red clone. Red is reserved for failures here.
pub fn warp_palette() -> Palette {
    let mut p = PALETTE;
    p.bg = Color32::from_rgb(0x12, 0x13, 0x16);
    p.paper = Color32::from_rgb(0x16, 0x18, 0x1c);
    p.canvas = Color32::from_rgb(0x10, 0x11, 0x14);
    p.panel = Color32::from_rgb(0x19, 0x1b, 0x1f);
    p.panel_alt = Color32::from_rgb(0x1f, 0x22, 0x27);
    p.raised = Color32::from_rgb(0x26, 0x2a, 0x31);
    p.stroke = Color32::from_rgb(0x2b, 0x30, 0x37);
    p.cell0 = Color32::from_rgb(0x22, 0x25, 0x2a);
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
            awaiting: false,
            last_refresh: Instant::now(),
            busy: false,
            notice: None,
            account_count: 1,
            pool_size: 8,
            pool_size_loaded: false,
            delete_confirm: None,
            demo,
        };
        if let Some(pool) = app.snap.as_ref().and_then(|snap| snap.pool.as_ref()) {
            app.pool_size = pool.size.max(1);
            app.pool_size_loaded = true;
        }
        app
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

    fn poll(&mut self) {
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
                }
                PoolMsg::Connection(state, detail) => {
                    self.conn = state;
                    self.conn_detail = detail;
                    if state != PoolConnectionState::Connecting {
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
                    if let Some(session) = &self.session {
                        session.request_refresh();
                        self.awaiting = true;
                    }
                }
            }
        }
        if !self.awaiting && self.last_refresh.elapsed() >= Duration::from_secs(3) {
            self.last_refresh = Instant::now();
            self.awaiting = session.request_refresh();
        }
    }

    fn act(&mut self, action: PoolAction) {
        let Some(session) = &self.session else {
            self.notice = Some(Notice {
                text: format!("{}: demo mode", action.name()),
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
        self.accounts().iter().filter(|account| account.active).count()
    }
}

impl WarpApp {
    /// One frame of the panel. The native shell calls this from
    /// `eframe::App::ui`; the headless smoke test drives it with a bare
    /// `egui::Context::run_ui`.
    pub fn render_ui(&mut self, ui: &mut Ui) {
        self.poll();
        let ctx = ui.ctx().clone();
        let p = warp_palette();
        theme::apply_with(&ctx, p);
        ctx.request_repaint_after(Duration::from_millis(90));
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
                    ui.painter().rect_filled(logo, CornerRadius::same(7), p.accent);
                    ui.painter().circle_stroke(
                        logo.center(),
                        6.2,
                        Stroke::new(2.4, p.panel),
                    );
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
                    let (rect, response) =
                        ui.allocate_exact_size(Vec2::new(ui.available_width(), 32.0), Sense::click());
                    if selected {
                        ui.painter().rect_filled(
                            rect,
                            CornerRadius::same(6),
                            p.accent.gamma_multiply(0.14),
                        );
                        ui.painter().rect_filled(
                            egui::Rect::from_min_size(rect.min, Vec2::new(2.0, rect.height())),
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
                    nav_icon(ui.painter(), rect, screen, if selected { p.accent } else { p.faint });
                    ui.painter().text(
                        egui::pos2(rect.left() + 38.0, rect.center().y),
                        Align2::LEFT_CENTER,
                        label,
                        FontId::new(12.0, FontFamily::Proportional),
                        color,
                    );
                    if response.clicked() {
                        target = screen;
                    }
                    ui.add_space(1.0);
                }
                ui.add_space(16.0);
                ui.with_layout(Layout::bottom_up(Align::Min), |ui| {
                    ui.add_space(2.0);
                    ui.label(
                        RichText::new(format!(
                            "v0.1.0 · {}",
                            if self.demo { "demo" } else { "live" }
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
                                self.conn.label(),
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
                ui.set_width(150.0);
                ui.label(
                    RichText::new("АКТИВНЫЙ ВЫХОД")
                        .size(8.0)
                        .color(p.faint),
                );
                ui.add_space(2.0);
                ui.label(
                    RichText::new(prefix64(&status.public_ip))
                        .size(9.0)
                        .monospace()
                        .color(p.text),
                );
                ui.add_space(2.0);
                ui.label(
                    RichText::new(format!("host …{}", ip_tail(&status.public_ip, 10)))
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
                        RichText::new(format!("· {}", dash(&status.mode)))
                            .size(8.5)
                            .monospace()
                            .color(p.faint),
                    );
                });
            });
    }

    fn header(
        &self,
        ui: &mut Ui,
        p: &Palette,
        section: &str,
        title: &str,
        sub: &str,
    ) {
        ui.horizontal(|ui| {
            ui.vertical(|ui| {
                ui.label(
                    RichText::new(format!("WARP EGRESS · {section}"))
                        .size(9.0)
                        .color(p.accent),
                );
                ui.add_space(1.0);
                ui.label(RichText::new(title).size(20.0).strong().color(p.text));
                ui.add_space(1.0);
                ui.label(RichText::new(sub).size(10.5).color(p.faint));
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
                pill(ui, &mode.to_uppercase(), p.info);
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
            return ("DEMO", p.warn);
        }
        match self.conn {
            PoolConnectionState::Connected => ("LIVE", p.ok),
            PoolConnectionState::Partial => ("PARTIAL", p.warn),
            PoolConnectionState::Connecting => ("SYNC", p.info),
            PoolConnectionState::Unavailable => ("DOWN", p.err),
            PoolConnectionState::Stopped => ("STOPPED", p.faint),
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
                Vec2::new(width, 272.0),
                Layout::left_to_right(Align::Min),
                |ui| {
                    ui.allocate_ui_with_layout(
                        Vec2::new(left_w, 272.0),
                        Layout::top_down(Align::Min),
                        |ui| {
                            section_row(
                                ui,
                                p,
                                "КАРТА ВЫХОДОВ",
                                &format!(
                                    "{} линий · {} /64 · {} регионов",
                                    self.up(),
                                    self.unique_prefixes(),
                                    colo_counts(self.backends()).len()
                                ),
                            );
                            radar(
                                ui,
                                p,
                                self.backends(),
                                self.started.elapsed().as_secs_f32(),
                            );
                            state_stack(ui, p, self.backends());
                        },
                    );
                    let sep_x = ui.cursor().left() + 6.0;
                    ui.add_space(12.0);
                    ui.allocate_ui_with_layout(
                        Vec2::new(ui.available_width(), 272.0),
                        Layout::top_down(Align::Min),
                        |ui| {
                            section_row(ui, p, "ТЕКУЩИЙ ВЫХОД", "активный WARP");
                            let status = self.status().cloned().unwrap_or_default();
                            ui.add_space(2.0);
                            ui.label(
                                RichText::new(truncate(&status.public_ip, 30))
                                    .size(12.0)
                                    .monospace()
                                    .color(p.text),
                            );
                            ui.add_space(1.0);
                            ui.horizontal(|ui| {
                                dot(ui, if status.warp_on { p.ok } else { p.warn }, 2.8);
                                ui.label(
                                    RichText::new(if status.warp_on {
                                        "WARP активен"
                                    } else {
                                        "WARP idle"
                                    })
                                    .size(9.5)
                                    .monospace()
                                    .color(if status.warp_on { p.ok } else { p.warn }),
                                );
                            });
                            ui.add_space(9.0);
                            ui.horizontal_top(|ui| {
                                ui.allocate_ui_with_layout(
                                    Vec2::new(224.0, 178.0),
                                    Layout::top_down(Align::Min),
                                    |ui| {
                                        kv(ui, p, "COLO", dash(&status.colo));
                                        kv(ui, p, "Сервер", dash(&status.server));
                                        kv(ui, p, "SOCKS", dash(&status.socks_addr));
                                        kv(ui, p, "HTTP", dash(&status.http_addr));
                                        kv(
                                            ui,
                                            p,
                                            "Задержка",
                                            &if status.latency_ms > 0 {
                                                format!("{} ms", status.latency_ms)
                                            } else {
                                                "—".to_owned()
                                            },
                                        );
                                        ui.add_space(8.0);
                                        ui.horizontal(|ui| {
                                            if text_button(ui, p, "↻ Ротация") {
                                                self.act(PoolAction::RotatePool);
                                            }
                                            if text_button(ui, p, "⇄ Ретуннель") {
                                                self.act(PoolAction::RetunnelPool);
                                            }
                                        });
                                    },
                                );
                                ui.add_space(10.0);
                                ui.allocate_ui_with_layout(
                                    Vec2::new(ui.available_width(), 178.0),
                                    Layout::top_down(Align::Min),
                                    |ui| {
                                        section_row(ui, p, "ПУЛ", "состояние");
                                        kv(ui, p, "Пул", &format!("{} / {}", self.serving(), self.spares() + self.serving()));
                                        kv(ui, p, "Префиксы", &format!("{}", self.unique_prefixes()));
                                        kv(ui, p, "Аккаунты", &format!("{} / {}", self.active_accounts(), self.accounts().len()));
                                        kv(ui, p, "Стратегия", short_rotation(&status.pool_rotation));
                                        kv(ui, p, "Аптайм", &format!("{} мин", self.started.elapsed().as_secs() / 60));
                                    },
                                );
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
        surface(ui, p, |ui| {
            let width = ui.available_width();
            let left_w = (width - 22.0) * 0.58;
            let mut go_lanes = false;
            let mut go_journal = false;
            ui.allocate_ui_with_layout(
                Vec2::new(width, 200.0),
                Layout::left_to_right(Align::Min),
                |ui| {
                    ui.allocate_ui_with_layout(
                        Vec2::new(left_w, 200.0),
                        Layout::top_down(Align::Min),
                        |ui| {
                            let shown = 6;
                            let visible = self.up().min(shown);
                            section_row(
                                ui,
                                p,
                                "ЛИНИИ",
                                &format!("{visible} из {} живых · {} всего", self.up(), self.total()),
                            );
                            let mut lanes: Vec<&PoolBackend> =
                                self.backends().iter().filter(|lane| lane.up()).collect();
                            lanes.sort_by_key(|lane| lane.latency_ms);
                            if lanes.is_empty() {
                                empty_line(ui, p, "живых линий нет");
                            }
                            for lane in lanes.iter().take(shown) {
                                mini_lane(ui, p, lane);
                            }
                            ui.add_space(3.0);
                            if text_button(ui, p, "все линии →") {
                                go_lanes = true;
                            }
                        },
                    );
                    let sep_x = ui.cursor().left() + 9.0;
                    ui.add_space(18.0);
                    ui.allocate_ui_with_layout(
                        Vec2::new(ui.available_width(), 200.0),
                        Layout::top_down(Align::Min),
                        |ui| {
                            let errors = self
                                .snap
                                .as_ref()
                                .map(|snap| snap.activity.iter().filter(|row| !row.ok).count())
                                .unwrap_or(0);
                            section_row(
                                ui,
                                p,
                                "СОБЫТИЯ",
                                &format!("{errors} {}", error_word(errors)),
                            );
                            let rows: Vec<_> = self
                                .snap
                                .as_ref()
                                .map(|snap| snap.activity.iter().rev().take(5).collect())
                                .unwrap_or_default();
                            if rows.is_empty() {
                                empty_line(ui, p, "активности пока нет");
                            }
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
                                draw_text(
                                    ui,
                                    rect,
                                    66.0,
                                    &truncate(&entry.action, 18),
                                    8.8,
                                    p.dim,
                                );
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
                            ui.add_space(3.0);
                            if text_button(ui, p, "журнал →") {
                                go_journal = true;
                            }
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
        });
    }

    fn lanes(&mut self, ui: &mut Ui, p: &Palette) {
        self.header(
            ui,
            p,
            "02",
            "Линии и префиксы",
            "каждая линия — отдельный туннель; слабый префикс уходит в redraw",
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
                    self.total() - self.up()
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
                if text_button(ui, p, "↻ все") {
                    self.act(PoolAction::RotatePool);
                }
                ui.label(
                    RichText::new(format!("{} / {}", self.up(), self.total()))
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
                    LaneFilter::Down => {
                        !lane.up() && !lane.state.eq_ignore_ascii_case("starting")
                    }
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
                            self.act(PoolAction::RedrawLane { id: lane.id.clone() });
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
                let per_column = 4;
                let shown = groups.len().min(per_column * 3);
                section_row(
                    ui,
                    p,
                    "ПРЕФИКСЫ /64",
                    &format!("{} из {} · {} дублей", shown, groups.len(), dupes),
                );
                let divider_top = ui.cursor().top();
                let divider_left = ui.cursor().left();
                let divider_width = ui.available_width();
                let col_w = divider_width / 3.0;
                let (header, _) = ui.allocate_exact_size(
                    Vec2::new(divider_width, 14.0),
                    Sense::hover(),
                );
                for left in [0.0, col_w, 2.0 * col_w] {
                    ui.painter().text(
                        egui::pos2(header.left() + left + 2.0, header.center().y),
                        Align2::LEFT_CENTER,
                        "ПРЕФИКС",
                        FontId::new(8.8, FontFamily::Monospace),
                        p.dim,
                    );
                    ui.painter().text(
                        egui::pos2(header.left() + left + col_w - 8.0, header.center().y),
                        Align2::RIGHT_CENTER,
                        "ЛИНИЙ · ЖИВ · ЛУЧШИЙ",
                        FontId::new(8.8, FontFamily::Monospace),
                        p.dim,
                    );
                }
                for row in 0..per_column {
                    let (rect, _) = ui.allocate_exact_size(
                        Vec2::new(divider_width, 17.0),
                        Sense::hover(),
                    );
                    for (index, left) in [0.0, col_w, 2.0 * col_w].iter().enumerate() {
                        let group = index * per_column + row;
                        let Some((prefix, total, up, best)) = groups.get(group) else {
                            continue;
                        };
                        draw_text(ui, rect, left + 2.0, prefix, 8.6, p.text);
                        let tail = format!(
                            "{}× · живых {}{}",
                            total,
                            up,
                            if *best > 0 {
                                format!(" · {} ms", best)
                            } else {
                                String::new()
                            }
                        );
                        ui.painter().text(
                            egui::pos2(rect.left() + left + col_w - 8.0, rect.center().y),
                            Align2::RIGHT_CENTER,
                            tail,
                            FontId::new(8.2, FontFamily::Monospace),
                            p.faint,
                        );
                    }
                }
                for step in 1..3 {
                    let x = divider_left + divider_width * step as f32 / 3.0;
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
            "активный аккаунт задаёт identity; смена аккаунта — новые /64",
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
        ui.horizontal_wrapped(|ui| {
            if text_button(ui, p, "+1 аккаунт") {
                self.act(PoolAction::CreateAccounts { count: 1, delay_s: 0 });
            }
            ui.label(RichText::new("кол-во").size(9.0).color(p.faint));
            ui.add(
                egui::DragValue::new(&mut self.account_count)
                    .range(1..=20)
                    .prefix("N "),
            );
            if text_button(ui, p, "создать") {
                self.act(PoolAction::CreateAccounts {
                    count: self.account_count,
                    delay_s: 1,
                });
            }
            if text_button(ui, p, "⇄ сменить IP") {
                self.act(PoolAction::SwapIp);
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.label(
                    RichText::new(format!(
                        "{} из {} активен",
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
            let height = (accounts.len() as f32 * 34.0 + 16.0).clamp(80.0, 520.0);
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
                section_row(ui, p, "АКТИВНАЯ ИДЕНТИЧНОСТЬ", "1 аккаунт = 1 WARP identity");
                ui.columns(2, |columns| {
                    let active_account = accounts.iter().find(|account| account.active);
                    kv(
                        &mut columns[0],
                        p,
                        "Account",
                        active_account.map(|account| account.id.as_str()).unwrap_or(active.as_str()),
                    );
                    kv(
                        &mut columns[0],
                        p,
                        "Virtual IP",
                        active_account.map(|account| account.virtual_ip.as_str()).unwrap_or("—"),
                    );
                    kv(&mut columns[0], p, "State", "ACTIVE");
                    kv(&mut columns[1], p, "WARP IP", &status.public_ip);
                    kv(&mut columns[1], p, "/64", &prefix64(&status.public_ip));
                    kv(
                        &mut columns[1],
                        p,
                        "Задержка",
                        &format!("{} ms", status.latency_ms),
                    );
                });
                ui.add_space(5.0);
                ui.label(
                    RichText::new(
                        "смена IP пересоздаёт туннель на активном аккаунте; пул подхватывает новый /64 автоматически",
                    )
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
                section_row(ui, p, "ПОСЛЕДНИЕ", "accounts + pool");
                let rows: Vec<_> = self
                    .snap
                    .as_ref()
                    .map(|snap| {
                        snap.activity
                            .iter()
                            .rev()
                            .filter(|entry| entry.action.starts_with("accounts."))
                            .take(4)
                            .collect()
                    })
                    .unwrap_or_default();
                for entry in rows {
                    let (rect, _) = ui.allocate_exact_size(
                        Vec2::new(ui.available_width(), 20.0),
                        Sense::hover(),
                    );
                    draw_text(ui, rect, 2.0, &clock_time(&entry.time), 8.6, p.faint);
                    ui.painter().circle_filled(
                        egui::pos2(rect.left() + 76.0, rect.center().y),
                        2.2,
                        if entry.ok { p.ok } else { p.err },
                    );
                    draw_text(ui, rect, 88.0, &entry.action, 8.8, p.text);
                    draw_text(
                        ui,
                        rect,
                        300.0,
                        &truncate(&entry.detail, 60),
                        8.6,
                        p.dim,
                    );
                }
                ui.add_space(8.0);
                ui.painter().hline(
                    ui.max_rect().x_range(),
                    ui.cursor().top(),
                    Stroke::new(1.0, p.stroke.gamma_multiply(0.7)),
                );
                ui.add_space(6.0);
                section_row(ui, p, "ПРАВИЛА", "identity contract");
                for (color, text) in [
                    (p.ok, "1 аккаунт = 1 WARP identity и отдельный /64"),
                    (p.info, "смена IP пересоздаёт туннель, старый /64 уходит из пула"),
                    (p.warn, "удаление аккаунта возвращает его линии в общий пул"),
                ] {
                    ui.horizontal(|ui| {
                        dot(ui, color, 2.4);
                        ui.label(
                            RichText::new(text)
                                .size(9.0)
                                .monospace()
                                .color(p.dim),
                        );
                    });
                }
            });
        }
        if let Some(id) = &self.delete_confirm {
            ui.add_space(4.0);
            ui.label(
                RichText::new(format!(
                    "удаление {}: нажмите «удалить» ещё раз",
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
                        "{} адресов · {} мертвых",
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
            let height = (servers.len() as f32 * 30.0 + 40.0).clamp(80.0, 600.0);
            egui::ScrollArea::vertical()
                .id_salt("server-table")
                .max_height(height)
                .auto_shrink([false, false])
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
                        if server_row(
                            ui,
                            p,
                            server,
                            server.addr == selected_addr,
                            lines,
                        ) {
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
                    kv(&mut columns[1], p, "Состояние", if server.dead { "DEAD" } else { "UP" });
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
            "activity пула и stdout wrouter без догадок",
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
            if chip(ui, p, "все", !self.journal_errors_only) {
                self.journal_errors_only = false;
            }
            if chip(
                ui,
                p,
                &format!("ошибки {errors}"),
                self.journal_errors_only,
            ) {
                self.journal_errors_only = true;
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                if text_button(ui, p, "обновить") {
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
        surface(ui, p, |ui| {
            match self.journal_tab {
                JournalTab::Activity => {
                    journal_header(ui, p);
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
                    if rows.is_empty() {
                        ui.add_space(8.0);
                        empty_line(ui, p, "activity пуст");
                    }
                    for entry in rows {
                        let (rect, _) = ui.allocate_exact_size(
                            Vec2::new(ui.available_width(), 22.0),
                            Sense::hover(),
                        );
                        draw_text(ui, rect, 8.0, &clock_time(&entry.time), 9.0, p.dim);
                        ui.painter().circle_filled(
                            egui::pos2(rect.left() + 154.0, rect.center().y),
                            2.3,
                            if entry.ok { p.ok } else { p.err },
                        );
                        draw_text(ui, rect, 168.0, &entry.action, 9.2, p.text);
                        draw_text(
                            ui,
                            rect,
                            350.0,
                            &truncate(&entry.detail, 64),
                            9.0,
                            p.dim,
                        );
                        if !entry.err.is_empty() {
                            draw_text_right(
                                ui,
                                rect,
                                4.0,
                                &truncate(&entry.err, 44),
                                8.8,
                                p.err,
                            );
                        }
                    }
                    if let Some(entry) = self
                        .snap
                        .as_ref()
                        .and_then(|snap| snap.activity.last())
                    {
                        ui.add_space(8.0);
                        ui.painter().hline(
                            ui.max_rect().x_range(),
                            ui.cursor().top(),
                            Stroke::new(1.0, p.stroke.gamma_multiply(0.7)),
                        );
                        ui.add_space(6.0);
                        section_row(ui, p, "ПОСЛЕДНЕЕ СОБЫТИЕ", "detail + timestamp");
                        ui.columns(2, |columns| {
                            kv(&mut columns[0], p, "Time", &entry.time);
                            kv(&mut columns[0], p, "Action", &entry.action);
                            kv(
                                &mut columns[0],
                                p,
                                "Status",
                                if entry.ok { "ok" } else { "error" },
                            );
                            kv(
                                &mut columns[1],
                                p,
                                "Detail",
                                &truncate(&entry.detail, 52),
                            );
                            let error_text = if entry.err.is_empty() {
                                "—".to_owned()
                            } else {
                                truncate(&entry.err, 52)
                            };
                            kv(&mut columns[1], p, "Error", &error_text);
                        });
                    }
                }
                JournalTab::Daemon => {
                    let logs = self
                        .snap
                        .as_ref()
                        .map(|snap| snap.logs.as_slice())
                        .unwrap_or(&[]);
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
                                        RichText::new(line)
                                            .size(9.0)
                                            .monospace()
                                            .color(p.dim),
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
                Vec2::new(width, 560.0),
                Layout::left_to_right(Align::Min),
                |ui| {
                    ui.allocate_ui_with_layout(
                        Vec2::new(left_w, 560.0),
                        Layout::top_down(Align::Min),
                        |ui| {
                            section_row(ui, p, "ПОДКЛЮЧЕНИЕ", "control API");
                            kv(ui, p, "Endpoint", &self.endpoint);
                            kv(
                                ui,
                                p,
                                "Токен",
                                if self.demo {
                                    "demo mode"
                                } else if self.token_configured {
                                    "задан"
                                } else {
                                    "не задан"
                                },
                            );
                            kv(ui, p, "Соединение", self.conn.label());
                            if let Some(status) = self.status() {
                                kv(ui, p, "Версия", dash(&status.version));
                                kv(ui, p, "Публичный IP", dash(&status.public_ip));
                                kv(ui, p, "COLO", dash(&status.colo));
                                kv(ui, p, "Режим", dash(&status.mode));
                                kv(ui, p, "Ротация", dash(&status.rotate_mode));
                                kv(
                                    ui,
                                    p,
                                    "Интервал (s)",
                                    &format!("{} s", status.rotate_interval_s),
                                );
                            }
                            ui.add_space(10.0);
                            section_row(ui, p, "RUNTIME", "живой снимок");
                            kv(ui, p, "Аптайм", &format!("{} min", self.started.elapsed().as_secs() / 60));
                            kv(
                                ui,
                                p,
                                "Обновление",
                                &format!("{:.0} s ago", self.last_refresh.elapsed().as_secs_f64()),
                            );
                            if let Some(status) = self.status() {
                                kv(ui, p, "API", &format!("{} ms", status.latency_ms));
                                kv(ui, p, "Линии", &format!("{} / {}", self.up(), self.total()));
                                kv(ui, p, "Префиксы", &self.unique_prefixes().to_string());
                            }
                            kv(
                                ui,
                                p,
                                "Аккаунты",
                                &format!("{} / {}", self.active_accounts(), self.accounts().len()),
                            );
                            ui.add_space(12.0);
                            section_row(ui, p, "ДИАГНОСТИКА", "секции ответа");
                            let errors = self
                                .snap
                                .as_ref()
                                .map(|snap| snap.section_errors())
                                .unwrap_or_default();
                            if errors.is_empty() {
                                ui.horizontal(|ui| {
                                    dot(ui, p.ok, 2.6);
                                    ui.label(
                                        RichText::new("все секции ответили")
                                            .size(9.5)
                                            .monospace()
                                            .color(p.ok),
                                    );
                                });
                            } else {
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
                            ui.add_space(7.0);
                            ui.label(
                                RichText::new(
                                    "Изменения уходят в wrouter сразу; GUI не перезапускает линии сам.",
                                )
                                .size(9.0)
                                .color(p.faint),
                            );
                        },
                    );
                    let sep_x = ui.cursor().left() + 8.0;
                    ui.add_space(16.0);
                    ui.allocate_ui_with_layout(
                        Vec2::new(ui.available_width(), 560.0),
                        Layout::top_down(Align::Min),
                        |ui| {
                            section_row(ui, p, "ПУЛ", "конфиг");
                            ui.horizontal(|ui| {
                                ui.label(RichText::new("слотов").size(10.0).color(p.dim));
                                ui.add(egui::DragValue::new(&mut self.pool_size).range(1..=512));
                                if text_button(ui, p, "применить") {
                                    apply_pool = Some(self.pool_size);
                                }
                            });
                            ui.add_space(6.0);
                            if text_button(ui, p, "ротация пула") {
                                self.act(PoolAction::RotatePool);
                            }
                            if text_button(ui, p, "retunnel") {
                                self.act(PoolAction::RetunnelPool);
                            }
                            if text_button(ui, p, "открыть каталог") {
                                self.act(PoolAction::OpenConfigDir);
                            }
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
                                kv(ui, p, "Стратегия", short_rotation(&status.pool_rotation));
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
                            ui.add_space(12.0);
                            section_row(ui, p, "ПОСЛЕДНИЕ", "активность");
                            let recent: Vec<_> = self
                                .snap
                                .as_ref()
                                .map(|snap| {
                                    snap.activity
                                        .iter()
                                        .rev()
                                        .filter(|entry| !entry.action.is_empty())
                                        .take(4)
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
                                    &truncate(&entry.detail, 36),
                                    8.8,
                                    p.dim,
                                );
                            }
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
    let frame = ui
        .ctx()
        .data(|data| data.get_temp::<u64>(id).unwrap_or(0));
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
    let rest = (ui.available_height() - 24.0).max(0.0);
    ui.add_space(rest);
    page_footer(ui, p, app);
}

fn page_footer(ui: &mut Ui, p: &Palette, app: &WarpApp) {
    ui.add_space(7.0);
    ui.horizontal(|ui| {
        ui.label(
            RichText::new("wrouter · control API · ui 3s")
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
                        .map(|status| status.pool_rotation.as_str())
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
    let account_value = if app.accounts().is_empty() {
        "—".to_owned()
    } else {
        format!("{} / {}", app.active_accounts(), app.accounts().len())
    };
    surface(ui, p, |ui| {
        let width = ui.available_width();
        let (rect, _) = ui.allocate_exact_size(Vec2::new(width, 50.0), Sense::hover());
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
                p.ok,
            ),
            (
                "ПРЕФИКСЫ /64",
                app.unique_prefixes().to_string(),
                "разных адресов в пуле".to_owned(),
                p.accent,
            ),
            ("АККАУНТ", account_value, "активный аккаунт".to_owned(), p.info),
            (
                "ЗАДЕРЖКА",
                latency
                    .map(|ms| format!("{ms} ms"))
                    .unwrap_or_else(|| "—".to_owned()),
                "последняя проверка".to_owned(),
                p.warn,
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
            child.label(RichText::new(value).size(18.0).strong().color(p.text));
            child.add_space(1.0);
            child.label(
                RichText::new(sub)
                    .size(9.0)
                    .color(color.gamma_multiply(0.78)),
            );
        }
    });
}

fn section_row(ui: &mut Ui, p: &Palette, title: &str, right: &str) {
    ui.horizontal(|ui| {
        ui.label(
            RichText::new(title)
                .size(8.5)
                .monospace()
                .color(p.accent),
        );
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            ui.label(
                RichText::new(right)
                    .size(8.5)
                    .monospace()
                    .color(p.faint),
            );
        });
    });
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
        egui::Button::new(
            RichText::new(label)
                .size(9.0)
                .monospace()
                .color(p.dim),
        )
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
                    [egui::pos2(c.x - 5.0, c.y + dy), egui::pos2(c.x + 5.0, c.y + dy)],
                    stroke,
                );
                painter.circle_filled(
                    egui::pos2(c.x + [-3.0, 2.0, -1.0][i], c.y + dy),
                    1.3,
                    color,
                );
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
                egui::Rect::from_min_size(
                    egui::pos2(c.x - 4.5, c.y - 5.0),
                    Vec2::new(9.0, 10.0),
                ),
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
    let (rect, _) = ui.allocate_exact_size(
        Vec2::new(ui.available_width(), 4.0),
        Sense::hover(),
    );
    let mut x = rect.left();
    for (count, color) in [
        (up, p.ok),
        (starting, p.info),
        (down, p.err),
    ] {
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
                RichText::new(format!("{} /64", unique_prefix_count(lanes)))
                    .size(8.5)
                    .monospace()
                    .color(p.faint),
            );
        });
    });
}

fn mini_lane(ui: &mut Ui, p: &Palette, lane: &PoolBackend) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 18.0), Sense::hover());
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

fn journal_header(ui: &mut Ui, p: &Palette) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 16.0), Sense::hover());
    for (text, x) in [
        ("ВРЕМЯ", 8.0),
        ("СОБЫТИЕ", 168.0),
        ("ДЕТАЛИ", 350.0),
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
        egui::pos2(rect.right() - 4.0, rect.center().y),
        Align2::RIGHT_CENTER,
        "ОШИБКА",
        FontId::new(8.8, FontFamily::Monospace),
        p.dim,
    );
}

fn lane_header(ui: &mut Ui, p: &Palette) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 16.0), Sense::hover());
    for (text, x) in [
        ("STATE", 8.0),
        ("PUBLIC IP", 88.0),
        ("/64", 330.0),
        ("COLO", 500.0),
        ("MS", 585.0),
        ("FRONT", 645.0),
        ("ENDPOINT", 800.0),
        ("ROUTE", 950.0),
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
        egui::pos2(rect.right() - 42.0, rect.center().y),
        Align2::RIGHT_CENTER,
        "ДЕЙСТВИЕ",
        FontId::new(8.5, FontFamily::Monospace),
        p.dim,
    );
    ui.painter().text(
        egui::pos2(rect.right() - 10.0, rect.center().y),
        Align2::RIGHT_CENTER,
        "↻",
        FontId::new(10.0, FontFamily::Monospace),
        p.dim,
    );
}

fn lane_row(ui: &mut Ui, p: &Palette, index: usize, lane: &PoolBackend) -> bool {
    let (rect, response) =
        ui.allocate_exact_size(Vec2::new(ui.available_width(), 28.0), Sense::click());
    if response.hovered() {
        ui.painter().rect_filled(rect, CornerRadius::same(4), p.panel_alt);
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
    ui.painter()
        .circle_filled(egui::pos2(rect.left() + 12.0, rect.center().y), 2.6, state_color);
    draw_text(ui, rect, 22.0, &lane.state.to_uppercase(), 9.0, state_color);
    draw_text(ui, rect, 88.0, &lane.public_ip, 9.5, p.text);
    draw_text(ui, rect, 330.0, &prefix64(&lane.public_ip), 9.0, p.faint);
    draw_text(ui, rect, 500.0, dash(&lane.colo), 9.0, p.dim);
    ui.painter().text(
        egui::pos2(rect.left() + 630.0, rect.center().y),
        Align2::RIGHT_CENTER,
        if lane.latency_ms > 0 {
            lane.latency_ms.to_string()
        } else {
            "—".to_owned()
        },
        FontId::new(9.0, FontFamily::Monospace),
        if lane.latency_ms > 1000 { p.warn } else { p.dim },
    );
    draw_text(ui, rect, 645.0, dash(&lane.http_addr), 8.5, p.faint);
    draw_text(
        ui,
        rect,
        800.0,
        &truncate(&lane.endpoint, 30),
        8.5,
        p.faint,
    );
    draw_text(
        ui,
        rect,
        950.0,
        if lane.anycast { "anycast" } else { "direct" },
        8.5,
        if lane.anycast { p.dim } else { p.faint },
    );
    let action = egui::Rect::from_center_size(
        egui::pos2(rect.right() - 22.0, rect.center().y),
        Vec2::new(22.0, 18.0),
    );
    let response = ui
        .interact(
            action,
            ui.scope_id().with(("redraw", &lane.id)),
            Sense::click(),
        )
        .on_hover_text("redraw: свежий WARP handshake на этой линии")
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
        "↻",
        FontId::new(10.5, FontFamily::Proportional),
        if response.hovered() {
            p.text
        } else {
            p.dim
        },
    );
    response.clicked()
}

fn account_header(ui: &mut Ui, p: &Palette) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 16.0), Sense::hover());
    for (text, x) in [
        ("ID", 8.0),
        ("VIRTUAL IP", 200.0),
        ("CREATED", 360.0),
        ("STATE", 500.0),
        ("PUBLIC /64", 620.0),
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
        egui::pos2(rect.right() - 24.0, rect.center().y),
        Align2::RIGHT_CENTER,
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
        ui.painter().rect_filled(
            rect,
            CornerRadius::same(4),
            p.accent.gamma_multiply(0.06),
        );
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
        if active { "ACTIVE" } else { "IDLE" },
        9.0,
        color,
    );
    draw_text(
        ui,
        rect,
        620.0,
        if public_prefix.is_empty() {
            "—"
        } else {
            public_prefix
        },
        8.8,
        p.dim,
    );
    let mut result = AccountAction::None;
    if active {
        let chip = egui::Rect::from_min_size(
            egui::pos2(rect.right() - 186.0, rect.center().y - 8.5),
            Vec2::new(70.0, 17.0),
        );
        ui.painter().rect_stroke(
            chip,
            CornerRadius::same(4),
            Stroke::new(1.0, p.stroke),
            egui::StrokeKind::Inside,
        );
        ui.painter().text(
            chip.center(),
            Align2::CENTER_CENTER,
            "активен",
            FontId::new(8.2, FontFamily::Monospace),
            p.ok,
        );
    } else if small_button(ui, rect, rect.right() - 116.0, "активировать") {
        result = AccountAction::Activate(account.id.clone());
    }
    if small_button(ui, rect, rect.right() - 24.0, "удалить") {
        result = AccountAction::Delete(account.id.clone());
    }
    result
}

fn server_header(ui: &mut Ui, p: &Palette) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 16.0), Sense::hover());
    for (text, x) in [
        ("ADDR", 8.0),
        ("COLO", 300.0),
        ("COUNTRY", 380.0),
        ("RTT", 500.0),
        ("STATE", 590.0),
        ("FAILS", 690.0),
        ("SCANNED", 780.0),
        ("LINES", 880.0),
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
        egui::pos2(rect.right() - 24.0, rect.center().y),
        Align2::RIGHT_CENTER,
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
        ui.painter().rect_filled(rect, CornerRadius::same(4), p.panel_alt);
    }
    draw_text(ui, rect, 8.0, &server.addr, 9.0, p.text);
    draw_text(ui, rect, 300.0, dash(&server.colo), 9.0, p.dim);
    draw_text(ui, rect, 380.0, dash(&server.country), 9.0, p.dim);
    draw_text(
        ui,
        rect,
        500.0,
        &if server.dead || server.rtt_ms <= 0 {
            "—".to_owned()
        } else {
            format!("{} ms", server.rtt_ms)
        },
        9.0,
        p.dim,
    );
    let (state, color) = if server.dead { ("DEAD", p.err) } else { ("UP", p.ok) };
    draw_text(ui, rect, 590.0, state, 9.0, color);
    draw_text(
        ui,
        rect,
        690.0,
        &server.fail_count.to_string(),
        9.0,
        if server.fail_count > 0 { p.warn } else { p.faint },
    );
    draw_text(
        ui,
        rect,
        780.0,
        &clock_time(&server.scanned_at),
        8.8,
        p.faint,
    );
    draw_text(ui, rect, 880.0, &lines.to_string(), 9.0, p.dim);
    if selected {
        ui.painter().text(
            egui::pos2(rect.right() - 24.0, rect.center().y),
            Align2::RIGHT_CENTER,
            "ТЕКУЩИЙ",
            FontId::new(8.2, FontFamily::Monospace),
            p.ok,
        );
        false
    } else {
        small_button(ui, rect, rect.right() - 24.0, "выбрать")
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
    ui.painter().rect_filled(
        rect,
        CornerRadius::same(4),
        if response.hovered() {
            p.raised
        } else {
            Color32::TRANSPARENT
        },
    );
    ui.painter().rect_stroke(
        rect,
        CornerRadius::same(4),
        Stroke::new(1.0, p.stroke),
        egui::StrokeKind::Inside,
    );
    ui.painter().text(
        rect.center(),
        Align2::CENTER_CENTER,
        text,
        FontId::new(8.0, FontFamily::Monospace),
        if response.hovered() {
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

fn draw_text_right(
    ui: &Ui,
    rect: egui::Rect,
    inset: f32,
    text: &str,
    size: f32,
    color: Color32,
) {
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
    ui.horizontal(|ui| {
        ui.add_sized(
            [100.0, 15.0],
            Label::new(RichText::new(key).size(9.2).color(p.faint)),
        );
        let color = if value == "не задан" || value == "—" {
            p.warn
        } else {
            p.text
        };
        ui.add(
            Label::new(
                RichText::new(truncate(value, 48))
                    .size(9.6)
                    .monospace()
                    .color(color),
            )
            .truncate(),
        );
    });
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
    let tail = value
        .split_once('T')
        .map(|(_, tail)| tail)
        .unwrap_or(value);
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
        if lane.up() {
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
    let sweep = time * 0.62;
    for step in 0..26 {
        let angle = sweep - step as f32 * 0.019;
        let alpha = (22.0 - step as f32 * 0.8).max(0.0) / 255.0;
        let inner = 0.06;
        ui.painter().line_segment(
            [
                egui::pos2(
                    center.x + rx * inner * angle.cos(),
                    center.y + ry * inner * angle.sin(),
                ),
                egui::pos2(
                    center.x + rx * angle.cos(),
                    center.y + ry * angle.sin(),
                ),
            ],
            Stroke::new(1.7, p.accent.gamma_multiply(alpha)),
        );
    }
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
    for lane in lanes {
        let hash = fnv(&lane.public_ip);
        let angle = (hash % 10_000) as f32 / 10_000.0 * std::f32::consts::TAU;
        let r = 0.30
            + 0.66 * (lane.latency_ms.clamp(0, max_latency) as f32 / max_latency as f32);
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
    }
    ui.painter().circle_filled(center, 1.8, p.accent);
    ui.painter().text(
        egui::pos2(rect.left() + 2.0, rect.bottom() - 9.0),
        Align2::LEFT_CENTER,
        format!(
            "{} {} / {} {}",
            lanes.len(),
            plural(lanes.len(), "линия", "линии", "линий"),
            unique_prefix_count(lanes),
            plural(unique_prefix_count(lanes), "префикс", "префикса", "префиксов")
        ),
        FontId::new(8.0, FontFamily::Monospace),
        p.faint,
    );
}

fn short_rotation(value: &str) -> &str {
    match value {
        "sticky_destination" => "sticky",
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
            Color32::from_rgba_unmultiplied(
                p.accent.r(),
                p.accent.g(),
                p.accent.b(),
                alpha,
            ),
        );
    }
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
