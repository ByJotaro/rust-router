//! Panel application: tabbed shell, screens, and the UI API task plumbing.
//!
//! Rendering is pure egui: [`PanelApp::ui`] can run inside eframe, inside
//! `egui_kittest`, or headless (no window) for CI and memory measurements.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex, Once};
use std::thread;
use std::time::{Duration, Instant};

use crate::api::{ApiError, ApiMode, EventStream, UiApi};
use crate::autostart::{self, AutostartStatus};
use crate::bypass::{parse_catalog, parse_state, BypassUi};
use crate::combos::{CombosState, STEP_KINDS};
use crate::config_editor::ConfigState;
use crate::demo::DemoApi;
use crate::gateway_client::{probe_gateway, GatewayProbe};
use crate::i18n::{tr, Lang};
use crate::journal::{parse_detail, parse_export, JournalState};
use crate::model::{
    compact_int, format_age, format_clock_ms, money, ActionResult, HealthRow, KeyState, KeyView,
    LevelFilter, LogEntry, LogLevel, PanelSnapshot, ProviderState, ProviderView, RequestRow,
    UiAction, UiEvent, UiStatus, UsageEvent,
};
use crate::session::{ConnectionState, LiveMsg, RemoteSession};
use crate::theme::{self, Palette, CORNER, CORNER_SM, PALETTE};
use crate::usage::{UsageMetric, UsageState};
use crate::widgets::{
    badge, bar, caption, card, compact_button, dot, field_label, flat, flat_tabs, hline, kpi,
    modal, modal_header, name_widget, primary_button, quiet_button, search_field, secondary_button,
    section, segmented, switch, toggle_row, toolbar_surface, window_button, WindowGlyph,
};
use crate::{EFRAME_VERSION, EGUI_VERSION, UI_VERSION};
use eframe::egui::{
    self, Align, Button, Color32, CornerRadius, Frame, Label, Layout, Margin, Response, RichText,
    ScrollArea, Sense, Stroke, StrokeKind, TextEdit, Ui, Vec2,
};

/// Process-wide close request for the native panel. The console signal watcher
/// sets it when the backend also receives Ctrl+C; embedded backends may call
/// [`request_shutdown`] directly. Headless runs never consume it.
static GUI_SHUTDOWN: AtomicBool = AtomicBool::new(false);
static GUI_SHUTDOWN_WAKE: Mutex<Option<egui::Context>> = Mutex::new(None);
static GUI_SIGNAL_WATCHER: Once = Once::new();

pub fn request_shutdown() {
    GUI_SHUTDOWN.store(true, Ordering::SeqCst);
    let wake = GUI_SHUTDOWN_WAKE
        .lock()
        .ok()
        .and_then(|guard| guard.clone());
    if let Some(ctx) = wake {
        ctx.request_repaint();
    }
}

fn shutdown_requested() -> bool {
    GUI_SHUTDOWN.load(Ordering::SeqCst)
}

fn install_gui_shutdown(ctx: &egui::Context) {
    if let Ok(mut guard) = GUI_SHUTDOWN_WAKE.lock() {
        *guard = Some(ctx.clone());
    }
    GUI_SIGNAL_WATCHER.call_once(|| {
        let _ = std::thread::Builder::new()
            .name("rr-ui-signal".into())
            .spawn(|| {
                let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                else {
                    return;
                };
                rt.block_on(async {
                    if tokio::signal::ctrl_c().await.is_ok() {
                        request_shutdown();
                    }
                });
            });
    });
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Screen {
    Home,
    Providers,
    Keys,
    Logs,
    Settings,
    Usage,
    Combos,
    Playground,
    /// Hidden editor reachable from Settings; no sidebar tab.
    ConfigEditor,
    ProviderDetail,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum ProviderTab {
    #[default]
    Summary,
    Keys,
    Models,
    Connection,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum ProviderModelSort {
    #[default]
    EnabledFirst,
    NameAsc,
    NameDesc,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum ProviderFilter {
    #[default]
    All,
    Online,
    Paused,
    Breaker,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProviderSection {
    Connected,
    Free,
    Subscription,
    Unconnected,
}

impl ProviderSection {
    fn label(self, lang: Lang) -> &'static str {
        match self {
            Self::Connected => tr(lang, "ПОДКЛЮЧЕНО", "CONNECTED"),
            Self::Free => tr(lang, "БЕСПЛАТНЫЕ", "FREE"),
            Self::Subscription => tr(lang, "ПОДПИСКИ", "SUBSCRIPTIONS"),
            Self::Unconnected => tr(lang, "НЕ ПОДКЛЮЧЕНО", "NOT CONNECTED"),
        }
    }
}

fn provider_is_online(provider: &ProviderView) -> bool {
    provider.keys_healthy > 0
        && provider.breaker != "open"
        && provider.state != ProviderState::Disabled
}

fn provider_filter_match(provider: &ProviderView, filter: ProviderFilter) -> bool {
    match filter {
        ProviderFilter::All => true,
        ProviderFilter::Online => provider_is_online(provider),
        ProviderFilter::Paused => provider.keys_healthy == 0 && provider.breaker != "open",
        ProviderFilter::Breaker => provider.breaker == "open",
    }
}

/// Joined instrument-style filter segments with live counts. The shared
/// toolbar search field and this control form one compact top rail instead
/// of loose text tabs floating across the card.
fn provider_filter_tabs(
    ui: &mut Ui,
    p: &Palette,
    selected: ProviderFilter,
    items: &[(ProviderFilter, String)],
) -> Option<ProviderFilter> {
    let mut picked = None;
    Frame::new()
        .fill(p.bg)
        .stroke(Stroke::new(1.0, p.stroke))
        .corner_radius(CornerRadius::same(9))
        .inner_margin(Margin::symmetric(2, 2))
        .show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.spacing_mut().item_spacing.x = 2.0;
                for (filter, label) in items {
                    let active = *filter == selected;
                    let response = ui.add(
                        Button::new(
                            RichText::new(label)
                                .size(10.5)
                                .monospace()
                                .color(if active { p.text } else { p.dim }),
                        )
                        .fill(if active {
                            p.accent.gamma_multiply(0.15)
                        } else {
                            Color32::TRANSPARENT
                        })
                        .stroke(if active {
                            Stroke::new(1.0, p.accent.gamma_multiply(0.32))
                        } else {
                            Stroke::NONE
                        })
                        .corner_radius(CornerRadius::same(7))
                        .min_size(egui::vec2(0.0, 24.0)),
                    );
                    if response.clicked() {
                        picked = Some(*filter);
                    }
                }
            });
        });
    picked
}

fn provider_section(provider: &ProviderView) -> ProviderSection {
    // A catalog entry with no keys and no traffic is a name, not a live
    // provider. Decide that before the free/subscription buckets: a keyless
    // OpenCode row with zero requests used to get a full 140 px card and made
    // the live list mostly air.
    if provider.keys_total == 0 && provider.requests == 0 {
        return ProviderSection::Unconnected;
    }
    let name = provider.name.to_ascii_lowercase();
    let subscription = provider.tier.eq_ignore_ascii_case("subscription")
        || matches!(name.as_str(), "openai" | "opencode-go" | "inferway")
        || name.starts_with("anthropic");
    let free = provider.tier.eq_ignore_ascii_case("free")
        || name.contains("free")
        || name.starts_with("opencode")
        || matches!(
            name.as_str(),
            "kilocode" | "cline" | "nvidia" | "gemini" | "cloudflare-ai"
        );
    if subscription {
        ProviderSection::Subscription
    } else if free {
        ProviderSection::Free
    } else if provider.keys_total == 0 {
        ProviderSection::Unconnected
    } else {
        ProviderSection::Connected
    }
}

// Warp-router owns its own binary and window (`wpanel`). The AI panel exposes
// only gateway-native surfaces; pool/network controls live in that separate
// module and are intentionally not navigation entries here.
const TABS: [(Screen, &str, &str, &str); 8] = [
    (Screen::Home, "01", "Главная", "Home"),
    (Screen::Providers, "02", "Провайдеры", "Providers"),
    (Screen::Combos, "03", "Комбо", "Combos"),
    (Screen::Usage, "04", "Использование", "Usage"),
    (Screen::Logs, "05", "Журналы", "Logs"),
    (Screen::Settings, "06", "Настройки", "Settings"),
    (Screen::Keys, "07", "Ключи", "Keys"),
    (Screen::Playground, "08", "Плейграунд", "Playground"),
];

#[derive(Clone, Debug)]
pub struct UiPrefs {
    pub lang: Lang,
    pub refresh_s: u64,
}

impl Default for UiPrefs {
    fn default() -> Self {
        Self {
            lang: Lang::Ru,
            refresh_s: 3,
        }
    }
}

struct StatusMsg {
    text: String,
    ok: bool,
}

enum Backend {
    /// Deterministic in-process mock, only via `--mock`/tests.
    Local(Arc<dyn UiApi>),
    /// Real authenticated UI API on a tokio background runtime.
    Remote(RemoteSession),
    /// Live mode failed before the IO thread could start; never a mock.
    Failed { endpoint: String, error: String },
}

struct QuotaEdit {
    name: String,
    tokens: i64,
    reqs: i64,
}

struct KeyCreate {
    name: String,
    models: String,
    tokens_per_day: i64,
    requests_per_day: i64,
    no_log: bool,
}

/// Inline editor for an existing provider. Keys are never sent: the gateway
/// keeps the stored key set when `api_keys` is empty (see router upsert).
#[derive(Clone)]
struct ProviderEdit {
    name: String,
    base_url: String,
    models: String,
    transport: String,
    proxy: String,
    timeout_s: u64,
    auth_mode: String,
    user_agent: String,
    responses_api: bool,
    responses_models: String,
    sync_prune: bool,
    confirm_delete: bool,
}

fn provider_edit_form(provider: &ProviderView) -> ProviderEdit {
    ProviderEdit {
        name: provider.name.clone(),
        base_url: provider.base_url.clone(),
        models: provider.models.join(", "),
        transport: if provider.egress.starts_with("gate") {
            "gate".to_owned()
        } else {
            "direct".to_owned()
        },
        proxy: String::new(),
        timeout_s: provider.timeout_s,
        auth_mode: provider.auth_mode.clone(),
        user_agent: provider.user_agent.clone(),
        responses_api: provider.responses_api,
        responses_models: provider.responses_models.join(", "),
        sync_prune: false,
        confirm_delete: false,
    }
}

/// Prompt/model selection for the Playground tab. The last test result is
/// reused from `model_test_result`, which provider detail paints under the row.
#[derive(Clone, Debug, Default, PartialEq)]
struct PlaygroundState {
    provider: String,
    model: String,
    models: Vec<String>,
    prompt: String,
    max_tokens: u32,
    last_prompt: String,
    initialized: bool,
}

/// Last live model test for the provider-detail screen.
#[derive(Clone, Debug, Default, PartialEq)]
struct ModelTestOutcome {
    provider: String,
    model: String,
    ok: bool,
    status: u16,
    ms: u64,
    preview: String,
    error: String,
}

/// Add-provider form. Validation is local and explicit; the backend result is
/// always shown, including a partial/unsupported answer.
#[derive(Clone)]
struct ProviderAdd {
    name: String,
    base_url: String,
    models: String,
    api_keys: String,
    transport: String,
    proxy: String,
    error: Option<String>,
}

impl ProviderAdd {
    fn empty() -> Self {
        Self {
            name: String::new(),
            base_url: String::new(),
            models: String::new(),
            api_keys: String::new(),
            transport: "direct".to_owned(),
            proxy: String::new(),
            error: None,
        }
    }

    fn validate(&self) -> Result<(), String> {
        if self.name.trim().is_empty() {
            return Err("provider name is required".to_owned());
        }
        if self.name.chars().any(|c| c.is_whitespace()) {
            return Err("provider name must not contain spaces".to_owned());
        }
        let base = self.base_url.trim();
        if base.is_empty() {
            return Err("base_url is required".to_owned());
        }
        if !(base.starts_with("http://") || base.starts_with("https://")) {
            return Err("base_url must start with http:// or https://".to_owned());
        }
        Ok(())
    }

    fn action(&self) -> Result<UiAction, String> {
        self.validate()?;
        Ok(UiAction::UpsertProvider {
            name: self.name.trim().to_owned(),
            base_url: self.base_url.trim().to_owned(),
            models: split_csv(&self.models),
            api_keys: parse_provider_keys(&self.api_keys),
            transport: self.transport.clone(),
            proxy: (!self.proxy.trim().is_empty()).then(|| self.proxy.trim().to_owned()),
            auth_mode: None,
            user_agent: None,
            headers: None,
            disabled_models: None,
            model_reasoning: None,
            timeout_s: None,
            responses_api: None,
            responses_models: None,
            key_swap: None,
            error_policy: None,
        })
    }
}

/// Bulk-add draft for the provider key pool. Scoped to one provider so the
/// text does not leak into another provider's screen.
#[derive(Clone, Default)]
struct ProviderKeysForm {
    provider: String,
    add_text: String,
    filter: String,
}

/// Split a comma-separated text field into trimmed, non-empty values.
fn split_csv(text: &str) -> Vec<String> {
    text.split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .collect()
}

struct SparkCache {
    requests: Vec<f32>,
    errors: Vec<f32>,
    pool_up: Vec<f32>,
}

impl SparkCache {
    fn new() -> Self {
        Self {
            requests: Vec::new(),
            errors: Vec::new(),
            pool_up: Vec::new(),
        }
    }

    fn fill(&mut self, series: &[crate::model::SeriesPoint]) {
        self.requests.clear();
        self.errors.clear();
        self.pool_up.clear();
        self.requests.reserve(series.len());
        self.errors.reserve(series.len());
        self.pool_up.reserve(series.len());
        for p in series {
            self.requests.push(p.requests as f32);
            self.errors.push(p.errors as f32);
            self.pool_up.push(p.pool_up as f32);
        }
    }
}

struct LogsState {
    query: String,
    level: LevelFilter,
    follow: bool,
    filtered: Vec<usize>,
    dirty: bool,
}

impl LogsState {
    fn new() -> Self {
        Self {
            query: String::new(),
            level: LevelFilter::All,
            follow: false,
            filtered: Vec::new(),
            dirty: true,
        }
    }

    fn refill(&mut self, logs: &[LogEntry]) {
        let needle = self.query.trim().to_ascii_lowercase();
        self.filtered.clear();
        self.filtered.reserve(logs.len());
        for (i, entry) in logs.iter().enumerate() {
            if !self.level.matches(entry.level) {
                continue;
            }
            if !needle.is_empty()
                && !entry.message.to_ascii_lowercase().contains(&needle)
                && !entry.target.to_ascii_lowercase().contains(&needle)
            {
                continue;
            }
            self.filtered.push(i);
        }
        self.dirty = false;
    }
}

#[allow(clippy::large_enum_variant)]
enum Task {
    Snapshot,
    Action(UiAction),
    GatewayProbe {
        base: String,
        token: String,
        model: String,
    },
}

enum TaskDone {
    Snapshot(Result<Box<PanelSnapshot>, ApiError>),
    Action(Box<(UiAction, Result<ActionResult, ApiError>)>),
    GatewayProbe(Result<GatewayProbe, String>),
}

pub struct PanelApp {
    backend: Backend,
    token_configured: bool,
    snap: Option<PanelSnapshot>,
    events: Option<EventStream>,
    screen: Screen,
    /// When the visible screen last changed; drives the graphite reveal.
    screen_started: Instant,
    selected_provider: Option<String>,
    prefs: UiPrefs,
    palette: Palette,
    error: Option<String>,
    status: Option<StatusMsg>,
    /// Last completed UI action, kept so a headless acceptance run can report
    /// the backend answer next to the screen it came from.
    last_result: Option<(String, ActionResult)>,
    completed_actions: u64,
    last_refresh: Instant,
    auto_refresh: bool,
    logs: LogsState,
    spark: SparkCache,
    task_tx: Sender<TaskDone>,
    task_rx: Receiver<TaskDone>,
    busy: Option<&'static str>,
    conn: Option<ConnectionState>,
    conn_attempt: u32,
    conn_retry_s: u64,
    conn_detail: String,
    last_snapshot_at: Option<Instant>,
    last_event_at: Option<Instant>,
    status_view: Option<UiStatus>,
    last_usage: Option<UsageEvent>,
    /// Per-model daily rows for the home sparklines, captured from the
    /// dedicated 90-day analytics answer so the Usage tab's window switch
    /// cannot blank the home page.
    home_model_days: Vec<crate::model::UsageDayModel>,
    home_model_days_at: Option<Instant>,
    quota_edit: Option<QuotaEdit>,
    key_create: Option<KeyCreate>,
    provider_edit: Option<ProviderEdit>,
    provider_add: Option<ProviderAdd>,
    provider_q: String,
    provider_filter: ProviderFilter,
    provider_tab: ProviderTab,
    provider_model_sort: ProviderModelSort,
    provider_model_q: String,
    provider_keys_form: Option<ProviderKeysForm>,

    model_test_result: Option<ModelTestOutcome>,
    playground: PlaygroundState,
    journal: JournalState,
    usage: UsageState,
    config: ConfigState,
    combos: CombosState,
    bypass: BypassUi,
    last_probe: Option<GatewayProbe>,
    probe_busy: bool,
    pending_clipboard: Option<String>,
    model_sync_message: Option<(String, String, bool)>,
    created_secret: Option<(String, String)>,
    tray: Option<crate::tray::Tray>,
    quitting: bool,
    gui_mode: bool,
    stack_script: Option<String>,
    autostart_status: Option<AutostartStatus>,
    autostart_checked: bool,
    autostart_error: Option<String>,
    revoke_armed: Option<String>,
}

impl PanelApp {
    /// Build a mock/local app. The initial snapshot is loaded synchronously
    /// because this path never touches the network (tests and `--mock`).
    pub fn with_api(api: Arc<dyn UiApi>) -> Self {
        let mode = api.mode();
        let token_configured = api.token_configured();
        let endpoint = api.endpoint();
        let mut app = Self::empty(Backend::Local(api), token_configured, endpoint);
        app.auto_refresh = false;
        match app.local_api().expect("local api").snapshot() {
            Ok(snap) => app.apply_snapshot(snap),
            Err(err) => app.error = Some(err.message),
        }
        if let Some(api) = app.local_api() {
            match api.events(None) {
                Ok(stream) => app.events = Some(stream),
                Err(err) => {
                    if app.error.is_none() {
                        app.error = Some(format!("events: {}", err.message));
                    }
                }
            }
        }
        if mode == ApiMode::Mock {
            app.status = Some(StatusMsg {
                text: "deterministic mock data (--mock only)".to_owned(),
                ok: true,
            });
        }
        app
    }

    /// Production constructor: the UI API runs on a tokio background thread.
    /// There is no mock fallback if the endpoint or token is wrong.
    pub fn live(base: impl Into<String>, token: impl Into<String>) -> Self {
        let base = base.into();
        let token = token.into();
        let token_configured = !token.is_empty();
        let mut app = Self::empty(
            Backend::Failed {
                endpoint: base.clone(),
                error: "starting UI API session".to_owned(),
            },
            token_configured,
            base.clone(),
        );
        match RemoteSession::spawn(base.clone(), token, app.prefs.refresh_s) {
            Ok(session) => {
                app.backend = Backend::Remote(session);
                app.conn = Some(ConnectionState::Connecting);
                app.auto_refresh = true;
            }
            Err(err) => {
                app.error = Some(err.clone());
                app.conn = Some(ConnectionState::Stopped);
                app.backend = Backend::Failed {
                    endpoint: base,
                    error: err,
                };
            }
        }
        app
    }

    fn empty(backend: Backend, token_configured: bool, endpoint: String) -> Self {
        let (task_tx, task_rx) = channel::<TaskDone>();
        let _ = endpoint;
        Self {
            backend,
            token_configured,
            snap: None,
            events: None,
            screen: Screen::Home,
            screen_started: Instant::now(),
            selected_provider: None,
            prefs: UiPrefs::default(),
            palette: PALETTE,
            error: None,
            status: None,
            last_result: None,
            completed_actions: 0,
            last_refresh: Instant::now(),
            auto_refresh: false,
            logs: LogsState::new(),
            spark: SparkCache::new(),
            task_tx,
            task_rx,
            busy: None,
            conn: None,
            conn_attempt: 0,
            conn_retry_s: 0,
            conn_detail: String::new(),
            last_snapshot_at: None,
            last_event_at: None,
            status_view: None,
            last_usage: None,
            home_model_days: Vec::new(),
            home_model_days_at: None,
            quota_edit: None,
            key_create: None,
            provider_edit: None,
            provider_add: None,
            provider_q: String::new(),
            provider_filter: ProviderFilter::All,
            provider_tab: ProviderTab::Summary,
            provider_model_sort: ProviderModelSort::EnabledFirst,
            provider_model_q: String::new(),
            provider_keys_form: None,

            model_test_result: None,
            playground: PlaygroundState::default(),
            journal: JournalState::new(),
            usage: UsageState::default(),
            config: ConfigState::new(),
            combos: CombosState::default(),
            bypass: BypassUi::new(),
            last_probe: None,
            probe_busy: false,
            pending_clipboard: None,
            model_sync_message: None,
            created_secret: None,
            tray: None,
            quitting: false,
            gui_mode: false,
            stack_script: None,
            autostart_status: None,
            autostart_checked: false,
            autostart_error: None,
            revoke_armed: None,
        }
    }

    /// Deterministic mock-backed shell for `panel --mock`, tests and screenshots.
    pub fn demo() -> Self {
        let api = DemoApi::new(7);
        let egress = api.snapshot().map(|snap| snap.egress).unwrap_or_default();
        let mut app = Self::with_api(Arc::new(api));
        app.journal.egress = egress;
        app.journal.egress_loaded = true;
        app
    }

    /// Launcher used by the Settings autostart toggle. The start script passes
    /// its own repo path, so a moved install never edits an unrelated entry.
    pub fn set_stack_script(&mut self, script: Option<String>) {
        self.stack_script = script.filter(|s| !s.trim().is_empty());
        self.autostart_checked = false;
        self.autostart_status = None;
        self.autostart_error = None;
    }

    /// Attach the native tray (Windows). Headless and non-Windows builds skip
    /// this; a missing tray must not disable the panel.
    pub fn attach_tray(&mut self, tray: Option<crate::tray::Tray>) {
        self.tray = tray;
    }

    /// Mark the app as running in a native window and install the egui wake
    /// for the live session plus the console signal watcher.
    pub(crate) fn enable_gui_mode(&mut self, ctx: &egui::Context) {
        self.gui_mode = true;
        self.install_remote_wake(ctx);
        install_gui_shutdown(ctx);
    }

    fn install_remote_wake(&self, ctx: &egui::Context) {
        if let Backend::Remote(session) = &self.backend {
            if !session.has_wake() {
                let ctx = ctx.clone();
                session.set_wake(Arc::new(move || ctx.request_repaint()));
            }
        }
    }

    /// Close the native viewport when the process/backend asks to stop, so the
    /// GUI never keeps running against a dead backend. Headless runs leave
    /// `gui_mode` false and are unaffected.
    fn poll_shutdown(&mut self, ctx: &egui::Context) {
        if !self.gui_mode {
            return;
        }
        let backend_ended = match &self.backend {
            Backend::Remote(session) => {
                session.is_finalized() || self.conn == Some(ConnectionState::Stopped)
            }
            _ => false,
        };
        if shutdown_requested() || backend_ended {
            self.quitting = true;
            self.tray = None;
            ctx.send_viewport_cmd(egui::ViewportCommand::Close);
        }
    }

    fn poll_tray(&mut self, ctx: &egui::Context) {
        if self.tray.is_none() {
            return;
        }
        // Standalone `wpanel`-style hosts may have created the tray before an
        // egui context existed; keep the shared wake pointed at this window.
        crate::tray::set_wake(ctx);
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
            self.run_gateway_test();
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

    fn autostart_status(&mut self) -> AutostartStatus {
        if !self.autostart_checked {
            self.autostart_checked = true;
            self.autostart_status = Some(autostart::status(self.stack_script.as_deref()));
        }
        self.autostart_status.clone().unwrap_or_default()
    }

    fn local_api(&self) -> Option<Arc<dyn UiApi>> {
        match &self.backend {
            Backend::Local(api) => Some(Arc::clone(api)),
            _ => None,
        }
    }

    pub fn snapshot(&self) -> Option<&PanelSnapshot> {
        self.snap.as_ref()
    }

    pub fn prefs(&self) -> &UiPrefs {
        &self.prefs
    }

    pub fn prefs_mut(&mut self) -> &mut UiPrefs {
        &mut self.prefs
    }

    pub fn screen(&self) -> Screen {
        self.screen
    }

    pub fn set_screen(&mut self, screen: Screen) {
        if self.screen != screen {
            self.screen_started = Instant::now();
        }
        self.screen = screen;
    }

    /// Cubic ease-out for the 240 ms graphite reveal on a screen change.
    fn screen_reveal(&self) -> f32 {
        let t = (self.screen_started.elapsed().as_secs_f32() / 0.24).clamp(0.0, 1.0);
        1.0 - (1.0 - t).powi(3)
    }

    /// Open the provider detail screen; used by the headless screenshot/evidence
    /// tour and by callers that deep-link from a provider name.
    pub fn open_provider(&mut self, name: impl Into<String>) {
        self.selected_provider = Some(name.into());
        self.provider_tab = ProviderTab::Summary;
        self.provider_model_sort = ProviderModelSort::EnabledFirst;
        self.provider_model_q.clear();
        self.screen = Screen::ProviderDetail;
        self.screen_started = Instant::now();
    }

    /// Deep-link to one provider tab for evidence screenshots and QA.
    /// Returns false on an unknown tab name.
    pub fn select_provider_tab(&mut self, tab: &str) -> bool {
        self.provider_tab = match tab.trim().to_ascii_lowercase().as_str() {
            "summary" | "overview" => ProviderTab::Summary,
            "keys" => ProviderTab::Keys,
            "models" => ProviderTab::Models,
            "connection" | "link" => ProviderTab::Connection,
            _ => return false,
        };
        true
    }

    /// Open or close the manual bypass card on Providers for headless checks.
    pub fn set_bypass_open(&mut self, open: bool) {
        self.bypass.open = open;
    }

    /// Show one journal branch (daemon/request/egress) for an evidence pass.
    pub fn show_logs_branch(&mut self, branch: crate::journal::LogsBranch) {
        if self.screen != Screen::Logs {
            self.screen_started = Instant::now();
        }
        self.screen = Screen::Logs;
        self.journal.branch = branch;
    }

    /// Select the 90- or 365-day usage window before rendering the tab.
    pub fn select_usage_days(&mut self, days: u32) {
        self.usage.select_days(days);
    }

    pub fn mode(&self) -> ApiMode {
        match &self.backend {
            Backend::Local(api) => api.mode(),
            Backend::Remote(session) => session.mode(),
            Backend::Failed { .. } => ApiMode::Live,
        }
    }

    pub fn endpoint(&self) -> String {
        match &self.backend {
            Backend::Local(api) => api.endpoint(),
            Backend::Remote(session) => session.endpoint(),
            Backend::Failed { endpoint, .. } => endpoint.clone(),
        }
    }

    pub fn token_configured(&self) -> bool {
        self.token_configured
    }

    pub fn connection(&self) -> Option<ConnectionState> {
        self.conn
    }

    /// Drain background snapshot/action tasks, SSE events and remote messages
    /// without drawing a frame. Used by headless callers and tests.
    pub fn poll_background(&mut self) {
        self.poll_tasks();
        self.poll_events();
        self.drain_remote();
    }

    pub fn last_error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    /// True while a snapshot or action task owns the panel's single busy slot.
    pub fn action_in_flight(&self) -> bool {
        self.busy.is_some()
    }

    /// Last completed action: the wire action name and the typed result.
    pub fn last_result(&self) -> Option<(&str, &ActionResult)> {
        self.last_result
            .as_ref()
            .map(|(name, result)| (name.as_str(), result))
    }

    /// Monotonic count of completed UI actions; a caller can wait for it to
    /// advance instead of matching action names.
    pub fn completed_actions(&self) -> u64 {
        self.completed_actions
    }

    /// One-line status of the last action, as rendered in the top bar.
    pub fn last_status(&self) -> Option<(&str, bool)> {
        self.status
            .as_ref()
            .map(|status| (status.text.as_str(), status.ok))
    }

    pub fn snapshot_age(&self) -> Option<Duration> {
        self.last_snapshot_at.map(|at| at.elapsed())
    }

    /// Configure style once per egui context (eframe, kittest or headless).
    pub fn configure(&mut self, ctx: &egui::Context) {
        // A fresh egui::Context (headless evidence tour, kittest) starts with
        // default fonts/styles. A plain `configured` bool on the app skipped
        // them for every context after the first, so screens 2+ rendered
        // unthemed. Mark the context itself instead.
        let marker = egui::Id::unique("rr-ui-theme-applied");
        if ctx.data(|data| data.get_temp::<bool>(marker)).is_none() {
            theme::apply(ctx);
            // egui's default line-scroll step is 40 px; a single wheel notch
            // crawled on the dense provider grid. 180 px moves a card row or
            // a few table rows per notch without jumping a whole viewport.
            ctx.options_mut(|options| {
                options.input_options.line_scroll_speed = 180.0;
            });
            ctx.data_mut(|data| data.insert_temp(marker, true));
        }
    }

    fn apply_snapshot(&mut self, snap: PanelSnapshot) {
        self.spark.fill(&snap.series);
        self.config.sync_from_snapshot(&snap.config_yaml);
        self.journal
            .sync_snapshot(&snap.requests, snap.requests_total);
        self.bypass.adopt(
            &snap.bypass,
            snap.providers
                .iter()
                .flat_map(|provider| provider.model_ids())
                .next()
                .as_deref()
                .unwrap_or(""),
        );
        self.snap = Some(snap);
        self.logs.dirty = true;
        self.error = None;
        self.last_refresh = Instant::now();
        self.last_snapshot_at = Some(Instant::now());
    }

    fn refresh_snapshot_sync(&mut self) {
        let Some(api) = self.local_api() else {
            return;
        };
        match api.snapshot() {
            Ok(snap) => self.apply_snapshot(snap),
            Err(err) => {
                self.error = Some(err.message);
                self.last_refresh = Instant::now();
            }
        }
    }

    fn spawn(&mut self, task: Task) {
        if self.busy.is_some() {
            return;
        }
        let label: &'static str = match &task {
            Task::Snapshot => "snapshot",
            Task::Action(a) => a.name(),
            Task::GatewayProbe { .. } => "gateway test",
        };
        let api = match &task {
            Task::GatewayProbe { .. } => None,
            _ => match self.local_api() {
                Some(api) => Some(api),
                None => {
                    self.busy = None;
                    return;
                }
            },
        };
        let tx = self.task_tx.clone();
        self.busy = Some(label);
        let spawned = thread::Builder::new()
            .name("rr-ui-task".into())
            .spawn(move || {
                let done = match task {
                    Task::Snapshot => match api {
                        Some(api) => TaskDone::Snapshot(api.snapshot().map(Box::new)),
                        None => return,
                    },
                    Task::Action(action) => match api {
                        Some(api) => {
                            let result = api.action(&action);
                            TaskDone::Action(Box::new((action, result)))
                        }
                        None => return,
                    },
                    Task::GatewayProbe { base, token, model } => {
                        TaskDone::GatewayProbe(probe_gateway(&base, &token, &model))
                    }
                };
                let _ = tx.send(done);
            });
        if let Err(err) = spawned {
            self.busy = None;
            self.error = Some(format!("task spawn failed: {err}"));
        }
    }

    pub fn request_refresh(&mut self) {
        if let Backend::Remote(session) = &self.backend {
            if session.request_refresh() {
                self.busy = Some("snapshot");
            } else {
                self.error = Some("UI API session stopped".to_owned());
            }
            return;
        }
        self.spawn(Task::Snapshot);
    }

    pub fn dispatch_action(&mut self, action: UiAction) {
        if action.name().starts_with("bypass_") {
            self.bypass.error = None;
            self.bypass.notice = None;
        }
        if let Backend::Remote(session) = &self.backend {
            if session.dispatch(action.clone()) {
                self.busy = Some(action.name());
            } else {
                self.error = Some("UI API session stopped".to_owned());
            }
            return;
        }
        if let Backend::Failed { error, .. } = &self.backend {
            self.error = Some(error.clone());
            return;
        }
        if let Some(api) = self.local_api() {
            let result = api.action(&action);
            match result {
                Ok(res) => {
                    let ok = res.ok;
                    self.finish_action(&action, res);
                    if ok {
                        self.refresh_snapshot_sync();
                    }
                }
                Err(err) => {
                    self.status = Some(StatusMsg {
                        text: format!("{}: {}", action.name(), err.message),
                        ok: false,
                    });
                    self.note_bypass_transport_error(&action, &err.message);
                    self.error = Some(err.message);
                }
            }
            return;
        }
        self.spawn(Task::Action(action));
    }

    fn poll_tasks(&mut self) {
        while let Ok(done) = self.task_rx.try_recv() {
            self.busy = None;
            match done {
                TaskDone::Snapshot(Ok(snap)) => self.apply_snapshot(*snap),
                TaskDone::Snapshot(Err(err)) => {
                    self.error = Some(format!("snapshot: {}", err.message));
                    self.last_refresh = Instant::now();
                }
                TaskDone::Action(payload) => {
                    let (action, result) = *payload;
                    match result {
                        Ok(res) => {
                            let ok = res.ok;
                            self.finish_action(&action, res);
                            if ok {
                                self.refresh_snapshot_sync();
                            }
                        }
                        Err(err) => {
                            self.status = Some(StatusMsg {
                                text: format!("{}: {}", action.name(), err.message),
                                ok: false,
                            });
                            self.note_bypass_transport_error(&action, &err.message);
                            self.error = Some(err.message);
                        }
                    }
                }
                TaskDone::GatewayProbe(result) => {
                    self.probe_busy = false;
                    match result {
                        Ok(probe) => {
                            let summary = probe.summary();
                            self.status = Some(StatusMsg {
                                text: summary,
                                ok: probe.ok,
                            });
                            self.last_probe = Some(probe);
                        }
                        Err(err) => {
                            self.status = Some(StatusMsg {
                                text: format!("gateway probe: {err}"),
                                ok: false,
                            });
                            self.last_probe = Some(GatewayProbe {
                                ok: false,
                                error: err,
                                ..GatewayProbe::default()
                            });
                        }
                    }
                }
            }
        }
    }

    fn poll_events(&mut self) {
        let mut pending = Vec::new();
        if let Some(stream) = &mut self.events {
            while let Some(frame) = stream.try_next() {
                pending.push(frame.event);
            }
        }
        for event in pending {
            self.apply_event(event);
        }
    }

    fn poll_remote(&mut self, ctx: &egui::Context) {
        self.install_remote_wake(ctx);
        let had_messages = self.drain_remote();
        if had_messages {
            ctx.request_repaint();
        }
    }

    /// Drain queued `LiveMsg` frames; returns true when anything arrived.
    fn drain_remote(&mut self) -> bool {
        let mut pending = Vec::new();
        if let Backend::Remote(session) = &self.backend {
            while let Some(message) = session.try_recv() {
                pending.push(message);
            }
        }
        if pending.is_empty() {
            return false;
        }
        for message in pending {
            match message {
                LiveMsg::Snapshot(snapshot) => {
                    if self.busy == Some("snapshot") {
                        self.busy = None;
                    }
                    self.apply_snapshot(snapshot);
                }
                LiveMsg::Event(frame) => {
                    self.last_event_at = Some(Instant::now());
                    self.apply_event(frame.event);
                }
                LiveMsg::ActionDone(action, Ok(result)) => {
                    self.busy = None;
                    self.finish_action(&action, result);
                }
                LiveMsg::ActionDone(action, Err(err)) => {
                    self.busy = None;
                    self.status = Some(StatusMsg {
                        text: format!("{}: {}", action.name(), err.message),
                        ok: false,
                    });
                    self.note_bypass_transport_error(&action, &err.message);
                    self.error = Some(err.message);
                }
                LiveMsg::SnapshotError(message) => {
                    if self.busy == Some("snapshot") {
                        self.busy = None;
                    }
                    if message.contains("HTTP 401") {
                        self.conn = Some(ConnectionState::Unauthorized);
                    }
                    self.error = Some(format!("snapshot: {message}"));
                }
                LiveMsg::Connection {
                    state,
                    attempt,
                    retry_in_s,
                    detail,
                } => {
                    self.conn = Some(state);
                    self.conn_attempt = attempt;
                    self.conn_retry_s = retry_in_s;
                    self.conn_detail = detail;
                    if state == ConnectionState::Connected {
                        self.conn_detail.clear();
                    }
                }
            }
        }
        true
    }

    fn capture_secret(&mut self, result: &ActionResult) {
        if !result.secret.is_empty() {
            self.created_secret = Some((result.key_id.clone(), result.secret.clone()));
        }
    }

    /// Keep a bypass transport failure visible on the Bypass card itself.
    fn note_bypass_transport_error(&mut self, action: &UiAction, message: &str) {
        if action.name().starts_with("bypass_") {
            self.bypass.error = Some(message.to_owned());
            self.bypass.notice = None;
        }
    }

    /// Single fan-in for local, task-thread and remote action completions:
    /// status, secret, typed `data`, and screen-specific state transitions.
    fn finish_action(&mut self, action: &UiAction, result: ActionResult) {
        self.status = Some(self.action_status(action.name(), &result));
        self.last_result = Some((action.name().to_owned(), result.clone()));
        self.completed_actions = self.completed_actions.saturating_add(1);
        self.capture_secret(&result);
        if result.ok {
            self.capture_action_data(action, &result);
            match action {
                UiAction::SaveConfig { .. } => {
                    self.config.saved();
                    self.config.notice = Some("config applied".to_owned());
                }
                UiAction::ReloadConfig => {
                    self.config.dirty = false;
                    self.config.synced = false;
                    self.config.confirm_reload = false;
                    self.config.notice = Some("config reloaded".to_owned());
                }
                UiAction::UpsertProvider { .. } => {
                    self.provider_add = None;
                    self.provider_edit = None;
                }
                UiAction::ClearLogs { kind } => {
                    self.journal.confirm_clear = false;
                    if kind == "request" {
                        self.journal.rows.clear();
                        self.journal.total = 0;
                        self.journal.notice = Some("request journal cleared".to_owned());
                    }
                }
                UiAction::ComboSave { .. } => {
                    self.combos.draft = None;
                    self.combos.draft_errors.clear();
                    self.combos.loaded = false;
                }
                UiAction::ComboDelete { id } => {
                    self.combos.confirm_delete = None;
                    self.combos.items.retain(|combo| &combo.id != id);
                }
                UiAction::BypassRun { .. } => {
                    self.bypass.requested_state = false;
                    self.bypass.error = None;
                    self.bypass.notice = Some(result.message.clone());
                }
                UiAction::BypassReset => {
                    self.bypass.requested_state = false;
                    self.bypass.apply_id.clear();
                    self.bypass.error = None;
                    self.bypass.notice = Some(result.message.clone());
                }
                UiAction::BypassCatalog | UiAction::BypassState | UiAction::BypassApply { .. } => {
                    self.bypass.error = None;
                    self.bypass.notice = Some(result.message.clone());
                }
                _ => {}
            }
        } else {
            match action {
                UiAction::SaveConfig { .. } => {
                    self.config.save_failed(result.message.clone());
                }
                UiAction::ConfigGet => {
                    self.config.error = Some(result.message.clone());
                }
                UiAction::QueryRequests { .. } => {
                    self.journal.loading = false;
                    self.journal.error = Some(result.message.clone());
                }
                UiAction::QueryEgress { .. } => {
                    self.journal.loading = false;
                    self.journal.egress_error = Some(result.message.clone());
                }
                UiAction::RequestDetail { .. } => {
                    self.journal.detail_error = Some(result.message.clone());
                }
                UiAction::ExportLogs { .. } => {
                    self.journal.export_notice = Some(result.message.clone());
                }
                UiAction::ComboList | UiAction::ComboSave { .. } | UiAction::ComboTest { .. } => {
                    self.combos.loading = false;
                    self.combos.error = Some(result.message.clone());
                }
                UiAction::UsageAnalytics { .. } | UiAction::DailyUsage { .. } => {
                    self.usage.loading = false;
                    self.usage.error = Some(result.message.clone());
                }
                UiAction::BypassCatalog
                | UiAction::BypassState
                | UiAction::BypassRun { .. }
                | UiAction::BypassApply { .. }
                | UiAction::BypassReset => {
                    self.bypass.error = Some(result.message.clone());
                    self.bypass.notice = None;
                }
                _ => {}
            }
        }
    }

    fn capture_action_data(&mut self, action: &UiAction, result: &ActionResult) {
        let Some(data) = &result.data else {
            return;
        };
        match action {
            UiAction::QueryRequests { .. } => self.journal.apply_page(data),
            UiAction::RequestDetail { .. } => match parse_detail(data) {
                Ok(detail) => {
                    self.journal.detail = Some(detail);
                    self.journal.detail_error = None;
                }
                Err(err) => self.journal.detail_error = Some(err),
            },
            UiAction::ExportLogs { .. } => {
                let export = parse_export(data);
                if !export.content.is_empty() {
                    self.pending_clipboard = Some(export.content.clone());
                }
                let location = if export.path.is_empty() {
                    "copied to clipboard".to_owned()
                } else {
                    format!("file {} · copied to clipboard", export.path)
                };
                self.journal.export_notice = Some(if export.content.is_empty() {
                    location
                } else {
                    format!(
                        "{location} · {} rows · {} bytes",
                        export.count,
                        export.content.len()
                    )
                });
            }
            UiAction::QueryEgress { .. } => self.journal.apply_egress(data),
            UiAction::ConfigGet => {
                if let Some(yaml) = data.get("config").and_then(|value| value.as_str()) {
                    self.config.text = yaml.to_owned();
                    self.config.synced = true;
                    self.config.dirty = false;
                    self.config.error = None;
                    self.config.notice = Some("config loaded from daemon".to_owned());
                } else {
                    self.config.error = Some("config_get returned no config".to_owned());
                }
            }
            UiAction::UsageAnalytics { days } => {
                if *days == 90 {
                    if let Ok(rows) = serde_json::from_value::<Vec<crate::model::UsageDayModel>>(
                        data.get("per_day_model").cloned().unwrap_or_default(),
                    ) {
                        self.home_model_days = rows;
                    }
                }
                self.usage.loading = false;
                if let Err(err) = self.usage.apply_analytics(data) {
                    self.usage.error = Some(err);
                } else if self
                    .usage
                    .error
                    .as_ref()
                    .is_some_and(|e| e.contains("payload"))
                {
                    self.usage.error = None;
                }
            }
            UiAction::DailyUsage { .. } => {
                if let Err(err) = self.usage.apply_daily(data) {
                    self.usage.error = Some(err);
                }
            }
            UiAction::Healthcheck { .. } => {
                let rows = data
                    .get("health")
                    .cloned()
                    .or_else(|| data.get("rows").cloned())
                    .unwrap_or_else(|| data.clone());
                match serde_json::from_value::<Vec<HealthRow>>(rows) {
                    Ok(rows) => {
                        if let Some(snap) = &mut self.snap {
                            snap.health = rows;
                            if let Some(ts) = data.get("checked_at_ms").and_then(|v| v.as_i64()) {
                                snap.health_checked_at_ms = ts;
                            }
                        }
                    }
                    Err(err) => self.error = Some(format!("healthcheck data: {err}")),
                }
            }
            UiAction::ModelTest { .. } => {
                let outcome = ModelTestOutcome {
                    provider: data
                        .get("requested_provider")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                    model: data
                        .get("requested_model")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                    ok: result.ok,
                    status: data
                        .get("status")
                        .and_then(serde_json::Value::as_u64)
                        .unwrap_or(0) as u16,
                    ms: data
                        .get("ms")
                        .and_then(serde_json::Value::as_u64)
                        .unwrap_or(0),
                    preview: data
                        .get("content_preview")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                    error: data
                        .get("error")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                };
                self.model_test_result = Some(outcome);
            }
            UiAction::ComboList => self.combos.apply_list(data),
            UiAction::ComboSave { .. } => {
                self.combos.loaded = false;
                self.combos.notice = Some(result.message.clone());
            }
            UiAction::ComboTest { .. } => {
                self.combos.test_result = Some(crate::combos::ComboTestResult {
                    ok: result.ok,
                    message: result.message.clone(),
                    data: serde_json::to_string_pretty(data).unwrap_or_default(),
                });
            }
            UiAction::BypassCatalog => match parse_catalog(data) {
                Ok(catalog) => {
                    self.bypass.notice = Some(format!("{} catalog variants", catalog.len()));
                    if let Some(snap) = &mut self.snap {
                        snap.bypass.catalog = catalog;
                    }
                    self.bypass.requested_catalog = true;
                }
                Err(err) => self.bypass.error = Some(err),
            },
            UiAction::BypassState
            | UiAction::BypassRun { .. }
            | UiAction::BypassApply { .. }
            | UiAction::BypassReset => match parse_state(data) {
                Ok(state) => {
                    let fallback = self
                        .snap
                        .as_ref()
                        .and_then(|snap| {
                            snap.providers
                                .iter()
                                .flat_map(|provider| provider.model_ids())
                                .next()
                        })
                        .unwrap_or_default();
                    self.bypass.adopt(&state, &fallback);
                    if let Some(snap) = &mut self.snap {
                        snap.bypass = state;
                    }
                }
                Err(err) => self.bypass.error = Some(err),
            },
            _ => {}
        }
    }

    fn run_gateway_test(&mut self) {
        if self.probe_busy {
            return;
        }
        let Some(snap) = self.snap.as_ref() else {
            self.status = Some(StatusMsg {
                text: "gateway test: no snapshot yet".to_owned(),
                ok: false,
            });
            return;
        };
        let base = snap.settings.gateway_addr.clone();
        let model = snap
            .providers
            .iter()
            .flat_map(|provider| provider.model_ids())
            .next()
            .unwrap_or_default();
        if base.is_empty() {
            self.status = Some(StatusMsg {
                text: "gateway test: settings.gateway_addr is empty".to_owned(),
                ok: false,
            });
            return;
        }
        if model.is_empty() {
            self.status = Some(StatusMsg {
                text: "gateway test: no enabled model in snapshot".to_owned(),
                ok: false,
            });
            return;
        }
        self.probe_busy = true;
        self.spawn(Task::GatewayProbe {
            base,
            token: String::new(),
            model,
        });
    }

    fn action_status(&self, action_name: &str, result: &ActionResult) -> StatusMsg {
        let mut text = if result.ok {
            result.message.clone()
        } else if result.is_unsupported() {
            format!("UNSUPPORTED {action_name}: {}", result.message)
        } else {
            format!("FAILED {action_name}: {}", result.message)
        };
        let supported = result.supported_text();
        if !supported.is_empty() {
            text.push_str(" · ");
            text.push_str(&supported);
        }
        StatusMsg {
            text,
            ok: result.ok,
        }
    }

    fn apply_event(&mut self, event: UiEvent) {
        match event {
            UiEvent::Snapshot(snap) => self.apply_snapshot(snap),
            UiEvent::Gateway(stats) => {
                if let Some(snap) = &mut self.snap {
                    snap.gateway = stats;
                }
            }
            UiEvent::Pool(pool) => {
                if let Some(snap) = &mut self.snap {
                    snap.pool = pool;
                }
            }
            UiEvent::Provider(provider) => {
                if let Some(snap) = &mut self.snap {
                    if let Some(row) = snap.providers.iter_mut().find(|p| p.name == provider.name) {
                        *row = provider;
                    } else {
                        snap.providers.push(provider);
                    }
                }
            }
            UiEvent::Request(row) => {
                if let Some(snap) = &mut self.snap {
                    snap.requests.push(row);
                    if snap.requests.len() > 5_000 {
                        let cut = snap.requests.len() - 4_000;
                        snap.requests.drain(..cut);
                    }
                }
            }
            UiEvent::Log(entry) => {
                if let Some(snap) = &mut self.snap {
                    snap.logs.push(entry);
                    if snap.logs.len() > 50_000 {
                        let cut = snap.logs.len() - 40_000;
                        snap.logs.drain(..cut);
                    }
                    self.logs.dirty = true;
                }
            }
            UiEvent::Status(status) => {
                if let Some(snap) = &mut self.snap {
                    if !status.version.is_empty() {
                        let daemon = if status.daemon.is_empty() {
                            "arouter"
                        } else {
                            &status.daemon
                        };
                        snap.app_version = format!("{daemon} {}", status.version);
                    }
                    if let Some(pool) = &status.pool {
                        if pool.total > 0 {
                            snap.pool.up = pool.up;
                            snap.pool.total = pool.total;
                            snap.pool.unique_groups = pool.unique_groups;
                        }
                    }
                }
                self.status_view = Some(status);
            }
            UiEvent::Usage(usage) => {
                self.last_usage = Some(usage);
            }
            UiEvent::Gap(gap) => {
                self.status = Some(StatusMsg {
                    text: format!(
                        "event gap: dropped_before={} oldest={}",
                        gap.dropped_before, gap.oldest
                    ),
                    ok: false,
                });
                self.request_refresh();
            }
            UiEvent::Notice(notice) => {
                self.status = Some(StatusMsg {
                    text: notice.message,
                    ok: notice.level != LogLevel::Error,
                });
            }
        }
    }

    pub fn set_refresh_interval(&mut self, seconds: u64) {
        self.prefs.refresh_s = seconds.max(1);
        if let Backend::Remote(session) = &self.backend {
            session.set_interval(self.prefs.refresh_s);
        }
    }

    pub fn set_auto_refresh(&mut self, enabled: bool) {
        self.auto_refresh = enabled;
        if let Backend::Remote(session) = &self.backend {
            session.set_paused(!enabled);
        }
    }

    fn nav2(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let lang = self.prefs.lang;
        let mut target = self.screen;
        let app_version = self
            .snap
            .as_ref()
            .map(|snap| snap.app_version.clone())
            .unwrap_or_else(|| "demo".to_owned());
        let pool_footer = self
            .snap
            .as_ref()
            .map(|snap| (snap.pool.up, snap.pool.total));
        egui::Panel::left("nav")
            .exact_size(208.0)
            .resizable(false)
            .frame(Frame::new().fill(p.panel).inner_margin(Margin {
                left: 12,
                right: 12,
                top: 16,
                bottom: 10,
            }))
            .show(ui, |ui| {
                let full = ui.max_rect();
                let painter = ui.painter();
                painter.rect_filled(full, CornerRadius::ZERO, p.panel);
                painter.vline(
                    full.right() - 0.5,
                    full.y_range(),
                    Stroke::new(1.0, p.stroke),
                );
                ui.allocate_ui_with_layout(
                    Vec2::new(ui.available_width(), ui.available_height()),
                    Layout::top_down(Align::Min),
                    |ui| {
                        ui.add_space(8.0);
                        ui.horizontal(|ui| {
                            ui.add_space(8.0);
                            // Go brand block: a 37.3 px text column with the
                            // 28 px mark centred on it, then the nav gap tuned
                            // to keep the first tab at y=81.3.
                            let (mark, _) =
                                ui.allocate_exact_size(Vec2::new(28.0, 37.3), Sense::hover());
                            let logo = egui::Rect::from_min_size(
                                egui::pos2(mark.left(), mark.top() + 4.65),
                                Vec2::new(28.0, 28.0),
                            );
                            ui.painter()
                                .rect_filled(logo, CornerRadius::same(9), p.accent);
                            ui.painter()
                                .rect_filled(logo.shrink(8.0), CornerRadius::same(4), p.bg);
                            ui.painter().rect_stroke(
                                logo.shrink(3.0),
                                CornerRadius::same(7),
                                Stroke::new(
                                    1.0,
                                    Color32::from_rgba_unmultiplied(255, 255, 255, 14),
                                ),
                                StrokeKind::Inside,
                            );
                            ui.add_space(8.0);
                            ui.vertical(|ui| {
                                ui.spacing_mut().item_spacing.y = 0.0;
                                ui.label(
                                    RichText::new("OmniGate")
                                        .font(crate::theme::bold_sans(15.0))
                                        .color(p.text),
                                );
                                ui.add_space(5.0);
                                ui.add(Label::new(crate::home::spaced_job(
                                    "AI-ROUTER",
                                    10.0,
                                    p.dim,
                                    2.0,
                                )));
                            });
                        });
                        // Match the original rail rhythm: the list needs a
                        // clear vertical break from the brand block instead of
                        // starting flush underneath it.
                        ui.add_space(16.7);
                        egui::Panel::bottom("nav-footer")
                            .show_separator_line(false)
                            .exact_size(78.0)
                            .frame(Frame::new().fill(p.panel).inner_margin(Margin {
                                left: 0,
                                right: 0,
                                top: 0,
                                bottom: 0,
                            }))
                            .show(ui, |ui| {
                                ui.with_layout(Layout::bottom_up(Align::Min), |ui| {
                                    ui.add_space(2.0);
                                    let (rect, _) = ui.allocate_exact_size(
                                        Vec2::new(ui.available_width(), 58.0),
                                        Sense::hover(),
                                    );
                                    let painter = ui.painter().clone();
                                    painter.rect_filled(rect, CornerRadius::same(10), p.bg);
                                    painter.rect_stroke(
                                        rect,
                                        CornerRadius::same(10),
                                        Stroke::new(1.0, p.stroke.gamma_multiply(0.85)),
                                        StrokeKind::Inside,
                                    );
                                    let inner = rect.shrink2(Vec2::new(10.0, 8.0));
                                    let top_y = inner.top() + 6.0;
                                    if let Some((up, total)) = pool_footer {
                                        let color = if total == 0 || up == 0 {
                                            p.err
                                        } else if up != total {
                                            p.warn
                                        } else {
                                            p.ok
                                        };
                                        let dot = egui::pos2(inner.left() + 3.0, top_y);
                                        crate::home::pulse_dot(ui, dot, color);
                                        painter.text(
                                            egui::pos2(inner.left() + 13.0, top_y),
                                            egui::Align2::LEFT_CENTER,
                                            tr(lang, "пул", "pool").to_uppercase(),
                                            egui::FontId::monospace(9.0),
                                            p.faint,
                                        );
                                        // `up` can be active leases rather
                                        // than a subset of slots; never print
                                        // an impossible 250/128 fraction.
                                        let value = if up > total {
                                            format!(
                                                "{} сл. · {} зан.",
                                                total,
                                                compact_int(up as u64)
                                            )
                                        } else {
                                            format!("{up}/{total}")
                                        };
                                        painter.text(
                                            egui::pos2(inner.right(), top_y),
                                            egui::Align2::RIGHT_CENTER,
                                            value,
                                            egui::FontId::monospace(10.5),
                                            p.text,
                                        );
                                    } else {
                                        painter.text(
                                            egui::pos2(inner.left() + 13.0, top_y),
                                            egui::Align2::LEFT_CENTER,
                                            tr(lang, "пул n/a", "pool n/a"),
                                            egui::FontId::monospace(9.5),
                                            p.faint,
                                        );
                                    }
                                    painter.hline(
                                        inner.x_range(),
                                        inner.top() + 19.0,
                                        Stroke::new(1.0, p.stroke.gamma_multiply(0.35)),
                                    );
                                    let version = version_label(&app_version);
                                    painter.text(
                                        inner.left_bottom(),
                                        egui::Align2::LEFT_BOTTOM,
                                        format!(
                                            "{} · {}",
                                            version,
                                            if matches!(self.mode(), ApiMode::Live) {
                                                "live"
                                            } else {
                                                "demo"
                                            }
                                        ),
                                        egui::FontId::monospace(9.5),
                                        p.faint,
                                    );
                                });
                            });
                        egui::CentralPanel::default()
                            .frame(
                                Frame::new()
                                    .fill(p.panel)
                                    .inner_margin(Margin::symmetric(0, 0)),
                            )
                            .show(ui, |ui| {
                                ScrollArea::vertical()
                                    .id_salt("nav-scroll")
                                    .auto_shrink([false, false])
                                    .scroll_bar_visibility(
                                        egui::scroll_area::ScrollBarVisibility::VisibleWhenNeeded,
                                    )
                                    .show(ui, |ui| {
                                        // Rows carry their own 48 px height and
                                        // the loop adds a 1 px gap. Inheriting
                                        // the 7 px item spacing made eight rows
                                        // 440 px tall, which put a scrollbar on
                                        // the sidebar at 960x600 even though the
                                        // menu fits without scrolling.
                                        ui.spacing_mut().item_spacing.y = 0.0;
                                        for (screen, _idx, ru, en) in TABS {
                                            let label = tr(lang, ru, en).to_owned();
                                            let selected = self.screen == screen
                                                || (screen == Screen::Providers
                                                    && self.screen == Screen::ProviderDetail);
                                            if nav_row(ui, &p, &label, nav_icon(screen), selected)
                                                .clicked()
                                            {
                                                target = screen;
                                            }
                                            ui.add_space(1.0);
                                        }
                                    });
                            });
                    },
                );
            });
        self.set_screen(target);
    }

    #[allow(dead_code)]
    fn nav(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let lang = self.prefs.lang;
        let mode = self.mode();
        let mut target = self.screen;
        let app_version = self
            .snap
            .as_ref()
            .map(|snap| snap.app_version.clone())
            .unwrap_or_else(|| "demo".to_owned());
        let pool_footer = self
            .snap
            .as_ref()
            .map(|snap| (snap.pool.up, snap.pool.total));
        let endpoint = truncate_text(&self.endpoint(), 38);
        let snapshot_age = age_label_lang(self.snapshot_age(), lang);
        let auto_refresh = self.auto_refresh;
        let conn_label = self
            .conn
            .unwrap_or(ConnectionState::Connecting)
            .label()
            .to_owned();
        egui::Panel::left("nav")
            .exact_size(200.0)
            .resizable(false)
            .frame(
                Frame::new()
                    .fill(p.panel)
                    .stroke(Stroke::new(1.0, p.stroke))
                    .inner_margin(Margin::symmetric(12, 14)),
            )
            .show(ui, |ui| {
                ui.allocate_ui_with_layout(
                    Vec2::new(ui.available_width(), ui.available_height()),
                    Layout::top_down(Align::Min),
                    |ui| {
                        ui.horizontal(|ui| {
                            Frame::new()
                                .fill(p.accent)
                                .corner_radius(CORNER_SM)
                                .inner_margin(Margin::symmetric(8, 5))
                                .show(ui, |ui| {
                                    ui.label(
                                        RichText::new("R")
                                            .size(15.0)
                                            .strong()
                                            .color(Color32::WHITE),
                                    );
                                });
                            ui.add_space(2.0);
                            ui.vertical(|ui| {
                                ui.label(
                                    RichText::new("rust-router")
                                        .size(17.0)
                                        .strong()
                                        .color(p.text),
                                );
                                ui.label(
                                    RichText::new(tr(lang, "AI-ROUTER", "AI-ROUTER"))
                                        .size(8.5)
                                        .monospace()
                                        .color(p.faint),
                                );
                            });
                        });
                        ui.add_space(8.0);
                        egui::Panel::bottom("nav-footer")
                            .show_separator_line(false)
                            .exact_size(148.0)
                            .frame(
                                Frame::new()
                                    .fill(p.panel)
                                    .inner_margin(Margin::symmetric(0, 6)),
                            )
                            .show(ui, |ui| {
                                hline(ui, &p);
                                ui.add_space(5.0);
                                ui.label(
                                    RichText::new(format!("api {endpoint}"))
                                        .size(9.0)
                                        .monospace()
                                        .color(p.faint),
                                );
                                ui.add_space(5.0);
                                ui.horizontal(|ui| {
                                    dot(ui, if mode == ApiMode::Live { p.ok } else { p.warn }, 3.0);
                                    ui.label(
                                        RichText::new(mode_badge(mode, lang))
                                            .size(9.5)
                                            .monospace()
                                            .color(p.dim),
                                    );
                                    if mode == ApiMode::Live {
                                        ui.label(
                                            RichText::new(&conn_label)
                                                .size(9.0)
                                                .monospace()
                                                .color(p.faint),
                                        );
                                    }
                                    ui.label(
                                        RichText::new(format!("· {}", snapshot_age))
                                            .size(9.0)
                                            .monospace()
                                            .color(p.faint),
                                    );
                                });
                                ui.add_space(5.0);
                                ui.horizontal(|ui| {
                                    if let Some((up, total)) = pool_footer {
                                        let color = if up == total { p.ok } else { p.warn };
                                        dot(ui, color, 3.0);
                                        ui.label(
                                            RichText::new(format!(
                                                "{} {}/{}",
                                                tr(lang, "wpool", "wpool"),
                                                up,
                                                total
                                            ))
                                            .size(9.5)
                                            .monospace()
                                            .color(p.dim),
                                        );
                                    } else {
                                        dot(ui, p.faint, 3.0);
                                        ui.label(
                                            RichText::new(tr(lang, "пул n/a", "pool n/a"))
                                                .size(9.5)
                                                .monospace()
                                                .color(p.faint),
                                        );
                                    }
                                });
                                ui.add_space(5.0);
                                ui.horizontal(|ui| {
                                    if ui
                                        .add(
                                            Button::new(
                                                RichText::new(tr(lang, "Обновить", "Refresh"))
                                                    .size(9.0)
                                                    .monospace()
                                                    .color(p.dim),
                                            )
                                            .frame(false),
                                        )
                                        .clicked()
                                    {
                                        self.spawn(Task::Snapshot);
                                    }
                                    let auto = if auto_refresh {
                                        tr(lang, "Пауза", "Pause")
                                    } else {
                                        tr(lang, "Авто", "Auto")
                                    };
                                    if ui
                                        .add(
                                            Button::new(
                                                RichText::new(auto).size(9.0).monospace().color(
                                                    if auto_refresh { p.dim } else { p.warn },
                                                ),
                                            )
                                            .frame(false),
                                        )
                                        .clicked()
                                    {
                                        self.auto_refresh = !self.auto_refresh;
                                    }
                                    ui.add_space(2.0);
                                    ui.selectable_value(&mut self.prefs.lang, Lang::Ru, "RU");
                                    ui.selectable_value(&mut self.prefs.lang, Lang::En, "EN");
                                });
                                ui.with_layout(Layout::bottom_up(Align::Min), |ui| {
                                    ui.label(
                                        RichText::new(format!(
                                            "{} · rr-ui {}",
                                            version_label(&app_version),
                                            UI_VERSION
                                        ))
                                        .size(9.5)
                                        .monospace()
                                        .color(p.faint),
                                    );
                                });
                            });
                        egui::CentralPanel::default()
                            .frame(
                                Frame::new()
                                    .fill(p.panel)
                                    .inner_margin(Margin::symmetric(0, 0)),
                            )
                            .show(ui, |ui| {
                                ScrollArea::vertical()
                                    .id_salt("nav-scroll")
                                    .auto_shrink([false, false])
                                    .show(ui, |ui| {
                                        for (screen, _idx, ru, en) in TABS {
                                            let label = tr(lang, ru, en).to_owned();
                                            let selected = self.screen == screen
                                                || (screen == Screen::Providers
                                                    && self.screen == Screen::ProviderDetail);
                                            if nav_row(ui, &p, &label, nav_icon(screen), selected)
                                                .clicked()
                                            {
                                                target = screen;
                                            }
                                            ui.add_space(1.0);
                                        }
                                    });
                            });
                    },
                );
            });
        self.set_screen(target);
    }

    /// Draw the whole shell. Safe to call from eframe, egui_kittest and headless.
    pub fn ui(&mut self, ui: &mut Ui) {
        let ctx = ui.ctx().clone();
        self.configure(&ctx);
        let active = crate::home::window_active(&ctx);
        let visible = crate::home::window_visible(&ctx);
        self.poll_shutdown(&ctx);
        self.poll_tray(&ctx);
        self.poll_tasks();
        self.poll_events();
        self.poll_remote(&ctx);

        if self.auto_refresh
            && self.busy.is_none()
            && self.last_refresh.elapsed() >= Duration::from_secs(self.prefs.refresh_s.max(1))
        {
            self.spawn(Task::Snapshot);
        }
        if let Some(text) = self.pending_clipboard.take() {
            ctx.copy_text(text);
        }

        self.nav2(ui);
        // Timed wakes only where work is actually pending. Ambient pulses
        // schedule their own ~6 fps frames via `request_ambient_repaint`; the
        // rest keep transitions and async channel/fetch replies flowing without
        // the old unconditional 500 ms full-shell repaint.
        if active {
            if self.screen_started.elapsed() < Duration::from_millis(240) {
                ctx.request_repaint_after(crate::home::AMBIENT_FRAME);
            }
            if self.busy.is_some() {
                ctx.request_repaint_after(Duration::from_millis(250));
            }
            if matches!(&self.backend, Backend::Remote(_)) {
                // Live snapshots and SSE frames arrive on a background channel;
                // the session wakes egui directly and this 500 ms safety tick
                // covers coalesced wakes without an unconditional idle loop.
                ctx.request_repaint_after(Duration::from_millis(500));
            }
            if matches!(&self.backend, Backend::Local(_))
                && self.auto_refresh
                && self.busy.is_none()
            {
                let wait = Duration::from_secs(self.prefs.refresh_s.max(1))
                    .saturating_sub(self.last_refresh.elapsed());
                ctx.request_repaint_after(wait.max(Duration::from_millis(1)));
            }
        } else {
            if visible && matches!(&self.backend, Backend::Remote(_)) {
                // Drain the async live channel while the window is visible but
                // unfocused at a low cadence instead of the old unconditional 2 Hz.
                ctx.request_repaint_after(Duration::from_millis(2000));
            }
            if self.tray.is_some() {
                // Hidden/minimized windows must still service tray actions.
                ctx.request_repaint_after(Duration::from_millis(500));
            }
        }
        let p = self.palette;
        let screen = self.screen;
        egui::CentralPanel::default()
            .frame(
                Frame::new()
                    .fill(p.bg)
                    .inner_margin(Margin::symmetric(0, 0)),
            )
            .show(ui, |ui| {
                graphite_backdrop(ui, &p);
                self.app_header(ui);
                let content_rect = ui
                    .available_rect_before_wrap()
                    .shrink2(egui::vec2(theme::PAGE_PAD_X, theme::PAGE_PAD_Y));
                ui.scope_builder(egui::UiBuilder::new().max_rect(content_rect), |ui| {
                    // ScopeBuilder inherits the CentralPanel's clip rect, not
                    // its own max_rect. Without this, scrolled cards painted
                    // through the fixed header and its gradient band.
                    ui.set_clip_rect(content_rect);
                    let reveal = self.screen_reveal();
                    ui.set_opacity(reveal);
                    ui.add_space((1.0 - reveal) * 10.0);
                    let mut provider_toolbar = (false, false);
                    if matches!(screen, Screen::Logs | Screen::ConfigEditor) {
                        // The journal and the config editor own inner scrollers,
                        // but their cards and footer still need a page scroller;
                        // reserve the same 24 px for its bar as every other screen.
                        ScrollArea::vertical()
                            .id_salt(if screen == Screen::Logs {
                                "logs-page"
                            } else {
                                "config-page"
                            })
                            .auto_shrink([false, false])
                            // The request journal owns its own table viewport.
                            // An always-visible page bar produced a second
                            // scrollbar on every request view even when the
                            // page already fit; show it only when the cards
                            // or pager actually overflow the window.
                            .scroll_bar_visibility(
                                egui::scroll_area::ScrollBarVisibility::VisibleWhenNeeded,
                            )
                            .show(ui, |ui| {
                                let w = ui.available_width();
                                ui.set_max_width((w - theme::PAGE_RIGHT_GUTTER).max(320.0));
                                if screen == Screen::Logs {
                                    self.logs(ui);
                                } else {
                                    self.config_screen(ui);
                                }
                            });
                    } else {
                        if screen == Screen::Providers && self.snap.is_some() {
                            ui.scope(|ui| {
                                let w = ui.available_width();
                                ui.set_max_width((w - theme::PAGE_RIGHT_GUTTER).max(320.0));
                                provider_toolbar = self.providers_toolbar(ui);
                            });
                            ui.add_space(theme::SPACE_6);
                        }
                        ScrollArea::vertical()
                            .id_salt(screen_key(screen))
                            .auto_shrink([false, false])
                            .scroll_bar_visibility(
                                egui::scroll_area::ScrollBarVisibility::AlwaysVisible,
                            )
                            .show(ui, |ui| {
                                // The scroll style is a floating overlay (zero
                                // allocated width), so every screen shares the
                                // same small right gutter and card rail.
                                let w = ui.available_width();
                                ui.set_max_width((w - theme::PAGE_RIGHT_GUTTER).max(320.0));
                                match screen {
                                    Screen::Home => self.home2(ui),
                                    Screen::Providers => {
                                        self.providers(ui, provider_toolbar.0, provider_toolbar.1)
                                    }
                                    Screen::Keys => self.keys(ui),
                                    Screen::Logs => {}
                                    Screen::Settings => self.settings(ui),
                                    Screen::Usage => self.usage(ui),
                                    Screen::Combos => self.combos(ui),
                                    Screen::Playground => self.playground_screen(ui),
                                    Screen::ConfigEditor => unreachable!("handled above"),
                                    Screen::ProviderDetail => self.provider_detail(ui),
                                }
                            });
                    }
                });
            });
    }

    /// Fixed application header above the tab viewport: its own full-width
    /// surface separated from content, with the current page title, a brief
    /// description, the mode badge and at most one primary action.
    fn app_header(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let lang = self.prefs.lang;
        let mode = self.mode();
        let (title, sub, action): (String, String, Option<(&'static str, &'static str)>) =
            match self.screen {
                Screen::Home => (
                    tr(lang, "Сводка", "Summary").to_owned(),
                    format!(
                        "{} · {}",
                        tr(lang, "за 30 дней", "last 30 days"),
                        tr(
                            lang,
                            "снимок состояния роутера и пула",
                            "router and pool state at a glance"
                        )
                    ),
                    None,
                ),
                Screen::Providers => (
                    tr(lang, "Провайдеры", "Providers").to_owned(),
                    tr(
                        lang,
                        "маршруты, ключи, брейкеры и проверки",
                        "routes, keys, breakers and healthchecks",
                    )
                    .to_owned(),
                    None,
                ),
                Screen::Combos => (
                    tr(lang, "Комбо", "Combos").to_owned(),
                    tr(
                        lang,
                        "графовые пресеты: start / step / condition / finish",
                        "graph presets: start / step / condition / finish",
                    )
                    .to_owned(),
                    None,
                ),
                Screen::Usage => (
                    tr(lang, "Использование", "Usage").to_owned(),
                    tr(
                        lang,
                        "окно, модели, провайдеры и дневной ряд",
                        "window totals, per-model and per-provider rows, daily series",
                    )
                    .to_owned(),
                    None,
                ),
                Screen::Logs => (
                    tr(lang, "Журнал", "Log").to_owned(),
                    tr(
                        lang,
                        "запросы, демон и egress",
                        "requests, daemon and egress",
                    )
                    .to_owned(),
                    None,
                ),
                Screen::Settings => (
                    tr(lang, "Настройки", "Settings").to_owned(),
                    tr(
                        lang,
                        "интерфейс, API и сведения о сборке",
                        "interface, API and build information",
                    )
                    .to_owned(),
                    None,
                ),
                Screen::Keys => (
                    tr(lang, "Ключи", "Keys").to_owned(),
                    tr(
                        lang,
                        "виртуальные ключи, квоты и расход",
                        "virtual keys, quotas and usage",
                    )
                    .to_owned(),
                    Some((
                        tr(lang, "Новый ключ", "New key"),
                        tr(
                            lang,
                            "выдать виртуальный ключ с квотой",
                            "issue a virtual key with a quota",
                        ),
                    )),
                ),
                Screen::Playground => (
                    tr(lang, "Плейграунд", "Playground").to_owned(),
                    tr(
                        lang,
                        "тест модели и проверка эндпоинта через живой роутер",
                        "model chat test and endpoint probe through the live router",
                    )
                    .to_owned(),
                    None,
                ),
                Screen::ConfigEditor => (
                    tr(lang, "Конфигурация", "Configuration").to_owned(),
                    tr(
                        lang,
                        "redacted YAML: правка, проверка и применение",
                        "redacted YAML: edit, validate and apply",
                    )
                    .to_owned(),
                    None,
                ),
                Screen::ProviderDetail => {
                    let name = self.selected_provider.clone().unwrap_or_default();
                    if let Some(provider) = self.snap.as_ref().and_then(|snap| snap.provider(&name))
                    {
                        (
                            provider.name.clone(),
                            provider.base_url.clone(),
                            Some((
                                tr(lang, "Изменить провайдера", "Edit provider"),
                                tr(lang, "открыть форму провайдера", "open the provider form"),
                            )),
                        )
                    } else {
                        (name, String::new(), None)
                    }
                }
            };
        let mut action_clicked = false;
        let mut window_command: Option<egui::ViewportCommand> = None;
        crate::widgets::masthead(ui, &p, |ui| {
            ui.spacing_mut().item_spacing.x = 0.0;
            ui.label(
                RichText::new(&title)
                    .font(crate::theme::bold_sans(22.0))
                    .color(p.text),
            );
            if !sub.is_empty() {
                ui.add_space(10.0);
                ui.add(
                    Label::new(
                        RichText::new(truncate_text(&sub, 78))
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
                    if let Some(cmd) = window_button(ui, &p, glyph) {
                        window_command = Some(cmd);
                    }
                }
                // A slim divider separates OS window chrome from the
                // page-level controls; close keeps its own danger hover
                // so it never reads as a page action.
                let (rule, _) = ui.allocate_exact_size(Vec2::new(1.0, 26.0), Sense::hover());
                ui.painter()
                    .rect_filled(rule, CornerRadius::ZERO, p.stroke.gamma_multiply(0.8));
                ui.add_space(2.0);
                header_mode(ui, &p, mode, lang);
                if let Some((action, hint)) = action {
                    ui.add_space(8.0);
                    if header_action(ui, &p, action, hint) {
                        action_clicked = true;
                    }
                }
            });
        });
        if let Some(command) = window_command {
            ui.ctx().send_viewport_cmd(command);
        }
        if action_clicked {
            match self.screen {
                Screen::Keys if self.key_create.is_none() => {
                    self.key_create = Some(KeyCreate {
                        name: String::new(),
                        models: String::new(),
                        tokens_per_day: 0,
                        requests_per_day: 0,
                        no_log: false,
                    });
                }
                Screen::ProviderDetail => {
                    let name = self.selected_provider.clone().unwrap_or_default();
                    let edit = self
                        .snap
                        .as_ref()
                        .and_then(|snap| snap.provider(&name))
                        .map(provider_edit_form);
                    if edit.is_some() {
                        self.provider_edit = edit;
                        self.provider_tab = ProviderTab::Connection;
                    }
                }
                _ => {}
            }
        }
    }

    fn home2(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let lang = self.prefs.lang;
        // The home top-3 sparklines need per-day/model rows that the snapshot
        // does not carry. Refresh the dedicated 90-day answer once a minute;
        // keeping it in its own field survives the Usage tab's 90/365 switch.
        if self.busy.is_none()
            && self
                .home_model_days_at
                .is_none_or(|at| at.elapsed() >= std::time::Duration::from_secs(60))
        {
            self.home_model_days_at = Some(Instant::now());
            self.dispatch_action(UiAction::UsageAnalytics { days: 90 });
        }
        let Some(snap) = self.snap.as_ref() else {
            let view = crate::home::HomeView {
                lang,
                days: &[],
                models: &[],
                model_days: &self.home_model_days,
                open_breakers: 0,
                today_requests: 0,
                today_errors: 0,
                requests_30: 0,
                requests_5m: 0,
                tokens_30: 0,
                tokens_in_30: 0,
                tokens_out_30: 0,
                spend_cents: 0,
                error_logs: 0,
                endpoint: self.endpoint(),
                version: "demo".to_owned(),
                live: self.mode() == ApiMode::Live,
            };
            let _ = crate::home::draw(ui, &p, &view);
            return;
        };
        let gate = &snap.gateway;
        let usage30 = if snap.usage_days.len() > 30 {
            &snap.usage_days[snap.usage_days.len() - 30..]
        } else {
            snap.usage_days.as_slice()
        };
        let tokens_in_30: i64 = usage30.iter().map(|day| day.prompt.max(0)).sum();
        let tokens_out_30: i64 = usage30.iter().map(|day| day.completion.max(0)).sum();
        let tokens_30 = tokens_in_30.saturating_add(tokens_out_30);
        let spend_cents: u64 = usage30.iter().map(|day| day.cost_cents.max(0) as u64).sum();
        let today_requests = if snap.usage.today.requests > 0 {
            snap.usage.today.requests as u64
        } else {
            usage30
                .last()
                .map(|day| day.requests.max(0) as u64)
                .unwrap_or(gate.requests_total)
        };
        let today_errors = snap.usage.today.errors.max(0) as u64;
        let open_breakers = snap
            .providers
            .iter()
            .filter(|provider| provider.breaker == "open")
            .count();
        let error_logs = snap
            .logs
            .iter()
            .filter(|entry| entry.level.severity() >= LogLevel::Warn.severity())
            .count();
        let view = crate::home::HomeView {
            lang,
            days: snap.usage_days.as_slice(),
            models: snap.usage_models.as_slice(),
            model_days: self.home_model_days.as_slice(),
            open_breakers,
            today_requests,
            today_errors,
            requests_30: snap
                .usage_days
                .iter()
                .rev()
                .take(30)
                .map(|day| day.requests.max(0) as u64)
                .sum(),
            requests_5m: gate.requests_5m,
            tokens_30,
            tokens_in_30,
            tokens_out_30,
            spend_cents,
            error_logs,
            endpoint: self.endpoint(),
            version: snap.app_version.clone(),
            live: self.mode() == ApiMode::Live,
        };
        let open_usage = crate::home::draw(ui, &p, &view);
        if open_usage {
            self.screen = Screen::Usage;
        }
    }

    /// Pinned provider screen toolbar: a two-row instrument strip holding the
    /// search field, counted filter segments, add/reset actions and the live
    /// fleet summary with the bulk healthcheck action. It stays under the app
    /// header while provider cards scroll below it.
    fn providers_toolbar(&mut self, ui: &mut Ui) -> (bool, bool) {
        let p = self.palette;
        let lang = self.prefs.lang;
        let mut open_add = false;
        let mut healthcheck_all = false;
        if self.snap.is_none() {
            return (false, false);
        }
        let counts = {
            let providers = &self.snap.as_ref().unwrap().providers;
            let count = |filter: ProviderFilter| {
                providers
                    .iter()
                    .filter(|provider| provider_filter_match(provider, filter))
                    .count()
            };
            (
                count(ProviderFilter::All),
                count(ProviderFilter::Online),
                count(ProviderFilter::Paused),
                count(ProviderFilter::Breaker),
            )
        };
        let summary = {
            let providers = &self.snap.as_ref().unwrap().providers;
            (
                providers.len(),
                providers
                    .iter()
                    .filter(|provider| provider_is_online(provider))
                    .count(),
                providers
                    .iter()
                    .filter(|provider| provider.breaker == "open")
                    .count(),
                providers
                    .iter()
                    .filter(|provider| provider.state == ProviderState::Disabled)
                    .count(),
            )
        };
        ui.scope(|ui| {
            ui.set_min_width(ui.available_width());
            ui.spacing_mut().item_spacing.x = theme::TOOLBAR_GAP;
            ui.horizontal(|ui| {
                search_field(
                    ui,
                    &p,
                    &mut self.provider_q,
                    tr(lang, "имя, модель, хост", "name, model, host"),
                    "provider search",
                    360.0,
                );
                let items = [
                    (
                        ProviderFilter::All,
                        format!("{} {}", tr(lang, "Все", "All"), counts.0),
                    ),
                    (
                        ProviderFilter::Online,
                        format!("{} {}", tr(lang, "В сети", "Online"), counts.1),
                    ),
                    (
                        ProviderFilter::Paused,
                        format!("{} {}", tr(lang, "Пауза", "Paused"), counts.2),
                    ),
                    (
                        ProviderFilter::Breaker,
                        format!("{} {}", tr(lang, "Брейкер", "Breaker"), counts.3),
                    ),
                ];
                if let Some(picked) = provider_filter_tabs(ui, &p, self.provider_filter, &items) {
                    self.provider_filter = picked;
                }
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if primary_button(ui, &p, tr(lang, "+ Провайдер", "+ Provider")).clicked()
                    {
                        open_add = true;
                    }
                    if (!self.provider_q.trim().is_empty()
                        || self.provider_filter != ProviderFilter::All)
                        && quiet_button(ui, &p, tr(lang, "Сбросить", "Reset")).clicked()
                    {
                        self.provider_q.clear();
                        self.provider_filter = ProviderFilter::All;
                    }
                });
            });
            ui.add_space(theme::SPACE_6);
            ui.horizontal(|ui| {
                ui.spacing_mut().item_spacing.x = 6.0;
                let (total, healthy, open_breakers, disabled) = summary;
                dot(
                    ui,
                    if open_breakers > 0 {
                        p.err
                    } else if healthy == total {
                        p.ok
                    } else {
                        p.warn
                    },
                    3.0,
                );
                ui.label(
                    RichText::new(format!("{healthy}/{total}"))
                        .size(11.5)
                        .strong()
                        .monospace()
                        .color(p.text),
                );
                ui.label(
                    RichText::new(tr(lang, "живы", "healthy"))
                        .size(11.0)
                        .monospace()
                        .color(p.dim),
                );
                ui.label(RichText::new("·").size(11.0).color(p.faint));
                ui.label(
                    RichText::new(open_breakers.to_string())
                        .size(11.5)
                        .monospace()
                        .color(if open_breakers > 0 { p.err } else { p.dim }),
                );
                ui.label(
                    RichText::new(tr(lang, "брейкеры", "breakers"))
                        .size(11.0)
                        .monospace()
                        .color(p.dim),
                );
                ui.label(RichText::new("·").size(11.0).color(p.faint));
                ui.label(
                    RichText::new(disabled.to_string())
                        .size(11.5)
                        .monospace()
                        .color(if disabled > 0 { p.dim } else { p.faint }),
                );
                ui.label(
                    RichText::new(tr(lang, "выкл", "off"))
                        .size(11.0)
                        .monospace()
                        .color(p.dim),
                );
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if compact_button(ui, &p, tr(lang, "Проверить всё", "Healthcheck all"))
                        .on_hover_text(tr(
                            lang,
                            "проверить маршруты всех провайдеров",
                            "probe every provider route",
                        ))
                        .clicked()
                    {
                        healthcheck_all = true;
                    }
                });
            });
        });
        (open_add, healthcheck_all)
    }

    fn providers(&mut self, ui: &mut Ui, open_add: bool, healthcheck_all: bool) {
        let p = self.palette;
        let lang = self.prefs.lang;
        let mut open_provider: Option<String> = None;
        let mut pending: Option<UiAction> = None;
        if self.snap.is_none() {
            self.empty_state(ui, lang);
            return;
        }
        let q = self.provider_q.trim().to_ascii_lowercase();
        let filter = self.provider_filter;
        let filtered: Vec<&ProviderView> = self
            .snap
            .as_ref()
            .unwrap()
            .providers
            .iter()
            .filter(|provider| {
                let status_match = provider_filter_match(provider, filter);
                let text_match = q.is_empty()
                    || provider.name.to_ascii_lowercase().contains(&q)
                    || provider.base_url.to_ascii_lowercase().contains(&q)
                    || provider
                        .models
                        .iter()
                        .any(|model| model.to_ascii_lowercase().contains(&q));
                status_match && text_match
            })
            .collect();
        if filtered.is_empty() {
            ui.add_space(18.0);
            ui.vertical_centered(|ui| {
                ui.label(
                    RichText::new(tr(
                        lang,
                        "Под этот фильтр провайдеров нет",
                        "No providers match this filter",
                    ))
                    .size(12.0)
                    .color(p.dim),
                );
            });
            ui.add_space(18.0);
        } else {
            for section in [
                ProviderSection::Connected,
                ProviderSection::Free,
                ProviderSection::Subscription,
                ProviderSection::Unconnected,
            ] {
                let group: Vec<&ProviderView> = filtered
                    .iter()
                    .copied()
                    .filter(|provider| provider_section(provider) == section)
                    .collect();
                if group.is_empty() {
                    continue;
                }
                let section_id = ui.make_persistent_id(("provider-section", section as u8));
                let mut collapse = egui::collapsing_header::CollapsingState::load_with_default_open(
                    ui.ctx(),
                    section_id,
                    true,
                );
                let openness = collapse.openness(ui.ctx());
                let header = provider_section_header(ui, &p, lang, section, group.len(), openness);
                if header.clicked() {
                    collapse.toggle(ui);
                    // Store immediately: a click that closes the last open
                    // section skips body layout on the next frame, and the
                    // toggle must survive that skipped frame.
                    collapse.store(ui.ctx());
                }
                if collapse.is_open() || openness > 0.0 {
                    collapse.show_body_unindented(ui, |ui| {
                        ui.add_space(4.0);
                        let body_clip = ui.clip_rect().expand(32.0);
                        if section == ProviderSection::Unconnected {
                            // Unconnected providers stay as lightweight rows:
                            // no full card, only name, kind and model count.
                            // Two columns keep a 50-provider install scannable
                            // without turning the section into a wall of text.
                            let compact_cols = if ui.available_width() >= 680.0 { 2 } else { 1 };
                            let compact_gap = 24.0;
                            let compact_w = ((ui.available_width()
                                - compact_gap * (compact_cols - 1) as f32)
                                / compact_cols as f32)
                                .max(240.0);
                            let chunks: Vec<&[&ProviderView]> =
                                group.chunks(compact_cols).collect();
                            for chunk in chunks {
                                let row_top = ui.cursor().top();
                                if row_top + 30.0 < body_clip.top() || row_top > body_clip.bottom()
                                {
                                    let _ = ui.allocate_exact_size(
                                        egui::vec2(ui.available_width(), 30.0),
                                        Sense::hover(),
                                    );
                                    continue;
                                }
                                ui.horizontal(|ui| {
                                    ui.spacing_mut().item_spacing.x = compact_gap;
                                    for provider in chunk.iter().copied() {
                                        provider_compact_row(
                                            ui,
                                            &p,
                                            lang,
                                            provider,
                                            compact_w,
                                            &mut open_provider,
                                        );
                                    }
                                });
                            }
                            ui.add_space(6.0);
                            return;
                        }
                        let cols = if ui.available_width() >= 1200.0 {
                            3
                        } else if ui.available_width() >= 620.0 {
                            2
                        } else {
                            1
                        };
                        let gap = 12.0;
                        let width = ((ui.available_width() - gap * (cols - 1) as f32)
                            / cols as f32)
                            .max(240.0);
                        let chunks: Vec<&[&ProviderView]> = group.chunks(cols).collect();
                        for (chunk_index, chunk) in chunks.iter().enumerate() {
                            // Rows read left-to-right from the same rail whether
                            // they hold one, two or three cards. Centring an
                            // incomplete row shifted the provider list between
                            // sections and made the grid look ragged.
                            // The page used to paint all 29 connected cards every
                            // frame even when 23 of them were below the fold, which
                            // made the live 80-provider list feel heavy. Reserve the
                            // exact row height and skip the widgets that cannot be
                            // seen; scrolling still lays them out on the next frame.
                            let has_next = chunk_index + 1 < chunks.len();
                            let row_top = ui.cursor().top();
                            if row_top + 140.0 < body_clip.top() || row_top > body_clip.bottom() {
                                let extra = if has_next { gap } else { 0.0 };
                                let _ = ui.allocate_exact_size(
                                    egui::vec2(ui.available_width(), 140.0 + extra),
                                    Sense::hover(),
                                );
                                continue;
                            }
                            ui.horizontal_top(|ui| {
                                ui.spacing_mut().item_spacing.x = gap;
                                for provider in chunk.iter().copied() {
                                    provider_card(
                                        ui,
                                        &p,
                                        lang,
                                        provider,
                                        width,
                                        &mut open_provider,
                                    );
                                }
                            });
                            if has_next {
                                ui.add_space(gap);
                            }
                        }
                        ui.add_space(2.0);
                    });
                }
                ui.add_space(6.0);
            }
        }
        if open_add && self.provider_add.is_none() {
            self.provider_add = Some(ProviderAdd::empty());
        }
        if healthcheck_all {
            pending = Some(UiAction::Healthcheck {
                provider: String::new(),
            });
        }
        if let Some(mut form) = self.provider_add.take() {
            let mut keep = true;
            let mut save = false;
            let (_, should_close) = modal(ui.ctx(), &p, "provider-add-modal", 520.0, |ui| {
                if modal_header(
                    ui,
                    &p,
                    tr(lang, "Новый провайдер", "New provider"),
                    tr(
                        lang,
                        "OpenAI-совместимый маршрут · применяется сразу после создания",
                        "OpenAI-compatible route · applied immediately after creation",
                    ),
                ) {
                    keep = false;
                }
                ui.add_space(4.0);
                field_label(ui, &p, tr(lang, "Имя", "Name"));
                ui.add_space(3.0);
                ui.add(
                    TextEdit::singleline(&mut form.name)
                        .desired_width(f32::INFINITY)
                        .hint_text("my-provider"),
                );
                ui.add_space(12.0);
                ui.horizontal(|ui| {
                    field_label(ui, &p, "Base URL");
                    ui.label(
                        RichText::new(tr(
                            lang,
                            "обязателен http:// или https://",
                            "must start with http:// or https://",
                        ))
                        .size(11.0)
                        .color(p.faint),
                    );
                });
                ui.add_space(3.0);
                ui.add(
                    TextEdit::singleline(&mut form.base_url)
                        .desired_width(f32::INFINITY)
                        .font(egui::TextStyle::Monospace)
                        .hint_text("https://api.example/v1"),
                );
                ui.add_space(12.0);
                ui.horizontal(|ui| {
                    field_label(ui, &p, tr(lang, "Модели", "Models"));
                    ui.label(
                        RichText::new(tr(
                            lang,
                            "через запятую · пусто = wildcard",
                            "comma separated · empty = wildcard",
                        ))
                        .size(11.0)
                        .color(p.faint),
                    );
                });
                ui.add_space(3.0);
                ui.add(
                    TextEdit::multiline(&mut form.models)
                        .desired_rows(2)
                        .desired_width(f32::INFINITY)
                        .hint_text("muse-spark, glm-5.2"),
                );
                ui.add_space(12.0);
                ui.horizontal(|ui| {
                    field_label(ui, &p, tr(lang, "API-ключи", "API keys"));
                    ui.label(
                        RichText::new(tr(
                            lang,
                            "по одному в строке · пусто = без ключей",
                            "one per line · empty = no keys",
                        ))
                        .size(11.0)
                        .color(p.faint),
                    );
                });
                ui.add_space(3.0);
                ui.add(
                    TextEdit::multiline(&mut form.api_keys)
                        .desired_rows(2)
                        .desired_width(f32::INFINITY)
                        .font(egui::TextStyle::Monospace)
                        .hint_text("sk-...\nsk-..."),
                );
                ui.add_space(12.0);
                ui.columns(2, |cols| {
                    cols[0].vertical(|ui| {
                        field_label(ui, &p, tr(lang, "Транспорт", "Transport"));
                        ui.add_space(4.0);
                        let mut transport = form.transport.as_str();
                        if segmented(
                            ui,
                            &p,
                            &[("direct", "direct"), ("gate", "gate")],
                            &mut transport,
                            74.0,
                        ) {
                            form.transport = transport.to_owned();
                        }
                    });
                    cols[1].vertical(|ui| {
                        field_label(ui, &p, tr(lang, "Прокси · опционально", "Proxy · optional"));
                        ui.add_space(4.0);
                        ui.add(
                            TextEdit::singleline(&mut form.proxy)
                                .desired_width(f32::INFINITY)
                                .font(egui::TextStyle::Monospace)
                                .hint_text("http://127.0.0.1:port"),
                        );
                    });
                });
                if let Some(err) = form.error.clone() {
                    ui.add_space(10.0);
                    ui.label(
                        RichText::new(format!("! {err}"))
                            .size(12.0)
                            .monospace()
                            .color(p.err),
                    );
                }
                ui.add_space(12.0);
                hline(ui, &p);
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(tr(
                            lang,
                            "Ключи и модели применяются сразу",
                            "Keys and models apply immediately",
                        ))
                        .size(11.5)
                        .color(p.faint),
                    );
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if primary_button(ui, &p, tr(lang, "Создать", "Create")).clicked() {
                            save = true;
                        }
                        if secondary_button(ui, &p, tr(lang, "Отмена", "Cancel")).clicked() {
                            keep = false;
                        }
                    });
                });
            });
            if should_close {
                keep = false;
            }
            if save {
                match form.action() {
                    Ok(action) => {
                        form.error = None;
                        pending = Some(action);
                        keep = false;
                    }
                    Err(err) => {
                        form.error = Some(err);
                        keep = true;
                    }
                }
            }
            if keep {
                self.provider_add = Some(form);
            }
        }
        if let Some(name) = open_provider {
            self.selected_provider = Some(name);
            self.screen = Screen::ProviderDetail;
        }
        if let Some(action) = pending {
            self.dispatch_action(action);
        }
    }

    fn keys(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let lang = self.prefs.lang;
        let mut pending: Option<UiAction> = None;
        let mut open_quota: Option<KeyView> = None;
        let mut open_key_create = false;
        if self.snap.is_none() {
            self.empty_state(ui, lang);
            return;
        }
        {
            let snap = self.snap.as_ref().unwrap();
            let usage_reason = snap.unavailable_for("key_usage");
            let quota_reason = snap.unavailable_for("quota_enforcement");
            let usage_available = usage_reason.is_none();
            if let Some(reason) = usage_reason {
                ui.label(
                    RichText::new(truncate_text(reason, 180))
                        .size(10.5)
                        .color(p.warn),
                );
            }
            if let Some(reason) = quota_reason {
                ui.label(
                    RichText::new(truncate_text(reason, 180))
                        .size(10.5)
                        .color(p.warn),
                );
            }
            let active = snap
                .keys
                .iter()
                .filter(|k| k.state() == KeyState::Active)
                .count();
            let revoked = snap.keys.iter().filter(|k| k.revoked).count();
            let reqs: i64 = snap.keys.iter().map(|k| k.usage_reqs).sum();
            let spend: i64 = snap.keys.iter().map(|k| k.usage_cents).sum();
            let reqs_value = if usage_available {
                compact_int(reqs.max(0) as u64)
            } else {
                "n/a".to_owned()
            };
            let spend_value = if usage_available {
                money(spend.max(0) as u64)
            } else {
                "n/a".to_owned()
            };
            let usage_sub = if let Some(reason) = usage_reason {
                truncate_text(reason, 62)
            } else {
                tr(lang, "за всё время · все ключи", "all time · all keys").to_owned()
            };
            ui.columns(4, |cols| {
                kpi(
                    &mut cols[0],
                    &p,
                    tr(lang, "Активные", "Active"),
                    &active.to_string(),
                    &format!("{} {}", snap.keys.len(), tr(lang, "всего", "total")),
                    p.text,
                );
                kpi(
                    &mut cols[1],
                    &p,
                    tr(lang, "Отозваны", "Revoked"),
                    &revoked.to_string(),
                    tr(lang, "не принимают трафик", "rejecting traffic"),
                    if revoked == 0 { p.text } else { p.err },
                );
                kpi(
                    &mut cols[2],
                    &p,
                    tr(lang, "Запросы", "Requests"),
                    &reqs_value,
                    &usage_sub,
                    if usage_available { p.text } else { p.faint },
                );
                kpi(
                    &mut cols[3],
                    &p,
                    tr(lang, "Расход", "Spend"),
                    &spend_value,
                    if usage_available {
                        tr(
                            lang,
                            "сумма по ключам · всё время",
                            "key counters · all time",
                        )
                    } else {
                        tr(lang, "сервер не учитывает", "not tracked by server")
                    },
                    if usage_available { p.text } else { p.faint },
                );
            });
            ui.add_space(10.0);
            flat(ui, &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Виртуальные ключи", "Virtual keys"),
                    tr(lang, "суточные квоты ключа", "per-day key quotas"),
                );
                if snap.keys.is_empty() {
                    ui.add_space(8.0);
                    Frame::new()
                        .fill(p.panel_alt)
                        .stroke(Stroke::new(1.0, p.stroke))
                        .corner_radius(CORNER_SM)
                        .inner_margin(Margin::symmetric(16, 14))
                        .show(ui, |ui| {
                            ui.set_min_width(ui.available_width());
                            ui.horizontal(|ui| {
                                ui.vertical(|ui| {
                                    ui.label(
                                        RichText::new(tr(
                                            lang,
                                            "Ключей пока нет",
                                            "No virtual keys yet",
                                        ))
                                        .size(13.0)
                                        .strong()
                                        .color(p.text),
                                    );
                                    ui.label(
                                        RichText::new(tr(
                                            lang,
                                            "Создайте ключ, чтобы выдавать клиентам доступ с суточной квотой по токенам и запросам.",
                                            "Create a key to hand clients access with a per-day token and request quota.",
                                        ))
                                        .size(11.5)
                                        .color(p.dim),
                                    );
                                });
                                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                    if primary_button(ui, &p, tr(lang, "Новый ключ", "New key"))
                                        .clicked()
                                    {
                                        open_key_create = true;
                                    }
                                });
                            });
                        });
                    // No keys means no table: a header row plus an empty
                    // "нет ключей" row under the CTA made the card look like
                    // a broken grid. The CTA owns this state until the first
                    // key exists.
                    return;
                }
                ScrollArea::horizontal()
                    .id_salt("keys-scroll")
                    .auto_shrink([false, true])
                    .show(ui, |ui| {
                        egui::Grid::new("keys-grid")
                            .num_columns(7)
                            .spacing([8.0, 12.0])
                            .striped(true)
                            .show(ui, |ui| {
                                keys_head(ui, &p, lang);
                                for key in &snap.keys {
                                    let quota_color = match key.state() {
                                        KeyState::Active => p.ok,
                                        KeyState::Tight => p.warn,
                                        KeyState::Exhausted => p.err,
                                        KeyState::Revoked => p.faint,
                                    };
                                    key_cell(ui, KEY_COL_NAME, |ui| {
                                        ui.add(
                                            Label::new(
                                                RichText::new(truncate_text(&key.name, 16))
                                                    .size(12.5)
                                                    .strong()
                                                    .color(p.text),
                                            )
                                            .truncate(),
                                        )
                                        .on_hover_text(&key.name);
                                    });
                                    key_cell(ui, KEY_COL_KEY, |ui| {
                                        ui.add(
                                            Label::new(mono(
                                                &truncate_text(&key.masked, 18),
                                                11.5,
                                                p.dim,
                                            ))
                                            .truncate(),
                                        )
                                        .on_hover_text(&key.masked);
                                    });
                                    key_cell(ui, KEY_COL_MODELS, |ui| {
                                        let models = if key.models.is_empty() {
                                            tr(lang, "все / wildcard", "all / wildcard").to_owned()
                                        } else {
                                            let first = key
                                                .models
                                                .first()
                                                .map(String::as_str)
                                                .unwrap_or("");
                                            if key.models.len() > 1 {
                                                format!("{} +{}", first, key.models.len() - 1)
                                            } else {
                                                first.to_owned()
                                            }
                                        };
                                        ui.add(
                                            Label::new(
                                                RichText::new(truncate_text(&models, 34))
                                                    .size(11.5)
                                                    .color(p.dim),
                                            )
                                            .truncate(),
                                        )
                                        .on_hover_text(
                                            if key.models.is_empty() {
                                                tr(lang, "все модели", "all models").to_owned()
                                            } else {
                                                key.models.join(", ")
                                            },
                                        );
                                    });
                                    key_cell(ui, KEY_COL_TOKENS, |ui| {
                                        if usage_available {
                                            ui.vertical(|ui| {
                                                ui.label(
                                                    RichText::new(format!(
                                                        "{} / {}",
                                                        compact_int(key.usage_tokens.max(0) as u64),
                                                        if key.quota_tokens > 0 {
                                                            compact_int(key.quota_tokens as u64)
                                                        } else {
                                                            "∞".to_owned()
                                                        }
                                                    ))
                                                    .size(11.5)
                                                    .monospace()
                                                    .color(p.text),
                                                );
                                                if key.quota_tokens > 0 {
                                                    bar(
                                                        ui,
                                                        &p,
                                                        key.token_frac(),
                                                        quota_color,
                                                        90.0,
                                                    );
                                                } else {
                                                    ui.add_space(5.0);
                                                }
                                            });
                                        } else {
                                            ui.add(
                                                Label::new(
                                                    RichText::new("n/a")
                                                        .size(11.0)
                                                        .monospace()
                                                        .color(p.faint),
                                                )
                                                .truncate(),
                                            )
                                            .on_hover_text(
                                                usage_reason.unwrap_or("usage unavailable"),
                                            );
                                        }
                                    });
                                    key_cell(ui, KEY_COL_REQS, |ui| {
                                        if usage_available {
                                            ui.vertical(|ui| {
                                                ui.label(
                                                    RichText::new(format!(
                                                        "{} / {}",
                                                        compact_int(key.usage_reqs.max(0) as u64),
                                                        if key.quota_reqs > 0 {
                                                            compact_int(key.quota_reqs as u64)
                                                        } else {
                                                            "∞".to_owned()
                                                        }
                                                    ))
                                                    .size(11.5)
                                                    .monospace()
                                                    .color(p.text),
                                                );
                                                if key.quota_reqs > 0 {
                                                    bar(ui, &p, key.req_frac(), quota_color, 86.0);
                                                } else {
                                                    ui.add_space(5.0);
                                                }
                                            });
                                        } else {
                                            ui.add(
                                                Label::new(
                                                    RichText::new("n/a")
                                                        .size(11.0)
                                                        .monospace()
                                                        .color(p.faint),
                                                )
                                                .truncate(),
                                            )
                                            .on_hover_text(
                                                usage_reason.unwrap_or("usage unavailable"),
                                            );
                                        }
                                    });
                                    key_cell(ui, KEY_COL_STATUS, |ui| {
                                        key_state_chip(ui, &p, lang, key);
                                    });
                                    key_cell_actions(ui, KEY_COL_ACTIONS, |ui| {
                                        if key.revoked {
                                            ui.label(RichText::new("—").size(11.5).color(p.faint));
                                        } else {
                                            let revoke_label = if self.revoke_armed.as_deref()
                                                == Some(key.name.as_str())
                                            {
                                                tr(lang, "Точно?", "Confirm?")
                                            } else {
                                                tr(lang, "Отозвать", "Revoke")
                                            };
                                            if quiet_button(ui, &p, revoke_label).clicked() {
                                                if self.revoke_armed.as_deref()
                                                    == Some(key.name.as_str())
                                                {
                                                    self.revoke_armed = None;
                                                    pending = Some(UiAction::RevokeKey {
                                                        name: key.name.clone(),
                                                    });
                                                } else {
                                                    self.revoke_armed = Some(key.name.clone());
                                                }
                                            }
                                            if quiet_button(ui, &p, tr(lang, "Квота", "Quota"))
                                                .on_hover_text(quota_reason.unwrap_or(
                                                    "set virtual-key token/request quotas",
                                                ))
                                                .clicked()
                                            {
                                                open_quota = Some(key.clone());
                                            }
                                        }
                                    });
                                    ui.end_row();
                                }
                            });
                    });
                let active = snap
                    .keys
                    .iter()
                    .filter(|k| k.state() == KeyState::Active)
                    .count();
                let tight = snap
                    .keys
                    .iter()
                    .filter(|k| k.state() == KeyState::Tight)
                    .count();
                let exhausted = snap
                    .keys
                    .iter()
                    .filter(|k| k.state() == KeyState::Exhausted)
                    .count();
                let revoked = snap
                    .keys
                    .iter()
                    .filter(|k| k.state() == KeyState::Revoked)
                    .count();
                ui.add_space(8.0);
                hline(ui, &p);
                ui.add_space(8.0);
                ui.horizontal(|ui| {
                    ui.spacing_mut().item_spacing.x = 6.0;
                    dot(ui, p.ok, 2.5);
                    ui.label(
                        RichText::new(format!("{} {}", active, tr(lang, "активных", "active")))
                            .size(11.5)
                            .color(p.dim),
                    );
                    ui.add_space(8.0);
                    dot(ui, p.warn, 2.5);
                    ui.label(
                        RichText::new(format!("{} {}", tight, tr(lang, "у порога", "tight")))
                            .size(11.5)
                            .color(p.dim),
                    );
                    ui.add_space(8.0);
                    dot(ui, p.err, 2.5);
                    ui.label(
                        RichText::new(format!(
                            "{} {}",
                            exhausted,
                            tr(lang, "исчерпано", "exhausted")
                        ))
                        .size(11.5)
                        .color(p.dim),
                    );
                    ui.add_space(8.0);
                    dot(ui, p.faint, 2.5);
                    ui.label(
                        RichText::new(format!("{} {}", revoked, tr(lang, "отозвано", "revoked")))
                            .size(11.5)
                            .color(p.dim),
                    );
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        ui.label(
                            RichText::new(format!(
                                "{} {}",
                                snap.keys.len(),
                                tr(lang, "всего", "total")
                            ))
                            .size(11.5)
                            .monospace()
                            .color(p.faint),
                        );
                    });
                });
            });
        }
        if open_key_create && self.key_create.is_none() {
            self.key_create = Some(KeyCreate {
                name: String::new(),
                models: String::new(),
                tokens_per_day: 0,
                requests_per_day: 0,
                no_log: false,
            });
        }
        if let Some(key) = open_quota {
            self.quota_edit = Some(QuotaEdit {
                name: key.name,
                tokens: key.quota_tokens,
                reqs: key.quota_reqs,
            });
        }
        let mut apply_quota = false;
        let mut keep_editor = true;
        if let Some(mut edit) = self.quota_edit.take() {
            let quota_reason = self
                .snap
                .as_ref()
                .and_then(|snap| snap.unavailable_for("quota_enforcement"))
                .map(str::to_owned);
            let (_, should_close) = modal(ui.ctx(), &p, "quota-edit-modal", 430.0, |ui| {
                if modal_header(
                    ui,
                    &p,
                    tr(lang, "Квота ключа", "Key quota"),
                    tr(
                        lang,
                        "суточный лимит · 0 = без ограничения",
                        "daily limit · 0 = unlimited",
                    ),
                ) {
                    keep_editor = false;
                }
                ui.add_space(8.0);
                ui.label(
                    RichText::new(&edit.name)
                        .size(12.5)
                        .monospace()
                        .color(p.text),
                );
                ui.add_space(12.0);
                ui.columns(2, |cols| {
                    cols[0].vertical(|ui| {
                        field_label(ui, &p, tr(lang, "Токены в день", "Tokens per day"));
                        ui.add_space(4.0);
                        ui.add_sized(
                            [ui.available_width(), 30.0],
                            egui::DragValue::new(&mut edit.tokens).range(0..=i64::MAX),
                        );
                    });
                    cols[1].vertical(|ui| {
                        field_label(ui, &p, tr(lang, "Запросы в день", "Requests per day"));
                        ui.add_space(4.0);
                        ui.add_sized(
                            [ui.available_width(), 30.0],
                            egui::DragValue::new(&mut edit.reqs).range(0..=i64::MAX),
                        );
                    });
                });
                if let Some(reason) = &quota_reason {
                    ui.add_space(10.0);
                    ui.label(
                        RichText::new(truncate_text(reason, 120))
                            .size(11.5)
                            .color(p.warn),
                    );
                }
                ui.add_space(14.0);
                hline(ui, &p);
                ui.horizontal(|ui| {
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        let can_apply = quota_reason.is_none();
                        if ui
                            .add_enabled_ui(can_apply, |ui| {
                                primary_button(ui, &p, tr(lang, "Применить", "Apply"))
                            })
                            .inner
                            .clicked()
                        {
                            apply_quota = true;
                            keep_editor = false;
                        }
                        if secondary_button(ui, &p, tr(lang, "Отмена", "Cancel")).clicked() {
                            keep_editor = false;
                        }
                    });
                });
            });
            if should_close {
                keep_editor = false;
            }
            if apply_quota {
                pending = Some(UiAction::SetKeyQuota {
                    name: edit.name,
                    tokens: edit.tokens,
                    reqs: edit.reqs,
                    budget_cents: 0,
                });
            } else if keep_editor {
                self.quota_edit = Some(edit);
            }
        }
        let mut apply_create = false;
        let mut keep_create = true;
        if let Some(mut edit) = self.key_create.take() {
            let (_, should_close) = modal(ui.ctx(), &p, "key-create-modal", 460.0, |ui| {
                if modal_header(
                    ui,
                    &p,
                    tr(lang, "Новый виртуальный ключ", "New virtual key"),
                    tr(
                        lang,
                        "доступ клиента к шлюзу с суточным лимитом",
                        "client gateway access with a daily limit",
                    ),
                ) {
                    keep_create = false;
                }
                ui.add_space(8.0);
                field_label(ui, &p, tr(lang, "Имя", "Name"));
                ui.add_space(3.0);
                ui.add(
                    TextEdit::singleline(&mut edit.name)
                        .desired_width(f32::INFINITY)
                        .hint_text("client-a"),
                );
                ui.add_space(12.0);
                field_label(ui, &p, tr(lang, "Модели", "Models"));
                ui.add_space(3.0);
                ui.add(
                    TextEdit::singleline(&mut edit.models)
                        .desired_width(f32::INFINITY)
                        .hint_text(tr(
                            lang,
                            "пусто = все, через запятую",
                            "empty = all, comma separated",
                        )),
                );
                ui.add_space(12.0);
                ui.columns(2, |cols| {
                    cols[0].vertical(|ui| {
                        field_label(ui, &p, tr(lang, "Токены в день", "Tokens per day"));
                        ui.add_space(4.0);
                        ui.add_sized(
                            [ui.available_width(), 30.0],
                            egui::DragValue::new(&mut edit.tokens_per_day).range(0..=i64::MAX),
                        );
                    });
                    cols[1].vertical(|ui| {
                        field_label(ui, &p, tr(lang, "Запросы в день", "Requests per day"));
                        ui.add_space(4.0);
                        ui.add_sized(
                            [ui.available_width(), 30.0],
                            egui::DragValue::new(&mut edit.requests_per_day).range(0..=i64::MAX),
                        );
                    });
                });
                ui.add_space(12.0);
                ui.checkbox(
                    &mut edit.no_log,
                    RichText::new(tr(
                        lang,
                        "Не записывать тела запросов",
                        "Do not log request bodies",
                    ))
                    .size(12.0),
                );
                ui.add_space(14.0);
                hline(ui, &p);
                ui.horizontal(|ui| {
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        let can_create = !edit.name.trim().is_empty();
                        if ui
                            .add_enabled_ui(can_create, |ui| {
                                primary_button(ui, &p, tr(lang, "Создать", "Create"))
                            })
                            .inner
                            .clicked()
                        {
                            apply_create = true;
                            keep_create = false;
                        }
                        if secondary_button(ui, &p, tr(lang, "Отмена", "Cancel")).clicked() {
                            keep_create = false;
                        }
                    });
                });
            });
            if should_close {
                keep_create = false;
            }
            if apply_create {
                pending = Some(UiAction::CreateKey {
                    name: edit.name.clone(),
                    models: edit
                        .models
                        .split([',', ';', ' '])
                        .map(str::trim)
                        .filter(|m| !m.is_empty())
                        .map(str::to_owned)
                        .collect(),
                    tokens_per_day: edit.tokens_per_day,
                    requests_per_day: edit.requests_per_day,
                    no_log: edit.no_log,
                });
            } else if keep_create {
                self.key_create = Some(edit);
            }
        }
        if let Some((key_id, secret)) = self.created_secret.clone() {
            let mut open = true;
            let (_, should_close) = modal(ui.ctx(), &p, "key-secret-modal", 500.0, |ui| {
                if modal_header(
                    ui,
                    &p,
                    tr(lang, "Секрет ключа", "Key secret"),
                    tr(
                        lang,
                        "показывается один раз · в базе хранится только хеш",
                        "shown once · only the hash is stored",
                    ),
                ) {
                    open = false;
                }
                ui.add_space(8.0);
                let mut shown = secret.clone();
                ui.add(
                    TextEdit::singleline(&mut shown)
                        .desired_width(f32::INFINITY)
                        .font(egui::TextStyle::Monospace),
                );
                ui.add_space(12.0);
                ui.horizontal(|ui| {
                    if primary_button(ui, &p, tr(lang, "Копировать", "Copy")).clicked() {
                        ui.ctx().copy_text(secret.clone());
                    }
                    if !key_id.is_empty() {
                        ui.label(mono(&key_id, 11.5, p.faint));
                    }
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if secondary_button(ui, &p, tr(lang, "Готово", "Done")).clicked() {
                            open = false;
                        }
                    });
                });
            });
            if !open || should_close {
                self.created_secret = None;
            }
        }
        if let Some(action) = pending {
            self.dispatch_action(action);
        }
    }

    #[allow(dead_code)]
    fn bypass_modal(&mut self, ctx: &egui::Context, pending: &mut Vec<UiAction>) {
        let p = self.palette;
        let lang = self.prefs.lang;
        let mut open = self.bypass.open;
        let frame = Frame::new()
            .fill(p.panel)
            .stroke(Stroke::new(1.0, p.stroke))
            .corner_radius(CORNER)
            .inner_margin(Margin::same(14));
        egui::Window::new("")
            .id(egui::Id::unique("bypass-modal"))
            .title_bar(false)
            .collapsible(false)
            .resizable(false)
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .default_width(740.0)
            .frame(frame)
            .show(ctx, |ui| {
                ui.set_width(740.0);
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(tr(lang, "Ручной перебор", "Manual sweep"))
                            .size(16.0)
                            .strong()
                            .color(p.text),
                    );
                    ui.label(
                        RichText::new(tr(
                            lang,
                            "UA / прокси / параметры · запуск только вручную",
                            "UA / proxy / params · starts only by hand",
                        ))
                        .size(10.5)
                        .color(p.faint),
                    );
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if ui
                            .button("×")
                            .on_hover_text(tr(lang, "Закрыть", "Close"))
                            .clicked()
                        {
                            open = false;
                        }
                    });
                });
                hline(ui, &p);
                let max_h = (ctx.input(|i| i.content_rect().height()) - 140.0).clamp(280.0, 560.0);
                ScrollArea::vertical()
                    .id_salt("bypass-modal-scroll")
                    .max_height(max_h)
                    .show(ui, |ui| self.bypass_panel(ui, pending));
            });
        if !open {
            self.bypass.open = false;
        }
    }

    /// Bypass panel: manual emergency enumeration. It never starts on its
    /// own; Run is disabled with a visible reason until catalog/model exist.
    #[allow(dead_code)]
    fn bypass_panel(&mut self, ui: &mut Ui, pending: &mut Vec<UiAction>) {
        let p = self.palette;
        let lang = self.prefs.lang;
        let action_busy = self.busy.is_some_and(|name| name.starts_with("bypass_"));
        let busy_label = self.busy.unwrap_or("");
        ui.add_space(8.0);
        card(ui, &p, |ui| {
            section(
                ui,
                &p,
                tr(lang, "Состояние перебора", "Sweep state"),
                tr(
                    lang,
                    "нажмите «Запустить», чтобы начать; фон не стартует сам",
                    "press Run to start; nothing starts in the background by itself",
                ),
            );
            let Some(snap) = self.snap.as_ref() else {
                ui.label(
                    RichText::new(tr(
                        lang,
                        "без snapshot состояние bypass неизвестно",
                        "no snapshot: bypass state is unknown",
                    ))
                    .size(11.0)
                    .color(p.warn),
                );
                return;
            };
            let state = snap.bypass.clone();
            ui.horizontal_wrapped(|ui| {
                badge(
                    ui,
                    &p,
                    if state.running {
                        tr(lang, "ИДЁТ", "RUNNING")
                    } else {
                        tr(lang, "ПРОСТОЙ", "IDLE")
                    },
                    if state.running { p.warn } else { p.dim },
                );
                if !state.phase.is_empty() {
                    ui.label(mono(&state.phase, 10.5, p.info));
                }
                if ui
                    .add_enabled(!action_busy, Button::new(tr(lang, "Каталог", "Catalog")))
                    .on_hover_text(tr(
                        lang,
                        "bypass_catalog: варианты UA/параметров из живого запроса",
                        "bypass_catalog: UA/param variants from the live request",
                    ))
                    .clicked()
                {
                    pending.push(UiAction::BypassCatalog);
                }
                if ui
                    .add_enabled(!action_busy, Button::new(tr(lang, "Состояние", "State")))
                    .on_hover_text("bypass_state")
                    .clicked()
                {
                    pending.push(UiAction::BypassState);
                }
                if action_busy {
                    ui.spinner();
                    ui.label(mono(busy_label, 10.5, p.info));
                }
            });
            if !state.error.is_empty() {
                ui.label(
                    RichText::new(truncate_text(&state.error, 200))
                        .size(10.5)
                        .color(p.err),
                );
            }
            ui.add_space(6.0);
            egui::Grid::new("bypass-active-grid")
                .num_columns(4)
                .spacing([14.0, 4.0])
                .striped(true)
                .show(ui, |ui| {
                    ui.label(tr(lang, "Активная идентичность", "Active identity"));
                    ui.label(mono(
                        &if state.active.tool_kit.is_empty() {
                            "—".to_owned()
                        } else {
                            state.active.tool_kit.clone()
                        },
                        10.5,
                        p.text,
                    ));
                    ui.label("model");
                    ui.label(mono(
                        if state.active.model.is_empty() {
                            "—"
                        } else {
                            &state.active.model
                        },
                        10.5,
                        p.dim,
                    ));
                    ui.end_row();
                    ui.label("UA");
                    ui.label(
                        RichText::new(truncate_text(&state.active.ua, 90))
                            .size(10.0)
                            .monospace()
                            .color(p.faint),
                    );
                    ui.label("session");
                    ui.label(mono(
                        &if state.active.session.is_empty() {
                            "—".to_owned()
                        } else {
                            truncate_text(&state.active.session, 22)
                        },
                        10.0,
                        p.faint,
                    ));
                    ui.end_row();
                });
            ui.add_space(4.0);
            if !state.catalog.is_empty() {
                ui.horizontal_wrapped(|ui| {
                    ui.label(
                        RichText::new(format!(
                            "{} {}",
                            state.catalog.len(),
                            tr(lang, "вариантов каталога", "catalog variants")
                        ))
                        .size(10.5)
                        .color(p.dim),
                    );
                    for item in state.catalog.iter().take(8) {
                        badge(ui, &p, &item.label, p.accent);
                    }
                });
            }
            ui.add_space(6.0);
            ui.horizontal_wrapped(|ui| {
                ui.label(tr(lang, "Свежих egress", "Fresh egress"));
                let fresh = ui.add(egui::DragValue::new(&mut self.bypass.fresh).range(1..=64));
                name_widget(
                    &fresh,
                    egui::accesskit::Role::SpinButton,
                    "fresh egress count",
                );
                ui.label("model");
                ui.add(
                    TextEdit::singleline(&mut self.bypass.model)
                        .desired_width(210.0)
                        .font(egui::TextStyle::Monospace)
                        .hint_text("deepseek-v4.1-flash-free"),
                );
                ui.checkbox(
                    &mut self.bypass.all_params,
                    tr(lang, "все параметры", "all params"),
                );
                let mut run_error = self.bypass.can_run(&state).err();
                if action_busy && run_error.is_none() {
                    run_error =
                        Some(tr(lang, "действие выполняется", "action in flight").to_owned());
                }
                let run = ui
                    .add_enabled(
                        run_error.is_none(),
                        Button::new(tr(lang, "Запустить", "Run")),
                    )
                    .on_hover_text(
                        run_error
                            .clone()
                            .unwrap_or_else(|| tr(lang, "bypass_run", "bypass_run").to_owned()),
                    );
                if run.clicked() {
                    match self.bypass.run_action(&state) {
                        Ok(action) => pending.push(action),
                        Err(err) => self.bypass.error = Some(err),
                    }
                }
                if let Some(reason) = run_error {
                    ui.label(
                        RichText::new(truncate_text(&reason, 100))
                            .size(10.0)
                            .color(p.warn),
                    );
                }
            });
            ui.add_space(4.0);
            ui.horizontal_wrapped(|ui| {
                let apply_reason = if action_busy {
                    Some(tr(lang, "действие выполняется", "action in flight").to_owned())
                } else if state.rows.is_empty() {
                    Some(tr(lang, "сначала запустите перебор", "run a sweep first").to_owned())
                } else if self.bypass.apply_id.trim().is_empty() {
                    Some(tr(lang, "выберите строку-победителя", "select a winner row").to_owned())
                } else {
                    None
                };
                let apply = ui
                    .add_enabled(
                        apply_reason.is_none(),
                        Button::new(tr(lang, "Применить победителя", "Apply winner")),
                    )
                    .on_hover_text(
                        apply_reason
                            .clone()
                            .unwrap_or_else(|| "bypass_apply".to_owned()),
                    );
                if apply.clicked() {
                    match self.bypass.apply_action() {
                        Ok(action) => pending.push(action),
                        Err(err) => self.bypass.error = Some(err),
                    }
                }
                let reset_id = ui.make_persistent_id("bypass-reset-armed");
                let armed = ui.data(|data| data.get_temp::<bool>(reset_id).unwrap_or(false));
                let label = if armed {
                    tr(lang, "Сбросить? ещё раз", "Reset? click again")
                } else {
                    tr(lang, "Сбросить", "Reset")
                };
                let reset = ui
                    .add_enabled(!action_busy, Button::new(label))
                    .on_hover_text("bypass_reset");
                if reset.clicked() {
                    if armed {
                        ui.data_mut(|data| data.insert_temp(reset_id, false));
                        pending.push(self.bypass.reset_action());
                    } else {
                        ui.data_mut(|data| data.insert_temp(reset_id, true));
                    }
                }
                if let Some(reason) = apply_reason {
                    ui.label(
                        RichText::new(truncate_text(&reason, 100))
                            .size(10.0)
                            .color(p.warn),
                    );
                }
            });
            if let Some(err) = &self.bypass.error {
                ui.add_space(2.0);
                ui.label(
                    RichText::new(truncate_text(err, 220))
                        .size(10.5)
                        .monospace()
                        .color(p.err),
                )
                .on_hover_text(err);
            }
            if let Some(notice) = &self.bypass.notice {
                ui.label(
                    RichText::new(truncate_text(notice, 220))
                        .size(10.5)
                        .color(p.info),
                )
                .on_hover_text(notice);
            }
            if !state.lanes.is_empty() {
                ui.add_space(6.0);
                ui.label(
                    RichText::new(tr(lang, "Лайны", "Lanes"))
                        .size(11.0)
                        .strong()
                        .color(p.text),
                );
                ScrollArea::horizontal()
                    .id_salt("bypass-lanes-scroll")
                    .auto_shrink([false, true])
                    .show(ui, |ui| {
                        egui::Grid::new("bypass-lanes-grid")
                            .num_columns(5)
                            .spacing([12.0, 4.0])
                            .striped(true)
                            .show(ui, |ui| {
                                table_head(ui, &p, &["id", "proxy", "HTTP", "model", "error"]);
                                for lane in &state.lanes {
                                    ui.label(mono(&lane.id, 10.0, p.text));
                                    ui.label(mono(&lane.proxy, 10.0, p.dim));
                                    ui.label(mono(&lane.status.to_string(), 10.0, p.info));
                                    ui.label(mono(&lane.model, 10.0, p.dim));
                                    ui.label(
                                        RichText::new(truncate_text(&lane.err, 80))
                                            .size(10.0)
                                            .color(p.err),
                                    )
                                    .on_hover_text(&lane.err);
                                    ui.end_row();
                                }
                            });
                    });
            }
            if !state.rows.is_empty() {
                ui.add_space(6.0);
                ui.label(
                    RichText::new(tr(lang, "Результаты перебора", "Enumeration results"))
                        .size(11.0)
                        .strong()
                        .color(p.text),
                );
                ScrollArea::horizontal()
                    .id_salt("bypass-rows-scroll")
                    .auto_shrink([false, true])
                    .show(ui, |ui| {
                        egui::Grid::new("bypass-rows-grid")
                            .num_columns(7)
                            .spacing([12.0, 4.0])
                            .striped(true)
                            .show(ui, |ui| {
                                table_head(
                                    ui,
                                    &p,
                                    &[
                                        tr(lang, "Выбор", "Pick"),
                                        "id",
                                        "kit",
                                        "HTTP",
                                        "IP",
                                        "ms",
                                        "error",
                                    ],
                                );
                                for row in &state.rows {
                                    let picked = self.bypass.apply_id == row.id;
                                    let radio = ui.radio(picked, "");
                                    if radio.clicked() {
                                        self.bypass.apply_id = row.id.clone();
                                    }
                                    name_widget(
                                        &radio,
                                        egui::accesskit::Role::RadioButton,
                                        format!("select {}", row.id),
                                    );
                                    ui.label(mono(&row.id, 10.0, p.text));
                                    ui.label(mono(&row.kit, 10.0, p.dim));
                                    ui.label(mono(
                                        &row.status.to_string(),
                                        10.0,
                                        if (200..300).contains(&row.status) {
                                            p.ok
                                        } else {
                                            p.err
                                        },
                                    ));
                                    ui.label(mono(&row.public_ip, 10.0, p.dim));
                                    ui.label(mono(&row.latency_ms.to_string(), 10.0, p.faint));
                                    ui.label(
                                        RichText::new(truncate_text(&row.err, 60))
                                            .size(10.0)
                                            .color(p.err),
                                    );
                                    ui.end_row();
                                }
                            });
                    });
            } else if !state.running {
                ui.label(
                    RichText::new(tr(
                        lang,
                        "результатов нет: выберите каталог, модель и запустите",
                        "no results: load the catalog, pick a model and run",
                    ))
                    .size(10.0)
                    .color(p.faint),
                );
            }
        });
    }

    fn logs(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let lang = self.prefs.lang;
        if self.snap.is_none() {
            self.empty_state(ui, lang);
            return;
        }
        let mut pending: Vec<UiAction> = Vec::new();
        let snap = self.snap.as_ref().unwrap();
        let counts = [
            (
                crate::journal::LogsBranch::Request,
                usize::try_from(self.journal.total).unwrap_or(usize::MAX),
                tr(lang, "Запросы", "Requests"),
            ),
            (
                crate::journal::LogsBranch::Egress,
                self.journal.egress.len(),
                "Egress",
            ),
            (
                crate::journal::LogsBranch::Daemon,
                snap.logs.len(),
                tr(lang, "Демон", "Daemon"),
            ),
        ];
        // Flat section tabs: the tab row is information outside cards, so a
        // hairline and a short accent underline replace the old rounded box.
        ui.horizontal(|ui| {
            ui.spacing_mut().item_spacing.x = 20.0;
            for (branch, count, label) in counts {
                let selected = self.journal.branch == branch;
                let response = ui.add(
                    Button::new(
                        RichText::new(format!("{label}  {count}"))
                            .size(11.5)
                            .color(if selected { p.text } else { p.dim }),
                    )
                    .frame(false)
                    .min_size(egui::vec2(0.0, 23.0)),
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
                    self.journal.branch = branch;
                    self.journal.error = None;
                    self.journal.notice = None;
                }
            }
        });
        let (rule, _) =
            ui.allocate_exact_size(egui::vec2(ui.available_width(), 1.0), Sense::hover());
        ui.painter()
            .rect_filled(rule, CornerRadius::ZERO, p.stroke.gamma_multiply(0.65));
        ui.add_space(7.0);
        match self.journal.branch {
            crate::journal::LogsBranch::Daemon => self.daemon_logs(ui, &mut pending),
            crate::journal::LogsBranch::Request => self.request_journal(ui, &mut pending, &p, lang),
            crate::journal::LogsBranch::Egress => self.egress_journal(ui, &mut pending, &p, lang),
        }
        for action in pending {
            self.dispatch_action(action);
        }
    }

    fn daemon_logs(&mut self, ui: &mut Ui, _pending: &mut Vec<UiAction>) {
        let p = self.palette;
        let lang = self.prefs.lang;
        if self.logs.dirty {
            let snap = self.snap.as_ref().unwrap();
            let mut logs = std::mem::replace(&mut self.logs, LogsState::new());
            logs.refill(&snap.logs);
            ui.ctx().request_repaint();
            self.logs = logs;
        }
        let snap = self.snap.as_ref().unwrap();
        toolbar_surface(ui, &p, |ui| {
            ui.horizontal(|ui| {
                let response = search_field(
                    ui,
                    &p,
                    &mut self.logs.query,
                    tr(lang, "target или текст", "target or message"),
                    "daemon log search",
                    theme::SEARCH_W,
                );
                if response.changed() {
                    self.logs.dirty = true;
                }
                for (filter, ru, en) in [
                    (LevelFilter::All, "Все", "All"),
                    (LevelFilter::Info, "Инфо", "Info"),
                    (LevelFilter::Warn, "Предупр", "Warn"),
                    (LevelFilter::Error, "Ошибки", "Error"),
                ] {
                    if filter_chip(ui, &p, tr(lang, ru, en), self.logs.level == filter, 58.0) {
                        self.logs.level = filter;
                        self.logs.dirty = true;
                    }
                }
                ui.add_space(6.0);
                let follow_label = if self.logs.follow {
                    tr(lang, "Хвост вкл", "Follow on")
                } else {
                    tr(lang, "Хвост", "Follow")
                };
                if filter_chip(ui, &p, follow_label, self.logs.follow, 76.0) {
                    self.logs.follow = !self.logs.follow;
                }
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    ui.label(
                        RichText::new(format!(
                            "{} {} / {}",
                            tr(lang, "показано", "shown"),
                            compact_int(self.logs.filtered.len() as u64),
                            compact_int(snap.logs.len() as u64)
                        ))
                        .size(10.5)
                        .monospace()
                        .color(p.faint),
                    );
                });
            });
        });
        ui.add_space(6.0);
        let row_h = 17.0;
        Frame::new()
            .fill(p.panel)
            .stroke(Stroke::new(1.0, p.stroke))
            .corner_radius(CORNER)
            .inner_margin(Margin::symmetric(10, 8))
            .show(ui, |ui| {
                // A viewport that is not a whole multiple of the row height
                // paints a half row at the bottom edge. Round down so the
                // tail ends on a complete log line.
                let viewport_h = (ui.available_height() - 12.0).max(120.0);
                let viewport_h = ((viewport_h / row_h).floor().max(1.0)) * row_h;
                ScrollArea::vertical()
                    .id_salt("logs-scroll")
                    .auto_shrink([false, false])
                    .max_height(viewport_h)
                    .stick_to_bottom(self.logs.follow)
                    .show_rows(ui, row_h, self.logs.filtered.len(), |ui, range| {
                        for row in range {
                            let Some(entry) = snap.logs.get(self.logs.filtered[row]) else {
                                continue;
                            };
                            log_row(ui, &p, entry, row_h);
                        }
                    });
            });
    }

    fn request_journal(
        &mut self,
        ui: &mut Ui,
        pending: &mut Vec<UiAction>,
        p: &Palette,
        lang: Lang,
    ) {
        // The page is small (limit <= 2000). A local copy gives the table
        // stable references while the search box and level chips mutate
        // JournalState in the same frame.
        let display_rows = self.journal.rows.clone();
        let searched: Vec<&RequestRow> = display_rows
            .iter()
            .filter(|row| journal_matches(row, &self.journal.local_q))
            .collect();
        // Slow is a relative TTFB outlier, not a fixed millisecond wall:
        // the live fleet's healthy first-token latency moves during the day,
        // so a static 2.5 s cutoff marked almost every normal turn slow.
        // Classify against the current page so normal traffic stays white.
        let thresholds = JournalThresholds::from_rows(&display_rows);
        let counts = [
            searched
                .iter()
                .filter(|row| thresholds.level(row) == JournalLevel::Ok)
                .count(),
            searched
                .iter()
                .filter(|row| thresholds.level(row) == JournalLevel::Retry)
                .count(),
            searched
                .iter()
                .filter(|row| thresholds.level(row) == JournalLevel::Warn)
                .count(),
            searched
                .iter()
                .filter(|row| thresholds.level(row) == JournalLevel::Err)
                .count(),
        ];
        toolbar_surface(ui, p, |ui| {
            ui.horizontal(|ui| {
                search_field(
                    ui,
                    p,
                    &mut self.journal.local_q,
                    tr(
                        lang,
                        "модель, провайдер, ошибка, ID",
                        "model, provider, error, id",
                    ),
                    "journal search",
                    theme::SEARCH_W,
                );
                ui.add_space(2.0);
                if journal_level_chip(
                    ui,
                    p,
                    lang,
                    JournalLevel::Ok,
                    counts[0],
                    !self.journal.hide_ok,
                ) {
                    self.journal.hide_ok = !self.journal.hide_ok;
                }
                if journal_level_chip(
                    ui,
                    p,
                    lang,
                    JournalLevel::Retry,
                    counts[1],
                    !self.journal.hide_retry,
                ) {
                    self.journal.hide_retry = !self.journal.hide_retry;
                }
                if journal_level_chip(
                    ui,
                    p,
                    lang,
                    JournalLevel::Warn,
                    counts[2],
                    !self.journal.hide_warn,
                ) {
                    self.journal.hide_warn = !self.journal.hide_warn;
                }
                if journal_level_chip(
                    ui,
                    p,
                    lang,
                    JournalLevel::Err,
                    counts[3],
                    !self.journal.hide_err,
                ) {
                    self.journal.hide_err = !self.journal.hide_err;
                }
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    let clear_label = if self.journal.confirm_clear {
                        tr(lang, "Очистить? ещё раз", "Clear? click again")
                    } else {
                        tr(lang, "Очистить", "Clear")
                    };
                    if ui
                        .add(
                            Button::new(RichText::new(clear_label).size(10.5).color(p.err))
                                .corner_radius(CORNER_SM)
                                .min_size(egui::vec2(0.0, theme::CONTROL_H_SM)),
                        )
                        .clicked()
                    {
                        if self.journal.confirm_clear {
                            self.journal.confirm_clear = false;
                            pending.push(self.journal.clear_action());
                        } else {
                            self.journal.confirm_clear = true;
                        }
                    }
                    if ui
                        .add(
                            Button::new(RichText::new(tr(lang, "Экспорт", "Export")).size(10.5))
                                .corner_radius(CORNER_SM)
                                .min_size(egui::vec2(0.0, 24.0)),
                        )
                        .on_hover_text(tr(
                            lang,
                            "export_logs: путь пишет демон, содержимое копируется",
                            "export_logs: daemon writes the file; content is copied",
                        ))
                        .clicked()
                    {
                        pending.push(self.journal.export_action());
                    }
                    let export_format = egui::ComboBox::from_id_salt("journal-export-format")
                        .width(64.0)
                        .selected_text(&self.journal.export_format)
                        .show_ui(ui, |ui| {
                            for fmt in ["csv", "json"] {
                                ui.selectable_value(
                                    &mut self.journal.export_format,
                                    fmt.to_owned(),
                                    fmt,
                                );
                            }
                        });
                    name_widget(
                        &export_format.response,
                        egui::accesskit::Role::ComboBox,
                        "export format",
                    );
                    if self.journal.loading {
                        ui.spinner();
                    }
                });
            });
            ui.add_space(5.0);
            let mut model_options: Vec<String> = display_rows
                .iter()
                .filter_map(|row| {
                    let model = if row.requested_model.is_empty() {
                        row.model.as_str()
                    } else {
                        row.requested_model.as_str()
                    };
                    (!model.is_empty()).then(|| model.to_owned())
                })
                .collect();
            model_options.sort();
            model_options.dedup();
            let model_label = if self.journal.filters.model.trim().is_empty() {
                tr(lang, "Модель · все", "Model · all").to_owned()
            } else {
                format!(
                    "{} · {}",
                    tr(lang, "Модель", "Model"),
                    truncate_text(&self.journal.filters.model, 18)
                )
            };
            let status_label = match self.journal.filters.status.as_str() {
                "" => tr(lang, "Статус · любой", "Status · any").to_owned(),
                "ok" => tr(lang, "Статус · ok", "Status · ok").to_owned(),
                "error" => tr(lang, "Статус · error", "Status · error").to_owned(),
                other => format!("{} · {}", tr(lang, "Статус", "Status"), other),
            };
            let since_options = journal_since_options(lang);
            let since_label = since_options
                .iter()
                .find(|(value, _)| value == &self.journal.filters.since)
                .map(|(_, label)| format!("{} · {label}", tr(lang, "Дата", "Since")))
                .unwrap_or_else(|| {
                    format!(
                        "{} · {}",
                        tr(lang, "Дата", "Since"),
                        truncate_text(&self.journal.filters.since, 12)
                    )
                });
            ui.horizontal(|ui| {
                let model_filter = egui::ComboBox::from_id_salt("journal-model-filter")
                    .width(168.0)
                    .selected_text(model_label)
                    .show_ui(ui, |ui| {
                        ui.selectable_value(
                            &mut self.journal.filters.model,
                            String::new(),
                            tr(lang, "все модели", "all models"),
                        );
                        for model in &model_options {
                            ui.selectable_value(
                                &mut self.journal.filters.model,
                                model.clone(),
                                model,
                            );
                        }
                    });
                name_widget(
                    &model_filter.response,
                    egui::accesskit::Role::ComboBox,
                    tr(lang, "Фильтр по модели", "Model filter"),
                );
                let status_filter = egui::ComboBox::from_id_salt("journal-status-filter")
                    .width(106.0)
                    .selected_text(status_label)
                    .show_ui(ui, |ui| {
                        for (value, ru, en) in [
                            ("", "любой", "any"),
                            ("ok", "ok", "ok"),
                            ("error", "error", "error"),
                        ] {
                            ui.selectable_value(
                                &mut self.journal.filters.status,
                                value.to_owned(),
                                tr(lang, ru, en),
                            );
                        }
                    });
                name_widget(
                    &status_filter.response,
                    egui::accesskit::Role::ComboBox,
                    tr(lang, "Фильтр по статусу", "Status filter"),
                );
                let since_filter = egui::ComboBox::from_id_salt("journal-since-filter")
                    .width(128.0)
                    .selected_text(since_label)
                    .show_ui(ui, |ui| {
                        for (value, label) in &since_options {
                            ui.selectable_value(
                                &mut self.journal.filters.since,
                                value.clone(),
                                label,
                            );
                        }
                    });
                name_widget(
                    &since_filter.response,
                    egui::accesskit::Role::ComboBox,
                    tr(lang, "Фильтр по дате", "Since filter"),
                );
                let text_search = ui.add(
                    TextEdit::singleline(&mut self.journal.filters.q)
                        .desired_width(154.0)
                        .hint_text(tr(lang, "Текст: trace / error", "Text: trace / error")),
                );
                name_widget(
                    &text_search,
                    egui::accesskit::Role::TextInput,
                    tr(lang, "Поиск по тексту", "Text search"),
                );
                let limit_filter = egui::ComboBox::from_id_salt("journal-limit")
                    .width(86.0)
                    .selected_text(format!(
                        "{} · {}",
                        tr(lang, "Лимит", "Limit"),
                        self.journal.limit
                    ))
                    .show_ui(ui, |ui| {
                        for limit in [50_u32, 100, 200, 500, 1_000] {
                            ui.selectable_value(&mut self.journal.limit, limit, limit.to_string());
                        }
                    });
                name_widget(
                    &limit_filter.response,
                    egui::accesskit::Role::ComboBox,
                    tr(lang, "Лимит строк", "Row limit"),
                );
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if ui
                        .add(
                            Button::new(
                                RichText::new(tr(lang, "Найти", "Query"))
                                    .size(10.5)
                                    .strong()
                                    .color(p.text),
                            )
                            .fill(p.accent.gamma_multiply(0.14))
                            .stroke(Stroke::new(1.0, p.accent.gamma_multiply(0.48)))
                            .corner_radius(CORNER_SM)
                            .min_size(egui::vec2(62.0, 24.0)),
                        )
                        .clicked()
                    {
                        self.journal.offset = 0;
                        self.journal.loading = true;
                        pending.push(self.journal.query_action());
                    }
                    if ui
                        .add(
                            Button::new(
                                RichText::new(tr(lang, "Сбросить", "Reset"))
                                    .size(10.5)
                                    .color(p.dim),
                            )
                            .corner_radius(CORNER_SM)
                            .min_size(egui::vec2(64.0, 24.0)),
                        )
                        .clicked()
                    {
                        self.journal.filters = crate::journal::JournalFilters::default();
                    }
                    if self.journal.loading {
                        ui.spinner();
                    }
                });
            });
            if let Some(err) = &self.journal.error {
                ui.add_space(3.0);
                ui.label(
                    RichText::new(format!("query_requests: {}", truncate_text(err, 200)))
                        .size(10.5)
                        .color(p.err),
                );
            }
            if let Some(notice) = &self.journal.export_notice {
                ui.add_space(3.0);
                ui.label(RichText::new(notice).size(10.5).color(p.info));
            }
            if let Some(notice) = &self.journal.notice {
                ui.add_space(3.0);
                ui.label(RichText::new(notice).size(10.5).color(p.warn));
            }
        });
        ui.add_space(5.0);
        let visible: Vec<&RequestRow> = searched
            .iter()
            .copied()
            .filter(|row| match thresholds.level(row) {
                JournalLevel::Ok => !self.journal.hide_ok,
                JournalLevel::Retry => !self.journal.hide_retry,
                JournalLevel::Warn => !self.journal.hide_warn,
                JournalLevel::Err => !self.journal.hide_err,
            })
            .collect();
        journal_ribbon(ui, p, lang, &visible, thresholds);
        let rows = visible;
        ui.scope(|ui| {
            ui.set_min_width(ui.available_width());
            ui.set_max_width(ui.available_width());
            // Sticky header: it lives outside the vertical scroller, so
            // the column names stay put while rows scroll underneath.
            // Widths are rebalanced at 1280: the old 64/82/638/118/68/78/52
            // layout gave MODEL 638 px and left every numeric header
            // left-aligned in an otherwise numeric table.
            let table_w = ui.available_width().max(640.0);
            let fixed = 62.0 + 74.0 + 124.0 + 78.0 + 132.0 + 56.0 + 64.0 + 66.0 + 44.0;
            let widths: [f32; 10] = [
                62.0,
                74.0,
                (table_w - fixed).max(180.0),
                124.0,
                78.0,
                132.0,
                56.0,
                64.0,
                66.0,
                44.0,
            ];
            let total_w: f32 = widths.iter().sum();
            Frame::new()
                .fill(p.panel_alt)
                .stroke(Stroke::new(1.0, p.stroke))
                .corner_radius(CORNER_SM)
                .inner_margin(Margin::symmetric(0, 5))
                .show(ui, |ui| {
                    ui.set_min_width(total_w);
                    ui.horizontal(|ui| {
                        ui.spacing_mut().item_spacing.x = 0.0;
                        for (i, label) in [
                            tr(lang, "ВРЕМЯ", "TIME"),
                            tr(lang, "СТАТУС", "STATUS"),
                            tr(lang, "МОДЕЛЬ", "MODEL"),
                            tr(lang, "ПРОВАЙДЕР", "PROVIDER"),
                            tr(lang, "ЛИНИЯ", "LANE"),
                            "IP",
                            tr(lang, "ДЛИТ.", "DUR."),
                            tr(lang, "ТОКЕНЫ", "TOKENS"),
                            tr(lang, "ТОК/С", "TOK/S"),
                            "HTTP",
                        ]
                        .into_iter()
                        .enumerate()
                        {
                            if i >= 6 {
                                journal_cell_right(ui, widths[i], |ui| {
                                    ui.label(mono(label, 9.5, p.dim));
                                });
                            } else {
                                journal_cell(ui, widths[i], |ui| {
                                    ui.label(mono(label, 9.5, p.dim));
                                });
                            }
                        }
                    });
                });
            ui.add_space(2.0);
            // Request rows are fixed-height instruments. Rounding the inner
            // viewport down to whole rows prevents the half-row that was
            // painted under the pager, and keeps the scrollbar at one bar per
            // table instead of a clipped row plus a page bar.
            const REQUEST_ROW_H: f32 = 28.0;
            // Keep the exact viewport height: the next row is clipped at the
            // table edge instead of vanishing behind whole-row rounding.
            let viewport_h = (ui.available_height() - 38.0).max(REQUEST_ROW_H * 2.0);
            ScrollArea::vertical()
                .id_salt("request-journal-scroll")
                .max_height(viewport_h)
                .auto_shrink([false, false])
                .scroll_bar_visibility(egui::scroll_area::ScrollBarVisibility::AlwaysVisible)
                .show_rows(ui, REQUEST_ROW_H, rows.len(), |ui, range| {
                    ui.spacing_mut().item_spacing.y = 0.0;
                    for row_index in range {
                        let row = rows[row_index];
                        let level = thresholds.level(row);
                        let row_response = ui.allocate_ui_with_layout(
                            egui::vec2(total_w, REQUEST_ROW_H),
                            Layout::left_to_right(Align::Center),
                            |ui| {
                                ui.spacing_mut().item_spacing.x = 0.0;
                                journal_cell(ui, widths[0], |ui| {
                                    if ui
                                        .link(mono(&journal_time(row), 10.0, p.dim))
                                        .on_hover_text(row.time_label())
                                        .clicked()
                                    {
                                        pending.push(UiAction::RequestDetail { id: row.id });
                                    }
                                });
                                journal_cell(ui, widths[1], |ui| {
                                    let status = journal_status_chip(ui, p, lang, row, level);
                                    if status.clicked() {
                                        pending.push(UiAction::RequestDetail { id: row.id });
                                    }
                                });
                                journal_cell(ui, widths[2], |ui| {
                                    let model = if row.requested_model.is_empty() {
                                        row.model.as_str()
                                    } else {
                                        row.requested_model.as_str()
                                    };
                                    ui.label(mono(&truncate_text(model, 42), 10.0, p.text))
                                        .on_hover_text(format!(
                                            "{}\nid {}\nlane {}\nip {}\nacc {}",
                                            row.model,
                                            row.id,
                                            row.lane_id,
                                            row.public_ip,
                                            row.account
                                        ));
                                });
                                journal_cell(ui, widths[3], |ui| {
                                    let provider = if row.provider.is_empty() {
                                        "—"
                                    } else {
                                        row.provider.as_str()
                                    };
                                    ui.add(Label::new(mono(provider, 10.0, p.dim)).truncate())
                                        .on_hover_text(provider);
                                });
                                journal_cell(ui, widths[4], |ui| {
                                    let lane = if row.lane_id.is_empty() {
                                        "—"
                                    } else {
                                        row.lane_id.as_str()
                                    };
                                    ui.add(Label::new(mono(lane, 9.5, p.faint)).truncate())
                                        .on_hover_text(lane);
                                });
                                journal_cell(ui, widths[5], |ui| {
                                    let ip = if row.public_ip.is_empty() {
                                        "—"
                                    } else {
                                        row.public_ip.as_str()
                                    };
                                    ui.add(Label::new(mono(ip, 9.5, p.dim)).truncate())
                                        .on_hover_text(format!(
                                            "{}\n{}",
                                            row.public_ip, row.group64
                                        ));
                                });
                                journal_cell_right(ui, widths[6], |ui| {
                                    let duration = row.duration_ms.max(row.waited_ms.max(0) as u64);
                                    ui.label(mono(
                                        &human_ms(duration),
                                        10.0,
                                        match level {
                                            JournalLevel::Warn => p.dim,
                                            JournalLevel::Err => p.err,
                                            _ => p.faint,
                                        },
                                    ));
                                });
                                journal_cell_right(ui, widths[7], |ui| {
                                    let tokens = row.prompt.saturating_add(row.completion);
                                    ui.label(mono(
                                        &if tokens > 0 {
                                            compact_int(tokens)
                                        } else {
                                            "—".to_owned()
                                        },
                                        10.0,
                                        p.dim,
                                    ));
                                });
                                journal_cell_right(ui, widths[8], |ui| {
                                    let tps = journal_tokens_per_sec(row)
                                        .map(|value| format!("{value:.1}"))
                                        .unwrap_or_else(|| "—".to_owned());
                                    ui.label(mono(&tps, 10.0, p.dim)).on_hover_text(format!(
                                        "output tokens/sec · {} tok / {} gen ms (ttfb {} ms)",
                                        row.completion,
                                        journal_generation_ms(row),
                                        row.ttfb_ms
                                    ));
                                });
                                journal_cell_right(ui, widths[9], |ui| {
                                    let http = if row.http_status > 0 {
                                        row.http_status.to_string()
                                    } else {
                                        "—".to_owned()
                                    };
                                    let color = if row.http_status == 0 {
                                        p.faint
                                    } else if (200..300).contains(&row.http_status) {
                                        p.ok
                                    } else if row.http_status == 429 {
                                        p.warn
                                    } else {
                                        p.err
                                    };
                                    badge(ui, p, &http, color).on_hover_text(
                                        if row.error.is_empty() {
                                            row.status.clone()
                                        } else {
                                            row.error.clone()
                                        },
                                    );
                                });
                            },
                        );
                        let line = egui::Rect::from_min_max(
                            egui::pos2(
                                row_response.response.rect.left(),
                                row_response.response.rect.bottom() - 1.0,
                            ),
                            egui::pos2(
                                row_response.response.rect.right(),
                                row_response.response.rect.bottom(),
                            ),
                        );
                        ui.painter().rect_filled(
                            line,
                            CornerRadius::ZERO,
                            p.stroke.gamma_multiply(0.35),
                        );
                    }
                });
        });
        let shown = rows.len() as u32;
        let snapshot = self.journal.source == crate::journal::JournalSource::Snapshot;
        let first_shown = if shown == 0 {
            0
        } else {
            self.journal.offset + 1
        };
        let last_shown = self.journal.offset + shown;
        ui.add_space(4.0);
        ui.horizontal(|ui| {
            ui.label(
                RichText::new(format!(
                    "{} · {}",
                    rows_label(lang, shown as usize),
                    if snapshot {
                        tr(
                            lang,
                            "последние из снимка; пагинация через Найти",
                            "latest snapshot rows; use Query to paginate",
                        )
                    } else {
                        tr(lang, "прокрутите список", "scroll the list")
                    }
                ))
                .size(9.5)
                .monospace()
                .color(p.faint),
            );
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                // Keep the last page counter off the window scrollbar; the
                // previous row ended under it and the final digit was cut.
                ui.add_space(10.0);
                if ui
                    .add_enabled(self.journal.can_next(), Button::new("›"))
                    .on_hover_text(tr(lang, "следующая страница", "next page"))
                    .clicked()
                {
                    self.journal.next_page();
                    self.journal.loading = true;
                    pending.push(self.journal.query_action());
                }
                let counter = if snapshot {
                    format!(
                        "{} {} / {}",
                        tr(lang, "последние", "latest"),
                        shown,
                        self.journal.total
                    )
                } else {
                    format!("{}–{} / {}", first_shown, last_shown, self.journal.total)
                };
                ui.label(RichText::new(counter).size(9.5).monospace().color(p.dim));
                if ui
                    .add_enabled(self.journal.can_prev(), Button::new("‹"))
                    .on_hover_text(tr(lang, "предыдущая страница", "previous page"))
                    .clicked()
                {
                    self.journal.prev_page();
                    self.journal.loading = true;
                    pending.push(self.journal.query_action());
                }
            });
        });
        if let Some(detail) = &self.journal.detail {
            let mut close = false;
            egui::Window::new(format!(
                "{} #{}",
                tr(lang, "Детали запроса", "Request detail"),
                detail.id
            ))
            .collapsible(false)
            .resizable(true)
            .default_width(720.0)
            .show(ui.ctx(), |ui| {
                egui::Grid::new("request-detail-meta")
                    .num_columns(2)
                    .spacing([12.0, 4.0])
                    .show(ui, |ui| {
                        ui.label("ts");
                        ui.label(mono(&detail.ts, 10.5, p.text));
                        ui.end_row();
                        ui.label(tr(lang, "Модель", "Model"));
                        ui.label(mono(
                            &format!("{} ← {}", detail.model, detail.requested_model),
                            10.5,
                            p.text,
                        ));
                        ui.end_row();
                        ui.label(tr(lang, "Провайдер", "Provider"));
                        ui.label(mono(&detail.provider, 10.5, p.dim));
                        ui.end_row();
                        ui.label(tr(lang, "Статус", "Status"));
                        ui.label(mono(
                            &format!("{} / HTTP {}", detail.status, detail.http_status),
                            10.5,
                            if detail.http_status >= 400 {
                                p.err
                            } else {
                                p.ok
                            },
                        ));
                        ui.end_row();
                        ui.label("duration");
                        ui.label(mono(&format!("{} ms", detail.duration_ms), 10.5, p.dim));
                        ui.end_row();
                        ui.label("error");
                        ui.label(
                            RichText::new(truncate_text(&detail.error, 120))
                                .size(10.5)
                                .color(p.err),
                        );
                        ui.end_row();
                    });
                ui.add_space(6.0);
                ui.label(
                    RichText::new(tr(lang, "Попытки", "Attempts"))
                        .size(11.5)
                        .strong()
                        .color(p.text),
                );
                egui::Grid::new("request-detail-attempts")
                    .num_columns(7)
                    .spacing([10.0, 4.0])
                    .striped(true)
                    .show(ui, |ui| {
                        table_head(
                            ui,
                            p,
                            &["#", "provider", "lane", "HTTP", "wait", "retry", "error"],
                        );
                        for attempt in &detail.attempts {
                            ui.label(mono(&attempt.attempt.to_string(), 10.0, p.dim));
                            ui.label(mono(&attempt.provider, 10.0, p.dim));
                            ui.label(mono(&attempt.lane, 10.0, p.faint));
                            ui.label(mono(&attempt.status.to_string(), 10.0, p.dim));
                            ui.label(mono(&format!("{}ms", attempt.waited_ms), 10.0, p.faint));
                            ui.label(mono(&format!("{}ms", attempt.retry_ms), 10.0, p.faint));
                            ui.label(
                                RichText::new(truncate_text(&attempt.error, 70))
                                    .size(10.0)
                                    .color(p.err),
                            );
                            ui.end_row();
                        }
                        if detail.attempts.is_empty() {
                            ui.label(tr(lang, "попытки не пришли", "no attempts in payload"));
                            ui.end_row();
                        }
                    });
                ui.add_space(6.0);
                ui.label(
                    RichText::new(tr(lang, "Upstream-события", "Upstream events"))
                        .size(11.5)
                        .strong()
                        .color(p.text),
                );
                for event in &detail.upstream {
                    ui.label(
                        RichText::new(format!(
                            "{}  {}  HTTP {}  {}",
                            event.ts, event.kind, event.status, event.message
                        ))
                        .size(10.0)
                        .monospace()
                        .color(p.dim),
                    );
                }
                if detail.upstream.is_empty() {
                    ui.label(
                        RichText::new(tr(lang, "событий нет", "no events"))
                            .size(10.0)
                            .color(p.faint),
                    );
                }
                ui.add_space(6.0);
                ui.collapsing(tr(lang, "Сырой JSON", "Raw JSON"), |ui| {
                    let mut raw = serde_json::to_string_pretty(&detail.raw)
                        .unwrap_or_else(|_| detail.raw.to_string());
                    ui.add(
                        TextEdit::multiline(&mut raw)
                            .desired_rows(10)
                            .desired_width(f32::INFINITY)
                            .font(egui::TextStyle::Monospace),
                    );
                });
                if ui.button(tr(lang, "Закрыть", "Close")).clicked() {
                    close = true;
                }
            });
            if close {
                self.journal.detail = None;
            }
        }
        if let Some(err) = &self.journal.detail_error {
            ui.label(
                RichText::new(format!("request_detail: {}", truncate_text(err, 200)))
                    .size(10.5)
                    .color(p.err),
            );
        }
    }

    fn egress_journal(
        &mut self,
        ui: &mut Ui,
        pending: &mut Vec<UiAction>,
        p: &Palette,
        lang: Lang,
    ) {
        Frame::new()
            .fill(p.panel)
            .stroke(Stroke::new(1.0, p.stroke))
            .corner_radius(CORNER)
            .inner_margin(Margin::symmetric(10, 8))
            .show(ui, |ui| {
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(tr(lang, "С даты", "Since"))
                            .size(10.5)
                            .color(p.dim),
                    );
                    let since = TextEdit::singleline(&mut self.journal.filters.since)
                        .desired_width(150.0)
                        .hint_text("2026-12-11");
                    name_widget(
                        &ui.add(since),
                        egui::accesskit::Role::TextInput,
                        "egress since",
                    );
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if ui
                            .add_enabled(
                                self.journal.egress_loaded,
                                Button::new(tr(lang, "Экспорт", "Export")),
                            )
                            .clicked()
                        {
                            pending.push(self.journal.export_action());
                        }
                        if ui
                            .button(tr(lang, "Загрузить egress", "Load egress"))
                            .clicked()
                        {
                            self.journal.loading = true;
                            pending.push(self.journal.egress_query_action());
                        }
                        if self.journal.loading {
                            ui.spinner();
                        }
                    });
                });
            });
        if let Some(err) = &self.journal.egress_error {
            ui.add_space(3.0);
            ui.label(
                RichText::new(format!("query_egress: {}", truncate_text(err, 200)))
                    .size(10.5)
                    .color(p.err),
            );
        }
        if let Some(notice) = &self.journal.export_notice {
            ui.add_space(3.0);
            ui.label(RichText::new(notice).size(10.5).color(p.info));
        }
        ui.add_space(6.0);
        if !self.journal.egress_loaded {
            if let Some(snap) = self.snap.as_ref() {
                if !snap.egress.is_empty() {
                    self.journal.egress = snap.egress.clone();
                    self.journal.egress_loaded = true;
                }
            }
        }
        let rows = self.journal.egress.clone();
        if rows.is_empty() {
            // A centered hero left a 140 px hole above the card and another
            // empty band inside it. A compact left-aligned status panel says
            // the same thing without pretending the page is empty.
            card(ui, p, |ui| {
                ui.horizontal(|ui| {
                    ui.vertical(|ui| {
                        ui.label(
                            mono(
                                &format!(
                                    "AI-ROUTER · {}",
                                    tr(lang, "EGRESS-ЖУРНАЛ", "EGRESS JOURNAL")
                                ),
                                9.5,
                                p.accent,
                            )
                            .strong(),
                        );
                        ui.add_space(5.0);
                        ui.label(
                            RichText::new(if self.journal.egress_loaded {
                                tr(
                                    lang,
                                    "За этот период событий нет",
                                    "No events in this window",
                                )
                            } else {
                                tr(
                                    lang,
                                    "Журнал egress не загружен",
                                    "Egress journal is not loaded",
                                )
                            })
                            .size(14.5)
                            .strong()
                            .color(p.text),
                        );
                        ui.add_space(3.0);
                        ui.label(
                            RichText::new(if self.journal.egress_loaded {
                                tr(
                                    lang,
                                    "Прокси не переключались и деградаций не было.",
                                    "No proxy switches or degradations were recorded.",
                                )
                            } else {
                                tr(
                                    lang,
                                    "Здесь видны переключения прокси, 429 и деградации каналов. Загрузите окно кнопкой выше.",
                                    "Proxy switches, 429s and lane degradations appear here. Load a window with the button above.",
                                )
                            })
                            .size(10.5)
                            .color(p.faint),
                        );
                    });
                    if self.journal.egress_loaded {
                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            ui.label(mono(tr(lang, "0 событий", "0 events"), 10.0, p.faint));
                        });
                    }
                });
            });
            return;
        }
        Frame::new()
            .fill(p.panel)
            .stroke(Stroke::new(1.0, p.stroke))
            .corner_radius(CORNER)
            .inner_margin(Margin::symmetric(14, 10))
            .show(ui, |ui| {
                ui.set_min_width(ui.available_width());
                ui.set_max_width(ui.available_width());
                let table_w = (ui.available_width() - 8.0).max(640.0);
                // MS belongs to the numeric rail, HTTP is its own scannable
                // column so a 429 badge is not buried inside the detail text.
                let fixed = 92.0 + 72.0 + 160.0 + 210.0 + 56.0 + 58.0 + 14.0;
                let widths = [
                    92.0,
                    72.0,
                    160.0,
                    210.0,
                    56.0,
                    58.0,
                    (table_w - fixed - 14.0).max(150.0),
                ];
                Frame::new()
                    .fill(p.panel_alt)
                    .stroke(Stroke::new(1.0, p.stroke))
                    .corner_radius(CORNER_SM)
                    .inner_margin(Margin::symmetric(0, 5))
                    .show(ui, |ui| {
                        ui.set_min_width(table_w);
                        ui.horizontal(|ui| {
                            ui.spacing_mut().item_spacing.x = 0.0;
                            for (i, col) in [
                                tr(lang, "ВРЕМЯ", "TIME"),
                                tr(lang, "ТИП", "KIND"),
                                tr(lang, "ПРОКСИ", "PROXY"),
                                tr(lang, "СОБЫТИЕ", "EVENT"),
                                "MS",
                                "HTTP",
                                tr(lang, "ДЕТАЛИ", "DETAIL"),
                            ]
                            .into_iter()
                            .enumerate()
                            {
                                if i == 4 {
                                    journal_cell_right(ui, widths[i], |ui| {
                                        ui.label(mono(col, 9.5, p.dim));
                                    });
                                } else {
                                    journal_cell(ui, widths[i], |ui| {
                                        ui.label(mono(col, 9.5, p.dim));
                                    });
                                }
                                if i == 4 {
                                    ui.add_space(14.0);
                                }
                            }
                        });
                    });
                ui.add_space(2.0);
                for row in &rows {
                    ui.horizontal(|ui| {
                        ui.spacing_mut().item_spacing.x = 0.0;
                        journal_cell(ui, widths[0], |ui| {
                            ui.label(mono(&compact_timestamp(&row.ts), 10.0, p.dim));
                        });
                        journal_cell(ui, widths[1], |ui| {
                            ui.label(mono(&row.kind, 10.0, p.info));
                        });
                        journal_cell(ui, widths[2], |ui| {
                            ui.label(mono(&row.proxy, 10.0, p.dim));
                        });
                        journal_cell(ui, widths[3], |ui| {
                            ui.add(
                                Label::new(
                                    RichText::new(truncate_text(&row.message, 80))
                                        .size(10.0)
                                        .color(p.text),
                                )
                                .truncate(),
                            )
                            .on_hover_text(&row.message);
                        });
                        journal_cell_right(ui, widths[4], |ui| {
                            ui.label(mono(
                                &row.latency_ms
                                    .map(|value| format!("{value}"))
                                    .unwrap_or_else(|| "—".to_owned()),
                                10.0,
                                p.faint,
                            ));
                        });
                        ui.add_space(14.0);
                        let detail = format!("{} · {}", row.provider, row.ip);
                        let status_color = if (200..300).contains(&row.status) {
                            p.ok
                        } else if row.status == 429 {
                            p.warn
                        } else {
                            p.err
                        };
                        journal_cell(ui, widths[5], |ui| {
                            badge(ui, p, &row.status.to_string(), status_color);
                        });
                        journal_cell(ui, widths[6], |ui| {
                            ui.add(
                                Label::new(
                                    RichText::new(&detail).size(9.5).monospace().color(p.faint),
                                )
                                .truncate(),
                            )
                            .on_hover_text(detail);
                        });
                    });
                }
            });
    }

    fn usage(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let lang = self.prefs.lang;
        if self.snap.is_none() {
            self.empty_state(ui, lang);
            return;
        }
        let mut pending: Vec<UiAction> = Vec::new();
        if !self.usage.requested_once && !self.usage.loading {
            self.usage.requested_once = true;
            self.usage.loading = true;
            pending.push(self.usage.analytics_action());
            pending.push(self.usage.daily_action());
        }
        let payload = self.usage.view(self.snap.as_ref());
        ui.horizontal(|ui| {
            ui.spacing_mut().item_spacing.x = 5.0;
            ui.label(
                RichText::new(tr(lang, "ОКНО", "WINDOW"))
                    .size(9.0)
                    .monospace()
                    .color(p.faint),
            );
            for days in [7_u32, 30, 90, 180, 365] {
                let label = if matches!(lang, Lang::Ru) {
                    format!("{days} дн")
                } else {
                    format!("{days}d")
                };
                if filter_chip(ui, &p, &label, self.usage.selected_days == days, 49.0) {
                    self.usage.select_days(days);
                    self.usage.requested_once = false;
                    self.usage.error = None;
                }
            }
            ui.add_space(4.0);
            let (rule, _) = ui.allocate_exact_size(Vec2::new(1.0, 16.0), Sense::hover());
            ui.painter().rect_filled(rule, CornerRadius::ZERO, p.stroke);
            ui.add_space(4.0);
            ui.label(
                RichText::new(tr(lang, "МЕТРИКА", "METRIC"))
                    .size(9.0)
                    .monospace()
                    .color(p.faint),
            );
            for metric in [
                UsageMetric::Requests,
                UsageMetric::Tokens,
                UsageMetric::Spend,
            ] {
                if filter_chip(
                    ui,
                    &p,
                    metric.label(lang),
                    self.usage.metric == metric,
                    61.0,
                ) {
                    self.usage.metric = metric;
                }
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                if ui
                    .add(
                        Button::new(
                            RichText::new(tr(lang, "Обновить", "Refresh"))
                                .size(10.5)
                                .color(p.dim),
                        )
                        .fill(p.panel_alt)
                        .stroke(Stroke::new(1.0, p.stroke))
                        .corner_radius(CORNER_SM)
                        .min_size(Vec2::new(0.0, 25.0)),
                    )
                    .on_hover_text(tr(
                        lang,
                        "usage_analytics + daily_usage",
                        "usage_analytics + daily_usage",
                    ))
                    .clicked()
                {
                    self.usage.requested_once = false;
                }
                if self.usage.loading {
                    ui.spinner();
                }
            });
            if let Some(err) = &self.usage.error {
                ui.label(
                    RichText::new(truncate_text(err, 180))
                        .size(10.0)
                        .color(p.err),
                );
            }
        });
        if !payload.backend_loaded {
            let note = if self.usage.loading {
                format!(
                    "{} · {} {}",
                    tr(lang, "загружаю аналитику", "loading analytics"),
                    self.usage.selected_days,
                    tr(lang, "дн", "d")
                )
            } else {
                format!(
                    "{} {} · {}",
                    tr(
                        lang,
                        "снимок показывает 90 дн; для окна",
                        "snapshot shows 90d; for"
                    ),
                    self.usage.selected_days,
                    tr(lang, "нажмите Обновить", "press Refresh")
                )
            };
            ui.label(RichText::new(note).size(9.5).color(p.warn));
        }
        ui.add_space(6.0);
        let totals = &payload.totals;
        let total_tokens = totals.total_tokens();
        let window = if payload.window_days > 0 {
            payload.window_days
        } else {
            self.usage.selected_days
        };
        let window = if !payload.backend_loaded {
            window.min(90)
        } else {
            window
        };
        // `usage_days` groups by calendar day and omits idle days. That is not
        // a truncated server response: ten active days in a 90-day window is a
        // correct series, so label active days instead of warning that the
        // server returned only ten rows.
        let active_days = payload.days.len() as u32;
        ui.columns(4, |cols| {
            kpi(
                &mut cols[0],
                &p,
                tr(lang, "Запросы", "Requests"),
                &compact_int(totals.requests.max(0) as u64),
                &format!(
                    "{window} {} · {active_days} {}",
                    tr(lang, "дней", "days"),
                    tr(lang, "активных", "active")
                ),
                p.text,
            );
            kpi(
                &mut cols[1],
                &p,
                tr(lang, "Токены", "Tokens"),
                &compact_int(total_tokens),
                &format!(
                    "{} {} · {} {}",
                    tr(lang, "вх", "in"),
                    compact_int(totals.prompt.max(0) as u64),
                    tr(lang, "вых", "out"),
                    compact_int(totals.completion.max(0) as u64)
                ),
                p.text,
            );
            kpi(
                &mut cols[2],
                &p,
                tr(lang, "Расход", "Spend"),
                &money(totals.cost_cents.max(0) as u64),
                &format!(
                    "{} {} / {} {}",
                    tr(lang, "кэш-чтение", "cache read"),
                    compact_int(totals.cache_read.max(0) as u64),
                    tr(lang, "запись", "write"),
                    compact_int(totals.cache_write.max(0) as u64)
                ),
                p.text,
            );
            kpi(
                &mut cols[3],
                &p,
                tr(lang, "Ошибки", "Errors"),
                &compact_int(totals.errors.max(0) as u64),
                &format!(
                    "{:.1}% {}",
                    if totals.requests > 0 {
                        totals.errors as f32 * 100.0 / totals.requests as f32
                    } else {
                        0.0
                    },
                    tr(lang, "от запросов", "of requests")
                ),
                if totals.errors == 0 { p.ok } else { p.err },
            );
        });
        ui.add_space(8.0);
        let first_day = payload
            .days
            .first()
            .map(|day| day.day.clone())
            .unwrap_or_default();
        let last_day = payload
            .days
            .last()
            .map(|day| day.day.clone())
            .unwrap_or_default();
        let series = UsageState::metric_series(&payload, self.usage.metric);
        let peak = series.iter().copied().fold(0.0_f64, f64::max);
        let mean = if series.is_empty() {
            0.0
        } else {
            series.iter().sum::<f64>() / series.len() as f64
        };
        let peak_index = series
            .iter()
            .enumerate()
            .max_by(|a, b| a.1.partial_cmp(b.1).unwrap_or(std::cmp::Ordering::Equal))
            .map(|(index, _)| index)
            .unwrap_or(0);
        let peak_day = payload
            .days
            .get(peak_index)
            .map(|day| day.day.as_str())
            .unwrap_or("");
        let active_count = payload
            .days
            .iter()
            .filter(|day| {
                day.requests > 0
                    || day.prompt > 0
                    || day.completion > 0
                    || day.cache_read > 0
                    || day.cache_write > 0
                    || day.cost_cents > 0
            })
            .count();
        let mix = [
            (tr(lang, "Вход", "Input"), totals.prompt.max(0), p.text),
            (
                tr(lang, "Выход", "Output"),
                totals.completion.max(0),
                p.accent,
            ),
            (
                tr(lang, "Кэш-чтение", "Cache read"),
                totals.cache_read.max(0),
                p.ok,
            ),
            (
                tr(lang, "Кэш-запись", "Cache write"),
                totals.cache_write.max(0),
                p.warn,
            ),
        ];
        let mix_total = mix.iter().map(|(_, value, _)| *value).sum::<i64>().max(1);
        let hint = if payload.days.is_empty() {
            tr(lang, "нет активных дней", "no active days").to_owned()
        } else {
            format!(
                "{} · {} {} · {} → {}",
                self.usage.metric.label(lang),
                active_days,
                tr(lang, "активных дней", "active days"),
                first_day,
                last_day
            )
        };
        ui.horizontal_top(|ui| {
            ui.spacing_mut().item_spacing.x = 8.0;
            let total_w = ui.available_width();
            let right_w = 268.0_f32.min((total_w * 0.34).max(236.0));
            let left_w = (total_w - right_w - 8.0).max(420.0);
            ui.allocate_ui_with_layout(
                Vec2::new(left_w, 0.0),
                Layout::top_down(Align::Min),
                |ui| {
                    ui.set_width(left_w);
                    card(ui, &p, |ui| {
                        section(
                            ui,
                            &p,
                            tr(lang, "Использование по дням", "Usage over time"),
                            &hint,
                        );
                        usage_main_chart(
                            ui,
                            &p,
                            lang,
                            &payload.days,
                            &series,
                            self.usage.metric,
                            202.0,
                        );
                    });
                },
            );
            ui.allocate_ui_with_layout(
                Vec2::new(right_w, 0.0),
                Layout::top_down(Align::Min),
                |ui| {
                    ui.set_width(right_w);
                    card(ui, &p, |ui| {
                        ui.spacing_mut().item_spacing.y = 0.0;
                        ui.set_min_height(228.0);
                        section(
                            ui,
                            &p,
                            tr(lang, "Структура", "Breakdown"),
                            tr(lang, "доли токенов", "token mix"),
                        );
                        for (label, value, color) in mix {
                            let value = value.max(0);
                            let frac = (value as f32 / mix_total as f32).clamp(0.0, 1.0);
                            ui.horizontal(|ui| {
                                ui.label(RichText::new(label).size(10.5).color(p.dim));
                                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                    ui.label(
                                        RichText::new(format!(
                                            "{} · {:.0}%",
                                            compact_int(value as u64),
                                            frac * 100.0
                                        ))
                                        .size(10.0)
                                        .monospace()
                                        .color(p.text),
                                    );
                                });
                            });
                            ui.add_space(2.0);
                            let (track, _) = ui.allocate_exact_size(
                                Vec2::new(ui.available_width(), 4.0),
                                Sense::hover(),
                            );
                            ui.painter().rect_filled(track, CornerRadius::same(2), p.bg);
                            if frac > 0.0 {
                                ui.painter().rect_filled(
                                    egui::Rect::from_min_size(
                                        track.min,
                                        Vec2::new(track.width() * frac, 4.0),
                                    ),
                                    CornerRadius::same(2),
                                    color,
                                );
                            }
                            ui.add_space(4.0);
                        }
                        hline(ui, &p);
                        kv_wide(
                            ui,
                            &p,
                            tr(lang, "Пик", "Peak"),
                            &if series.is_empty() {
                                "—".to_owned()
                            } else {
                                format!(
                                    "{} · {}",
                                    format_usage_metric(peak, self.usage.metric),
                                    peak_day
                                )
                            },
                        );
                        kv_wide(
                            ui,
                            &p,
                            tr(lang, "Среднее", "Mean"),
                            &if series.is_empty() {
                                "—".to_owned()
                            } else {
                                format!(
                                    "{}/{}",
                                    format_usage_metric(mean, self.usage.metric),
                                    tr(lang, "день", "day")
                                )
                            },
                        );
                        kv_wide(
                            ui,
                            &p,
                            tr(lang, "Активных дней", "Active days"),
                            &active_count.to_string(),
                        );
                    });
                },
            );
        });
        ui.add_space(8.0);
        flat(ui, &p, |ui| {
            section(
                ui,
                &p,
                tr(lang, "По моделям", "Per model"),
                &format!(
                    "{} {} · {}",
                    payload.models.len(),
                    tr(lang, "строк", "rows"),
                    tr(lang, "топ по расходу", "top by spend")
                ),
            );
            if payload.models.is_empty() {
                ui.label(
                    RichText::new(tr(lang, "строк по моделям нет", "no per-model rows"))
                        .size(11.0)
                        .color(p.warn),
                );
            } else {
                let gap = 8.0;
                let fixed = 148.0 + 82.0 + 94.0 + 76.0 + 86.0 + 88.0;
                let model_w = (ui.available_width() - 12.0 - fixed - gap * 6.0).max(150.0);
                let widths = [model_w, 148.0, 82.0, 94.0, 76.0, 86.0, 88.0];
                let total_cost = payload
                    .models
                    .iter()
                    .map(|row| row.cost_cents.max(0))
                    .sum::<i64>()
                    .max(1);
                egui::Grid::new("usage-models-grid")
                    .num_columns(7)
                    .spacing([gap, 4.0])
                    .striped(true)
                    .show(ui, |ui| {
                        for (index, (width, label)) in widths
                            .iter()
                            .zip([
                                tr(lang, "Модель", "Model"),
                                tr(lang, "Провайдер", "Provider"),
                                tr(lang, "Запросы", "Requests"),
                                tr(lang, "Токены", "Tokens"),
                                tr(lang, "Ошибки", "Errors"),
                                tr(lang, "Доля", "Share"),
                                tr(lang, "Расход", "Cost"),
                            ])
                            .enumerate()
                        {
                            table_cell_text(ui, *width, index >= 2, label, 10.0, p.faint);
                        }
                        ui.end_row();
                        for row in &payload.models {
                            table_cell_text(ui, widths[0], false, &row.model, 10.5, p.text);
                            table_cell_text(ui, widths[1], false, &row.provider, 10.5, p.dim);
                            table_cell_text(
                                ui,
                                widths[2],
                                true,
                                &compact_int(row.requests.max(0) as u64),
                                10.5,
                                p.text,
                            );
                            let tokens = if row.total > 0 {
                                row.total.max(0) as u64
                            } else {
                                row.prompt.max(0).saturating_add(row.completion.max(0)) as u64
                            };
                            table_cell_text(ui, widths[3], true, &compact_int(tokens), 10.5, p.dim);
                            table_cell_text(
                                ui,
                                widths[4],
                                true,
                                &compact_int(row.errors.max(0) as u64),
                                10.5,
                                if row.errors > 0 { p.err } else { p.faint },
                            );
                            table_share_cell(
                                ui,
                                &p,
                                widths[5],
                                row.cost_cents.max(0) as f32 / total_cost as f32,
                            );
                            table_cell_text(
                                ui,
                                widths[6],
                                true,
                                &money(row.cost_cents.max(0) as u64),
                                10.5,
                                p.dim,
                            );
                            ui.end_row();
                        }
                    });
            }
        });
        ui.add_space(10.0);
        flat(ui, &p, |ui| {
            section(
                ui,
                &p,
                tr(lang, "По провайдерам", "Per provider"),
                &format!(
                    "{} {} · {}",
                    payload.providers.len(),
                    tr(lang, "строк", "rows"),
                    tr(lang, "топ по расходу", "top by spend")
                ),
            );
            if payload.providers.is_empty() {
                ui.label(
                    RichText::new(tr(lang, "строк по провайдерам нет", "no per-provider rows"))
                        .size(11.0)
                        .color(p.warn),
                );
            } else {
                // Keep the provider table on the model table's metric grid:
                // its first cell spans model + provider, so Запросы/Токены/
                // Ошибки/Расход land on exactly the same right edges.
                let gap = 8.0;
                let fixed = 148.0 + 82.0 + 94.0 + 76.0 + 86.0 + 88.0;
                let model_w = (ui.available_width() - 12.0 - fixed - gap * 6.0).max(150.0);
                let provider_w = model_w + 148.0 + gap;
                let widths = [provider_w, 82.0, 94.0, 76.0, 86.0, 88.0];
                let total_cost = payload
                    .providers
                    .iter()
                    .map(|row| row.cost_cents.max(0))
                    .sum::<i64>()
                    .max(1);
                egui::Grid::new("usage-providers-grid")
                    .num_columns(6)
                    .spacing([gap, 4.0])
                    .striped(true)
                    .show(ui, |ui| {
                        for (index, (width, label)) in widths
                            .iter()
                            .zip([
                                tr(lang, "Провайдер", "Provider"),
                                tr(lang, "Запросы", "Requests"),
                                tr(lang, "Токены", "Tokens"),
                                tr(lang, "Ошибки", "Errors"),
                                tr(lang, "Доля", "Share"),
                                tr(lang, "Расход", "Cost"),
                            ])
                            .enumerate()
                        {
                            table_cell_text(ui, *width, index >= 1, label, 10.0, p.faint);
                        }
                        ui.end_row();
                        for row in &payload.providers {
                            table_cell_text(ui, widths[0], false, &row.provider, 10.5, p.text);
                            table_cell_text(
                                ui,
                                widths[1],
                                true,
                                &compact_int(row.requests.max(0) as u64),
                                10.5,
                                p.text,
                            );
                            let tokens = if row.total > 0 {
                                row.total.max(0) as u64
                            } else {
                                row.prompt.max(0).saturating_add(row.completion.max(0)) as u64
                            };
                            table_cell_text(ui, widths[2], true, &compact_int(tokens), 10.5, p.dim);
                            table_cell_text(
                                ui,
                                widths[3],
                                true,
                                &compact_int(row.errors.max(0) as u64),
                                10.5,
                                if row.errors > 0 { p.err } else { p.faint },
                            );
                            table_share_cell(
                                ui,
                                &p,
                                widths[4],
                                row.cost_cents.max(0) as f32 / total_cost as f32,
                            );
                            table_cell_text(
                                ui,
                                widths[5],
                                true,
                                &money(row.cost_cents.max(0) as u64),
                                10.5,
                                p.dim,
                            );
                            ui.end_row();
                        }
                    });
            }
        });
        ui.add_space(10.0);
        flat(ui, &p, |ui| {
            section(
                ui,
                &p,
                tr(lang, "По дням", "Daily rows"),
                &format!("{} {}", payload.days.len(), tr(lang, "дней", "days")),
            );
            if payload.days.is_empty() {
                ui.label(
                    RichText::new(tr(lang, "дневных строк нет", "no daily rows"))
                        .size(11.0)
                        .color(p.warn),
                );
            } else {
                ScrollArea::vertical()
                    .id_salt("usage-days-scroll")
                    .max_height(260.0)
                    .auto_shrink([false, true])
                    .show(ui, |ui| {
                        egui::Grid::new("usage-days-grid")
                            .num_columns(7)
                            .spacing([12.0, 5.0])
                            .striped(true)
                            .show(ui, |ui| {
                                table_head(
                                    ui,
                                    &p,
                                    &[
                                        tr(lang, "День", "Day"),
                                        tr(lang, "Запросы", "Requests"),
                                        tr(lang, "Ошибки", "Errors"),
                                        tr(lang, "Вход", "Prompt"),
                                        tr(lang, "Выход", "Completion"),
                                        tr(lang, "Кэш чт/зап", "Cache r/w"),
                                        tr(lang, "Расход", "Cost"),
                                    ],
                                );
                                for day in payload.days.iter().rev() {
                                    ui.label(mono(&day.day, 10.0, p.text));
                                    ui.label(mono(
                                        &compact_int(day.requests.max(0) as u64),
                                        10.0,
                                        p.dim,
                                    ));
                                    ui.label(mono(
                                        &compact_int(day.errors.max(0) as u64),
                                        10.0,
                                        if day.errors > 0 { p.warn } else { p.faint },
                                    ));
                                    ui.label(mono(
                                        &compact_int(day.prompt.max(0) as u64),
                                        10.0,
                                        p.dim,
                                    ));
                                    ui.label(mono(
                                        &compact_int(day.completion.max(0) as u64),
                                        10.0,
                                        p.dim,
                                    ));
                                    ui.label(mono(
                                        &format!(
                                            "{}/{}",
                                            compact_int(day.cache_read.max(0) as u64),
                                            compact_int(day.cache_write.max(0) as u64)
                                        ),
                                        10.0,
                                        p.faint,
                                    ));
                                    ui.label(mono(
                                        &money(day.cost_cents.max(0) as u64),
                                        10.0,
                                        p.dim,
                                    ));
                                    ui.end_row();
                                }
                            });
                    });
            }
        });
        for action in pending {
            self.dispatch_action(action);
        }
    }

    fn combos(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let lang = self.prefs.lang;
        if self.snap.is_none() {
            self.empty_state(ui, lang);
            return;
        }
        let mut pending: Vec<UiAction> = Vec::new();
        if !self.combos.loaded && !self.combos.loading {
            self.combos.loading = true;
            pending.push(UiAction::ComboList);
        }
        ui.horizontal_wrapped(|ui| {
            ui.spacing_mut().item_spacing.x = 10.0;
            if primary_button(ui, &p, tr(lang, "Новый пресет", "New preset")).clicked() {
                self.combos.begin_new();
            }
            if secondary_button(ui, &p, tr(lang, "Обновить список", "Refresh list")).clicked()
            {
                self.combos.loading = true;
                pending.push(UiAction::ComboList);
            }
            if self.combos.loading {
                ui.spinner();
            }
            if let Some(err) = &self.combos.error {
                ui.label(
                    RichText::new(truncate_text(err, 220))
                        .size(12.0)
                        .color(p.err),
                );
            }
            if let Some(notice) = &self.combos.notice {
                ui.label(RichText::new(notice).size(12.0).color(p.info));
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.label(
                    RichText::new(format!(
                        "{} {}",
                        self.combos.items.len(),
                        tr(lang, "пресетов", "presets")
                    ))
                    .size(11.0)
                    .monospace()
                    .color(p.faint),
                );
            });
        });
        ui.add_space(10.0);
        let items = self.combos.items.clone();
        flat(ui, &p, |ui| {
            section(
                ui,
                &p,
                tr(lang, "Пресеты", "Presets"),
                &records_label(lang, items.len()),
            );
            if items.is_empty() {
                ui.horizontal(|ui| {
                    ui.vertical(|ui| {
                        ui.label(
                            RichText::new(if self.combos.loaded {
                                tr(lang, "Пресетов пока нет", "No presets yet")
                            } else {
                                tr(lang, "Список не загружен", "List not loaded")
                            })
                            .size(14.5)
                            .strong()
                            .color(p.text),
                        );
                        ui.add_space(3.0);
                        ui.label(
                            RichText::new(tr(
                                lang,
                                "Соберите цепочку start → step → condition → finish — она появится здесь.",
                                "Build a start → step → condition → finish chain — it appears here.",
                            ))
                            .size(10.5)
                            .color(p.faint),
                        );
                    });
                });
            } else {
                let gap = 8.0;
                let fixed = 112.0 + 150.0 + 42.0 + 94.0 + 200.0;
                let name_w = (ui.available_width() - 8.0 - fixed - gap * 5.0).max(150.0);
                let widths = [name_w, 112.0, 150.0, 42.0, 94.0, 200.0];
                egui::Grid::new("combos-grid")
                    .min_col_width(0.0)
                    .num_columns(6)
                    .spacing([gap, 8.0])
                    .striped(true)
                    .show(ui, |ui| {
                        for (index, (width, label)) in widths
                            .iter()
                            .zip([
                                tr(lang, "Имя", "Name"),
                                "ID",
                                tr(lang, "Модель", "Model"),
                                tr(lang, "Узлы", "Steps"),
                                tr(lang, "Изменён", "Updated"),
                                tr(lang, "Действия", "Actions"),
                            ])
                            .enumerate()
                        {
                            table_cell_text(
                                ui,
                                *width,
                                index == 3 || index == 5,
                                label,
                                10.5,
                                p.faint,
                            );
                        }
                        ui.end_row();
                        for combo in &items {
                            table_cell(ui, widths[0], false, |ui| {
                                ui.add(
                                    egui::Label::new(
                                        RichText::new(&combo.name)
                                            .size(12.5)
                                            .strong()
                                            .color(p.text),
                                    )
                                    .truncate(),
                                );
                            });
                            table_cell_text(ui, widths[1], false, &combo.id, 11.0, p.faint);
                            table_cell_text(ui, widths[2], false, &combo.model, 11.5, p.dim);
                            table_cell_text(
                                ui,
                                widths[3],
                                true,
                                &combo.steps.len().to_string(),
                                10.5,
                                p.dim,
                            );
                            table_cell_text(
                                ui,
                                widths[4],
                                false,
                                &short_timestamp(&combo.updated_at),
                                10.0,
                                p.faint,
                            );
                            table_cell(ui, widths[5], true, |ui| {
                                // Right-to-left layout paints in insertion
                                // order from the right edge: delete first puts
                                // the destructive action last on screen.
                                let armed =
                                    self.combos.confirm_delete.as_deref() == Some(&combo.id);
                                let label = if armed {
                                    tr(lang, "Точно?", "Sure?")
                                } else {
                                    tr(lang, "Удалить", "Delete")
                                };
                                let danger = Button::new(RichText::new(label).color(p.err))
                                    .fill(if armed {
                                        p.err.gamma_multiply(0.22)
                                    } else {
                                        p.err.gamma_multiply(0.06)
                                    })
                                    .stroke(Stroke::new(
                                        1.0,
                                        p.err.gamma_multiply(if armed { 0.8 } else { 0.35 }),
                                    ));
                                if ui.add(danger).clicked() {
                                    if armed {
                                        self.combos.confirm_delete = None;
                                        pending.push(UiAction::ComboDelete {
                                            id: combo.id.clone(),
                                        });
                                    } else {
                                        self.combos.confirm_delete = Some(combo.id.clone());
                                    }
                                }
                                let edit = Button::new(tr(lang, "Правка", "Edit"))
                                    .fill(p.panel_alt)
                                    .stroke(Stroke::new(1.0, p.stroke));
                                if ui.add(edit).clicked() {
                                    self.combos.begin_edit(&combo.id);
                                }
                                let test = Button::new(tr(lang, "Тест", "Test"))
                                    .fill(p.panel_alt)
                                    .stroke(Stroke::new(1.0, p.stroke));
                                if ui.add(test).clicked() {
                                    pending.push(UiAction::ComboTest {
                                        model: combo.model.trim().to_owned(),
                                        steps: combo.steps.clone(),
                                    });
                                    self.combos.test_result =
                                        Some(crate::combos::ComboTestResult {
                                            ok: true,
                                            message: tr(lang, "тест отправлен", "test sent")
                                                .to_owned(),
                                            data: String::new(),
                                        });
                                }
                            });
                            ui.end_row();
                        }
                    });
            }
        });
        // With no presets the route/parameters/test sections are all empty
        // skeletons. Keep one honest empty state and the primary action in
        // the toolbar instead of three dead panels.
        if self.combos.draft.is_none() && !self.combos.items.is_empty() {
            ui.add_space(6.0);
            // The route, parameters and test sections all read the same preset;
            // hoist the snapshot so its scope survives the section closure.
            let selected = self
                .combos
                .selected
                .as_deref()
                .and_then(|id| self.combos.items.iter().find(|c| c.id == id))
                .or_else(|| self.combos.items.first())
                .cloned();
            let selected = selected.as_ref();
            flat(ui, &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Маршрут", "Route"),
                    tr(
                        lang,
                        "start → step → condition → finish",
                        "start → step → condition → finish",
                    ),
                );
                let mut pick: Option<String> = None;
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(tr(lang, "Пресет", "Preset"))
                            .size(12.0)
                            .color(p.dim),
                    );
                    egui::ComboBox::from_id_salt("combo-route-select")
                        .selected_text(selected.map(|combo| combo.name.as_str()).unwrap_or(tr(
                            lang,
                            "нет пресетов",
                            "no presets",
                        )))
                        .width(240.0)
                        .show_ui(ui, |ui| {
                            for combo in &self.combos.items {
                                let active = selected.is_some_and(|s| s.id == combo.id);
                                if ui.selectable_label(active, &combo.name).clicked() {
                                    pick = Some(combo.id.clone());
                                }
                            }
                        });
                    let mut test_selected = false;
                    if let Some(combo) = selected {
                        ui.add_space(8.0);
                        let enabled = !combo.steps.is_empty();
                        if ui
                            .add_enabled_ui(enabled, |ui| {
                                secondary_button(
                                    ui,
                                    &p,
                                    tr(lang, "Тест выбранного", "Test selected"),
                                )
                            })
                            .inner
                            .clicked()
                        {
                            test_selected = true;
                        }
                        if test_selected {
                            pending.push(UiAction::ComboTest {
                                model: combo.model.trim().to_owned(),
                                steps: combo.steps.clone(),
                            });
                            self.combos.test_result = Some(crate::combos::ComboTestResult {
                                ok: true,
                                message: tr(lang, "тест отправлен", "test sent").to_owned(),
                                data: String::new(),
                            });
                        }
                    }
                });
                if let Some(id) = pick {
                    self.combos.selected = Some(id);
                }
                let route: Vec<(String, String, String)> = if let Some(combo) = selected {
                    combo
                        .steps
                        .iter()
                        .take(4)
                        .enumerate()
                        .map(|(index, step)| {
                            let name = match step.kind.as_str() {
                                "start" => tr(lang, "Старт", "Start"),
                                "condition" => tr(lang, "Условие", "Condition"),
                                "finish" => tr(lang, "Финиш", "Finish"),
                                _ => tr(lang, "Шаг", "Step"),
                            };
                            let detail = if step.kind == "condition" {
                                let on = if step.on.is_empty() {
                                    "—".to_owned()
                                } else {
                                    step.on.join(", ")
                                };
                                format!("on: {on}")
                            } else {
                                let mut parts: Vec<&str> = Vec::new();
                                if !step.provider.trim().is_empty() {
                                    parts.push(step.provider.trim());
                                }
                                if !step.model.trim().is_empty() {
                                    parts.push(step.model.trim());
                                }
                                let mut text = parts.join(" / ");
                                if step.stop {
                                    if !text.is_empty() {
                                        text.push_str(tr(lang, " · stop", " · stop"));
                                    } else {
                                        text.push_str(tr(lang, "stop", "stop"));
                                    }
                                }
                                if text.is_empty() {
                                    tr(lang, "конец цепочки", "chain end").to_owned()
                                } else {
                                    text
                                }
                            };
                            (format!("{:02}", index + 1), name.to_owned(), detail)
                        })
                        .collect()
                } else {
                    Vec::new()
                };
                let route = if route.is_empty() {
                    vec![
                        (
                            "01".to_owned(),
                            tr(lang, "Старт", "Start").to_owned(),
                            tr(lang, "получает запрос", "receives the request").to_owned(),
                        ),
                        (
                            "02".to_owned(),
                            tr(lang, "Шаг", "Step").to_owned(),
                            tr(lang, "провайдер и модель", "provider and model").to_owned(),
                        ),
                        (
                            "03".to_owned(),
                            tr(lang, "Условие", "Condition").to_owned(),
                            tr(lang, "класс ошибки", "error class").to_owned(),
                        ),
                        (
                            "04".to_owned(),
                            tr(lang, "Финиш", "Finish").to_owned(),
                            tr(lang, "stop или next id", "stop or next id").to_owned(),
                        ),
                    ]
                } else {
                    route
                };
                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    let gap = 8.0;
                    let chevron_w = 20.0;
                    let n = route.len().max(1) as f32;
                    let card_w = ((ui.available_width() - chevron_w * (n - 1.0) - gap * (n - 1.0))
                        / n)
                        .max(170.0);
                    ui.spacing_mut().item_spacing.x = gap;
                    for (index, (number, name, detail)) in route.iter().enumerate() {
                        if index > 0 {
                            ui.label(RichText::new("→").size(13.0).monospace().color(p.accent));
                        }
                        let hint = match name.as_str() {
                            "Старт" | "Start" => tr(
                                lang,
                                "первый провайдер получает запрос",
                                "the first provider receives the request",
                            ),
                            "Условие" | "Condition" => tr(
                                lang,
                                "класс ошибки решает переход",
                                "the error class decides the jump",
                            ),
                            "Финиш" | "Finish" => tr(
                                lang,
                                "конец цепочки или следующий id",
                                "chain end or the next id",
                            ),
                            _ => tr(
                                lang,
                                "модель и провайдер шага",
                                "the step's model and provider",
                            ),
                        };
                        Frame::new()
                            .fill(p.bg)
                            .stroke(Stroke::new(1.0, p.stroke))
                            .corner_radius(CornerRadius::same(10))
                            .inner_margin(Margin::symmetric(14, 12))
                            .show(ui, |ui| {
                                ui.set_min_width(card_w - 28.0);
                                ui.vertical(|ui| {
                                    ui.horizontal(|ui| {
                                        dot(ui, p.accent, 2.4);
                                        ui.label(
                                            RichText::new(number)
                                                .size(10.0)
                                                .monospace()
                                                .color(p.accent),
                                        );
                                    });
                                    ui.add_space(3.0);
                                    ui.label(RichText::new(name).size(13.0).strong().color(p.text));
                                    ui.label(RichText::new(detail).size(11.5).color(p.dim));
                                    ui.add_space(2.0);
                                    ui.label(RichText::new(hint).size(10.5).color(p.faint));
                                });
                            });
                    }
                });
                ui.add_space(12.0);
                hline(ui, &p);
                ui.add_space(4.0);
                if let Some(combo) = selected {
                    let conditions = combo
                        .steps
                        .iter()
                        .filter(|step| step.kind == "condition")
                        .count();
                    let values = [
                        (truncate_text(&combo.model, 24), tr(lang, "МОДЕЛЬ", "MODEL")),
                        (combo.steps.len().to_string(), tr(lang, "УЗЛЫ", "STEPS")),
                        (conditions.to_string(), tr(lang, "УСЛОВИЯ", "CONDITIONS")),
                        (
                            short_timestamp(&combo.updated_at),
                            tr(lang, "ОБНОВЛЁН", "UPDATED"),
                        ),
                    ];
                    ui.columns(4, |cols| {
                        for (index, (value, label)) in values.into_iter().enumerate() {
                            cols[index].add(Label::new(crate::home::spaced_job(
                                label, 9.0, p.faint, 1.2,
                            )));
                            cols[index].add_space(2.0);
                            cols[index]
                                .label(RichText::new(value).size(18.0).monospace().color(p.text));
                        }
                    });
                }
            });
            ui.add_space(12.0);
            flat(ui, &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Проверка и результат", "Check and result"),
                    tr(lang, "dry-run · combo_test", "dry-run · combo_test"),
                );
                ui.columns(2, |cols| {
                    cols[0].vertical(|ui| {
                        ui.add(Label::new(crate::home::spaced_job(
                            &tr(lang, "Перед запуском", "Pre-flight").to_uppercase(),
                            9.0,
                            p.faint,
                            1.2,
                        )));
                        ui.add_space(7.0);
                        for text in [
                            tr(
                                lang,
                                "модели шагов есть у провайдера",
                                "step models exist at their provider",
                            ),
                            tr(
                                lang,
                                "циклы и пустые условия ловятся до запуска",
                                "cycles and empty conditions are caught first",
                            ),
                            tr(
                                lang,
                                "провайдеру ничего не отправляется",
                                "no provider request is sent",
                            ),
                            tr(lang, "stop завершает цепочку", "stop ends the chain"),
                        ] {
                            ui.horizontal(|ui| {
                                ui.spacing_mut().item_spacing.x = 8.0;
                                dot(ui, p.faint, 2.4);
                                ui.add(
                                    Label::new(RichText::new(text).size(12.0).color(p.dim)).wrap(),
                                );
                            });
                            ui.add_space(5.0);
                        }
                    });
                    cols[1].vertical(|ui| {
                        ui.add(Label::new(crate::home::spaced_job(
                            &tr(lang, "Результат теста", "Test result").to_uppercase(),
                            9.0,
                            p.faint,
                            1.2,
                        )));
                        ui.add_space(7.0);
                        if let Some(result) = &self.combos.test_result {
                            ui.horizontal(|ui| {
                                dot(
                                    ui,
                                    if result.ok { p.ok } else { p.err },
                                    2.6,
                                );
                                ui.label(
                                    RichText::new(&result.message)
                                        .size(12.5)
                                        .color(if result.ok { p.ok } else { p.err }),
                                );
                            });
                            if !result.data.is_empty() {
                                ui.add_space(4.0);
                                ui.label(
                                    RichText::new(truncate_text(&result.data, 420))
                                        .size(11.5)
                                        .monospace()
                                        .color(p.dim),
                                );
                            }
                        } else {
                            ui.label(
                                RichText::new(tr(
                                    lang,
                                    "тест не запускался · выберите пресет и отправьте пробный запрос",
                                    "no test yet · pick a preset and send a probe request",
                                ))
                                .size(12.0)
                                .color(p.dim),
                            );
                            ui.add_space(3.0);
                            ui.label(
                                RichText::new(tr(
                                    lang,
                                    "запуск доступен из секции маршрута выше",
                                    "run it from the route section above",
                                ))
                                .size(11.0)
                                .color(p.faint),
                            );
                        }
                    });
                });
            });
        }
        if let Some(mut draft) = self.combos.draft.take() {
            let mut keep = true;
            let mut save = false;
            let mut test = false;
            ui.add_space(10.0);
            flat(ui, &p, |ui| {
                section(
                    ui,
                    &p,
                    if draft.id.is_empty() {
                        tr(lang, "Новый пресет", "New preset")
                    } else {
                        tr(lang, "Правка пресета", "Edit preset")
                    },
                    tr(
                        lang,
                        "`on` — классы ошибок, `to` — переход вперёд по id",
                        "`on` is error classes, `to` jumps forward to a step id",
                    ),
                );
                egui::Grid::new("combo-meta")
                    .num_columns(4)
                    .spacing([12.0, 6.0])
                    .show(ui, |ui| {
                        ui.label(tr(lang, "Имя", "Name"));
                        ui.add(
                            egui::TextEdit::singleline(&mut draft.name)
                                .desired_width(240.0)
                                .hint_text("fallback"),
                        );
                        ui.label(tr(lang, "Модель", "Model"));
                        ui.add(
                            egui::TextEdit::singleline(&mut draft.model)
                                .desired_width(240.0)
                                .hint_text("muse-spark"),
                        );
                        ui.end_row();
                    });
                ui.add_space(6.0);
                ScrollArea::horizontal()
                    .id_salt("combo-steps-scroll")
                    .auto_shrink([false, true])
                    .show(ui, |ui| {
                        egui::Grid::new("combo-steps-grid")
                            .num_columns(10)
                            .spacing([8.0, 5.0])
                            .striped(true)
                            .show(ui, |ui| {
                                table_head(
                                    ui,
                                    &p,
                                    &[
                                        "ID",
                                        tr(lang, "Тип", "Kind"),
                                        tr(lang, "Провайдер", "Provider"),
                                        tr(lang, "Модель", "Model"),
                                        "on",
                                        "to",
                                        "stop",
                                        "quota",
                                        "",
                                        "",
                                    ],
                                );
                                let mut remove: Option<usize> = None;
                                for (index, step) in draft.steps.iter_mut().enumerate() {
                                    ui.add(
                                        egui::TextEdit::singleline(&mut step.id)
                                            .desired_width(74.0)
                                            .font(egui::TextStyle::Monospace),
                                    );
                                    let kind = egui::ComboBox::from_id_salt(("combo-kind", index))
                                        .width(92.0)
                                        .selected_text(if step.kind.is_empty() {
                                            "step"
                                        } else {
                                            &step.kind
                                        })
                                        .show_ui(ui, |ui| {
                                            for kind in STEP_KINDS {
                                                ui.selectable_value(
                                                    &mut step.kind,
                                                    kind.to_owned(),
                                                    kind,
                                                );
                                            }
                                        });
                                    name_widget(
                                        &kind.response,
                                        egui::accesskit::Role::ComboBox,
                                        format!("step kind {}", index + 1),
                                    );
                                    ui.add(
                                        egui::TextEdit::singleline(&mut step.provider)
                                            .desired_width(100.0)
                                            .hint_text("provider"),
                                    );
                                    ui.add(
                                        egui::TextEdit::singleline(&mut step.model)
                                            .desired_width(130.0)
                                            .hint_text("model"),
                                    );
                                    ui.add(
                                        egui::TextEdit::singleline(&mut step.on)
                                            .desired_width(130.0)
                                            .hint_text("quota, auth"),
                                    )
                                    .on_hover_text(tr(
                                        lang,
                                        "классы: quota|auth|network|gate_terminal|pool_exhausted|*",
                                        "classes: quota|auth|network|gate_terminal|pool_exhausted|*",
                                    ));
                                    ui.add(
                                        egui::TextEdit::singleline(&mut step.to)
                                            .desired_width(74.0)
                                            .hint_text("next-id"),
                                    );
                                    ui.add(egui::Checkbox::without_text(&mut step.stop));
                                    ui.add(egui::Checkbox::without_text(&mut step.quota_only));
                                    if ui.small_button("×").clicked() {
                                        remove = Some(index);
                                    }
                                    ui.label("");
                                    ui.end_row();
                                }
                                if let Some(index) = remove {
                                    draft.remove_step(index);
                                }
                            });
                    });
                ui.add_space(4.0);
                ui.horizontal(|ui| {
                    if ui.button(tr(lang, "+ Узел", "+ Step")).clicked() {
                        draft.add_step();
                    }
                    if ui.button(tr(lang, "Сохранить", "Save")).clicked() {
                        save = true;
                    }
                    if ui.button(tr(lang, "Сухой тест", "Dry-run test")).clicked() {
                        test = true;
                    }
                    if ui.button(tr(lang, "Отмена", "Cancel")).clicked() {
                        keep = false;
                    }
                });
                if !self.combos.draft_errors.is_empty() {
                    ui.add_space(4.0);
                    for err in &self.combos.draft_errors {
                        ui.label(RichText::new(format!("• {err}")).size(10.5).color(p.err));
                    }
                }
                let warnings = draft.warnings();
                for warning in warnings {
                    ui.label(
                        RichText::new(format!("! {warning}"))
                            .size(10.0)
                            .color(p.warn),
                    );
                }
                if let Some(result) = &self.combos.test_result {
                    ui.add_space(6.0);
                    ui.label(
                        RichText::new(&result.message)
                            .size(11.0)
                            .color(if result.ok { p.ok } else { p.err }),
                    );
                    if !result.data.is_empty() {
                        ui.add(
                            egui::TextEdit::multiline(&mut result.data.clone())
                                .desired_rows(4)
                                .desired_width(f32::INFINITY)
                                .font(egui::TextStyle::Monospace),
                        );
                    }
                }
            });
            if save || test {
                match draft.validate() {
                    Ok(()) => {
                        self.combos.draft_errors.clear();
                        if save {
                            let view = draft.to_view();
                            pending.push(UiAction::ComboSave { combo: view });
                            keep = false;
                        }
                        if test {
                            pending.push(UiAction::ComboTest {
                                model: draft.model.trim().to_owned(),
                                steps: draft.steps.iter().map(|s| s.to_step()).collect(),
                            });
                            self.combos.test_result = Some(crate::combos::ComboTestResult {
                                ok: true,
                                message: tr(lang, "тест отправлен", "test sent").to_owned(),
                                data: String::new(),
                            });
                        }
                    }
                    Err(errors) => self.combos.draft_errors = errors,
                }
            }
            if keep {
                self.combos.draft = Some(draft);
            }
        }
        for action in pending {
            self.dispatch_action(action);
        }
    }

    fn playground_screen(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let lang = self.prefs.lang;
        let Some(snap) = self.snap.as_ref() else {
            self.empty_state(ui, lang);
            return;
        };
        if !self.playground.initialized {
            let provider = snap
                .providers
                .iter()
                .find(|provider| provider.name == "opencode")
                .or_else(|| {
                    snap.providers
                        .iter()
                        .find(|provider| provider.keys_total > 0)
                })
                .or_else(|| snap.providers.first());
            if let Some(provider) = provider {
                self.playground.provider = provider.name.clone();
                self.playground.models = provider.model_ids();
                self.playground.model = self.playground.models.first().cloned().unwrap_or_default();
            }
            self.playground.prompt = tr(
                lang,
                "Ответь одним коротким предложением: что такое latency?",
                "Answer in one short sentence: what is latency?",
            )
            .to_owned();
            self.playground.max_tokens = 128;
            self.playground.initialized = true;
        }
        let providers = &snap.providers;
        let mut pending: Option<UiAction> = None;
        let busy = self.busy;
        let mut provider_changed = false;
        let mut model_changed = false;
        ui.horizontal(|ui| {
            ui.spacing_mut().item_spacing.x = 10.0;
            ui.label(
                RichText::new(tr(lang, "Провайдер", "Provider"))
                    .size(12.0)
                    .color(p.dim),
            );
            let current = providers
                .iter()
                .find(|provider| provider.name == self.playground.provider)
                .map(|provider| provider.name.as_str())
                .unwrap_or(tr(lang, "выберите", "select"));
            egui::ComboBox::from_id_salt("playground-provider")
                .width(180.0)
                .selected_text(truncate_text(current, 28))
                .show_ui(ui, |ui| {
                    egui::ScrollArea::vertical()
                        .max_height(260.0)
                        .show(ui, |ui| {
                            for provider in providers {
                                let selected = provider.name == self.playground.provider;
                                if ui.selectable_label(selected, &provider.name).clicked() {
                                    self.playground.provider = provider.name.clone();
                                    provider_changed = true;
                                }
                            }
                        });
                });
            ui.add_space(4.0);
            ui.label(
                RichText::new(tr(lang, "Модель", "Model"))
                    .size(12.0)
                    .color(p.dim),
            );
            let response = ui.add(
                TextEdit::singleline(&mut self.playground.model)
                    .desired_width(300.0)
                    .font(egui::TextStyle::Monospace)
                    .hint_text(tr(lang, "id модели", "model id")),
            );
            if response.changed() {
                model_changed = true;
            }
            if !self.playground.models.is_empty() {
                ui.menu_button(
                    RichText::new(tr(lang, "Модели", "Models")).size(12.0),
                    |ui| {
                        egui::ScrollArea::vertical()
                            .max_height(260.0)
                            .show(ui, |ui| {
                                ui.set_min_width(280.0);
                                for model in &self.playground.models {
                                    if ui
                                        .selectable_label(
                                            model == &self.playground.model,
                                            truncate_text(model, 64),
                                        )
                                        .clicked()
                                    {
                                        self.playground.model = model.clone();
                                        model_changed = true;
                                        ui.close();
                                    }
                                }
                            });
                    },
                );
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                if secondary_button(ui, &p, tr(lang, "Проверить эндпоинт", "Probe endpoint"))
                    .on_hover_text(tr(
                        lang,
                        "healthcheck выбранного провайдера: GET base_url + /models",
                        "selected provider healthcheck: GET base_url + /models",
                    ))
                    .clicked()
                {
                    pending = Some(UiAction::Healthcheck {
                        provider: self.playground.provider.clone(),
                    });
                }
            });
        });
        ui.add_space(7.0);
        hline(ui, &p);
        ui.add_space(8.0);
        if provider_changed {
            if let Some(provider) = providers
                .iter()
                .find(|provider| provider.name == self.playground.provider)
            {
                self.playground.models = provider.model_ids();
                self.playground.model = self.playground.models.first().cloned().unwrap_or_default();
            }
        }
        let _ = model_changed;
        let provider = providers
            .iter()
            .find(|provider| provider.name == self.playground.provider);
        ui.add_space(6.0);
        if let Some(provider) = provider {
            let health = snap.health.iter().find(|row| row.name == provider.name);
            let (state_text, state_color) = if provider.breaker == "open" {
                (tr(lang, "брейкер открыт", "breaker open"), p.err)
            } else if provider.state == ProviderState::Disabled {
                (tr(lang, "выключен", "disabled"), p.faint)
            } else if provider.keys_total > 0 && provider.keys_healthy == 0 {
                (tr(lang, "нет здоровых ключей", "no healthy keys"), p.warn)
            } else {
                (tr(lang, "в сети", "online"), p.ok)
            };
            ui.horizontal_wrapped(|ui| {
                ui.spacing_mut().item_spacing.x = 8.0;
                dot(ui, state_color, 3.0);
                ui.label(RichText::new(state_text).size(12.0).color(state_color));
                ui.label(
                    RichText::new(&provider.base_url)
                        .size(12.0)
                        .monospace()
                        .color(p.dim),
                );
                ui.label(
                    RichText::new(format!(
                        "{} · {} / {} ключей · {} моделей",
                        provider.kind,
                        provider.keys_healthy,
                        provider.keys_total,
                        provider.model_ids().len()
                    ))
                    .size(11.5)
                    .monospace()
                    .color(p.faint),
                );
                if let Some(row) = health {
                    let color = if row.ok { p.ok } else { p.err };
                    ui.label(
                        RichText::new(format!(
                            "GET /models · HTTP {} · {} ms",
                            row.http, row.latency_ms
                        ))
                        .size(11.5)
                        .monospace()
                        .color(color),
                    );
                }
            });
        }
        ui.add_space(8.0);
        // Two flat panes on the page surface: the editor and answer are
        // functional surfaces, not whole-screen instrument cards. Size them
        // to the viewport so the lower area does not end in dead space.
        let pane_h = (ui.ctx().input(|i| i.content_rect().height()) - 220.0).clamp(400.0, 600.0);
        let prompt_rows = ((pane_h - 110.0) / 15.5).clamp(10.0, 30.0) as usize;
        two_columns(ui, 24.0, |cols| {
            flat(&mut cols[0], &p, |ui| {
                ui.set_min_width(ui.available_width());
                ui.set_min_height(pane_h);
                section(
                    ui,
                    &p,
                    tr(lang, "Запрос", "Request"),
                    tr(
                        lang,
                        "chat.completions через роутер",
                        "chat.completions through the router",
                    ),
                );
                let prompt = Frame::new()
                    .fill(p.canvas)
                    .stroke(Stroke::new(1.0, p.stroke))
                    .corner_radius(CornerRadius::same(10))
                    .inner_margin(Margin::same(12))
                    .show(ui, |ui| {
                        ui.set_min_width(ui.available_width());
                        ui.add(
                            TextEdit::multiline(&mut self.playground.prompt)
                                .desired_rows(prompt_rows)
                                .desired_width(ui.available_width())
                                .font(egui::FontId::monospace(12.5))
                                .hint_text(tr(lang, "сообщение модели", "message to the model"))
                                .frame(
                                    Frame::new()
                                        .fill(Color32::TRANSPARENT)
                                        .stroke(Stroke::NONE)
                                        .inner_margin(Margin::ZERO),
                                ),
                        )
                    })
                    .inner;
                name_widget(
                    &prompt,
                    egui::accesskit::Role::MultilineTextInput,
                    "playground prompt",
                );
                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(tr(lang, "Макс. токенов", "Max tokens"))
                            .size(12.0)
                            .color(p.dim),
                    );
                    ui.add_sized(
                        [64.0, 30.0],
                        egui::DragValue::new(&mut self.playground.max_tokens)
                            .range(1..=512)
                            .speed(1.0),
                    );
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        let label = if busy == Some("model_test") {
                            tr(lang, "Отправка…", "Sending…")
                        } else {
                            tr(lang, "Отправить", "Send")
                        };
                        let enabled = busy.is_none()
                            && !self.playground.provider.trim().is_empty()
                            && !self.playground.model.trim().is_empty()
                            && !self.playground.prompt.trim().is_empty();
                        if ui
                            .add_enabled_ui(enabled, |ui| primary_button(ui, &p, label))
                            .inner
                            .clicked()
                        {
                            self.playground.last_prompt = self.playground.prompt.clone();
                            pending = Some(UiAction::ModelTest {
                                provider: self.playground.provider.clone(),
                                model: self.playground.model.clone(),
                                prompt: self.playground.prompt.clone(),
                                max_tokens: self.playground.max_tokens,
                            });
                        }
                        if busy == Some("model_test") {
                            ui.spinner();
                        }
                    });
                });
            });
            flat(&mut cols[1], &p, |ui| {
                ui.set_min_width(ui.available_width());
                ui.set_min_height(pane_h);
                section(
                    ui,
                    &p,
                    tr(lang, "Ответ", "Response"),
                    tr(lang, "последний model_test", "last model_test"),
                );
                match self
                    .model_test_result
                    .as_ref()
                    .filter(|outcome| outcome.provider == self.playground.provider)
                {
                    Some(outcome) => {
                        let color = if outcome.ok { p.ok } else { p.err };
                        ui.horizontal(|ui| {
                            badge(
                                ui,
                                &p,
                                if outcome.ok {
                                    tr(lang, "OK", "OK")
                                } else {
                                    tr(lang, "ОШИБКА", "ERROR")
                                },
                                color,
                            );
                            ui.label(
                                RichText::new(format!(
                                    "HTTP {} · {} ms · {}",
                                    outcome.status, outcome.ms, outcome.model
                                ))
                                .size(10.0)
                                .monospace()
                                .color(p.faint),
                            );
                        });
                        ui.add_space(6.0);
                        Frame::new()
                            .fill(p.canvas)
                            .stroke(Stroke::new(1.0, p.stroke))
                            .corner_radius(CornerRadius::same(10))
                            .inner_margin(Margin::same(14))
                            .show(ui, |ui| {
                                ui.set_min_width(ui.available_width());
                                ui.set_min_height((pane_h - 70.0).max(240.0));
                                let text = if outcome.error.is_empty() {
                                    if outcome.preview.is_empty() {
                                        tr(lang, "пустой ответ", "empty answer")
                                    } else {
                                        outcome.preview.as_str()
                                    }
                                } else {
                                    outcome.error.as_str()
                                };
                                ui.add(
                                    Label::new(
                                        RichText::new(text)
                                            .size(12.5)
                                            .monospace()
                                            .color(if outcome.ok { p.text } else { p.err }),
                                    )
                                    .wrap(),
                                );
                            });
                        if !self.playground.last_prompt.is_empty() {
                            ui.add_space(8.0);
                            ui.label(
                                RichText::new(format!(
                                    "{}: {}",
                                    tr(lang, "запрос", "prompt"),
                                    truncate_text(&self.playground.last_prompt, 120)
                                ))
                                .size(11.5)
                                .color(p.faint),
                            );
                        }
                    }
                    None => {
                        Frame::new()
                            .fill(p.canvas)
                            .stroke(Stroke::new(1.0, p.stroke))
                            .corner_radius(CornerRadius::same(10))
                            .inner_margin(Margin::same(14))
                            .show(ui, |ui| {
                                ui.set_min_width(ui.available_width());
                                ui.set_min_height((pane_h - 70.0).max(240.0));
                                ui.vertical_centered(|ui| {
                                    ui.add_space((pane_h * 0.24).max(64.0));
                                    ui.label(
                                        RichText::new(tr(
                                            lang,
                                            "Ответ появится здесь",
                                            "The answer will appear here",
                                        ))
                                        .size(13.0)
                                        .color(p.dim),
                                    );
                                    ui.add_space(4.0);
                                    ui.add(Label::new(crate::home::spaced_job(
                                        "HTTP · LATENCY · TOKENS",
                                        9.5,
                                        p.faint,
                                        1.4,
                                    )));
                                });
                            });
                    }
                }
            });
        });
        if let Some(action) = pending {
            self.dispatch_action(action);
        }
    }

    fn config_screen(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let lang = self.prefs.lang;
        let mut pending: Option<UiAction> = None;
        if self.snap.is_none() {
            self.empty_state(ui, lang);
            return;
        }
        let (state, state_color) = if self.config.dirty {
            (tr(lang, "не сохранено", "unsaved"), p.warn)
        } else if self.config.synced {
            (tr(lang, "синхронизировано", "in sync"), p.ok)
        } else {
            (tr(lang, "ожидает", "pending"), p.faint)
        };
        let config_lines = self.config.text.lines().count();
        let config_chars = self.config.text.chars().count();
        let redacted = self.config.text.contains("**redacted**");
        ui.horizontal(|ui| {
            ui.spacing_mut().item_spacing.x = 10.0;
            if quiet_button(ui, &p, &format!("‹ {}", tr(lang, "Настройки", "Settings"))).clicked()
            {
                self.screen = Screen::Settings;
            }
            ui.label(
                RichText::new(tr(lang, "Конфигурация", "Configuration"))
                    .size(16.0)
                    .strong()
                    .color(p.text),
            );
            badge(ui, &p, state, state_color);
            ui.label(
                RichText::new(format!("{config_lines} {}", tr(lang, "строк", "lines")))
                    .size(10.0)
                    .monospace()
                    .color(p.faint),
            );
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                let can_save = !self.config.saving && (self.config.dirty || !self.config.synced);
                let save_label = if can_save {
                    tr(lang, "Сохранить и применить", "Save and apply")
                } else {
                    tr(lang, "Сохранено", "Saved")
                };
                let save = Button::new(
                    RichText::new(save_label)
                        .size(12.0)
                        .color(if can_save { p.bg } else { p.dim })
                        .strong(),
                )
                .fill(if can_save { p.accent } else { p.panel_alt })
                .stroke(Stroke::new(1.0, if can_save { p.accent } else { p.stroke }))
                .corner_radius(CORNER_SM)
                .min_size(Vec2::new(0.0, 30.0));
                if ui.add_enabled(can_save, save).clicked() {
                    match self.config.save_action() {
                        Ok(action) => {
                            self.config.saving = true;
                            self.config.error = None;
                            pending = Some(action);
                        }
                        Err(err) => self.config.error = Some(err),
                    }
                }
            });
        });
        ui.add_space(8.0);
        ui.horizontal_wrapped(|ui| {
            let load_label = if self.config.confirm_daemon_load {
                tr(
                    lang,
                    "Загрузить? несохранённое будет потеряно",
                    "Load? unsaved edits are lost",
                )
            } else {
                tr(lang, "Загрузить с демона", "Load from daemon")
            };
            if secondary_button(ui, &p, load_label)
                .on_hover_text(tr(
                    lang,
                    "config_get: YAML с вырезанными секретами; несохранённые правки сбрасываются",
                    "config_get: redacted YAML; unsaved edits are discarded",
                ))
                .clicked()
            {
                if !self.config.dirty || self.config.confirm_daemon_load {
                    self.config.confirm_daemon_load = false;
                    self.config.saving = false;
                    pending = Some(UiAction::ConfigGet);
                } else {
                    self.config.confirm_daemon_load = true;
                }
            }
            if self.config.confirm_daemon_load && ui.small_button("×").clicked() {
                self.config.confirm_daemon_load = false;
            }
            if secondary_button(ui, &p, tr(lang, "Проверить локально", "Validate locally"))
                .on_hover_text(tr(
                    lang,
                    "локальная проверка формы; применение проверит демон",
                    "local shape check; the daemon validates on save",
                ))
                .clicked()
            {
                self.config.error = match self.config.validate() {
                    Ok(()) => {
                        self.config.notice = Some(
                            tr(lang, "структура выглядит корректной", "shape looks valid")
                                .to_owned(),
                        );
                        None
                    }
                    Err(err) => Some(err),
                };
            }
            let reload_label = if self.config.confirm_reload {
                tr(
                    lang,
                    "Перезагрузить? несохранённое будет потеряно",
                    "Reload? unsaved edits are lost",
                )
            } else {
                tr(lang, "Перезагрузить с диска", "Reload from disk")
            };
            if secondary_button(ui, &p, reload_label).clicked() {
                if self.config.confirm_reload {
                    self.config.dirty = false;
                    self.config.synced = false;
                    self.config.confirm_reload = false;
                    pending = Some(self.config.reload_action());
                } else {
                    self.config.confirm_reload = true;
                }
            }
            if self.config.confirm_reload && ui.small_button("×").clicked() {
                self.config.confirm_reload = false;
            }
        });
        if self.config.notice.is_some() || self.config.error.is_some() {
            ui.add_space(6.0);
            ui.horizontal_wrapped(|ui| {
                if let Some(notice) = &self.config.notice {
                    dot(ui, p.info, 2.6);
                    ui.label(RichText::new(notice).size(11.5).color(p.info));
                }
                if let Some(err) = &self.config.error {
                    dot(ui, p.err, 2.6);
                    ui.label(
                        RichText::new(truncate_text(err, 220))
                            .size(11.5)
                            .color(p.err),
                    );
                }
            });
        }
        ui.add_space(10.0);
        let work_h = (ui.ctx().input(|i| i.content_rect().height()) - 290.0).clamp(340.0, 470.0);
        let total_w = ui.available_width();
        let rail_w = 270.0_f32.min((total_w * 0.32).max(220.0));
        let gap = 12.0;
        let editor_col_w = (total_w - rail_w - gap).max(320.0);
        ui.horizontal_top(|ui| {
            ui.spacing_mut().item_spacing.x = 0.0;
            ui.allocate_ui_with_layout(
                egui::vec2(editor_col_w, 0.0),
                Layout::top_down(Align::Min),
                |ui| {
                    ui.set_width(editor_col_w);
                    flat(ui, &p, |ui| {
                        ui.set_min_height(work_h);
                        section(
                            ui,
                            &p,
                            tr(lang, "Редактор YAML", "YAML editor"),
                            "config.yaml",
                        );
                        let mut text = self.config.text.clone();
                        let rows = ((work_h - 160.0) / 15.5).clamp(14.0, 28.0) as usize;
                        let mut response = None;
                        let content_w = text
                            .lines()
                            .map(|line| line.chars().count())
                            .max()
                            .unwrap_or(0) as f32
                            * 7.2
                            + 24.0;
                        Frame::new()
                            .fill(p.canvas)
                            .stroke(Stroke::new(1.0, p.stroke))
                            .corner_radius(CORNER_SM)
                            .inner_margin(Margin::same(12))
                            .show(ui, |ui| {
                                ui.set_min_width(ui.available_width());
                                egui::ScrollArea::horizontal()
                                    .id_salt("config-editor-hscroll")
                                    .max_width(ui.available_width())
                                    .show(ui, |ui| {
                                        let editor_w = content_w.max(ui.available_width()).max(280.0);
                                        let editor = egui::TextEdit::multiline(&mut text)
                                            .desired_rows(rows)
                                            .desired_width(editor_w)
                                            .font(egui::TextStyle::Monospace)
                                            .code_editor()
                                            .frame(
                                                egui::Frame::new()
                                                    .fill(Color32::TRANSPARENT)
                                                    .stroke(Stroke::NONE)
                                                    .inner_margin(Margin::ZERO),
                                            );
                                        response = Some(ui.add(editor));
                                    });
                            });
                        if response.is_some_and(|response| response.changed()) {
                            self.config.edit(text);
                        }
                        ui.add_space(8.0);
                        hline(ui, &p);
                        let metrics = [
                            (
                                tr(lang, "Строк", "Lines").to_uppercase(),
                                config_lines.to_string(),
                            ),
                            (
                                tr(lang, "Символов", "Characters").to_uppercase(),
                                compact_int(config_chars as u64),
                            ),
                            (
                                tr(lang, "Секреты", "Secrets").to_uppercase(),
                                if redacted {
                                    tr(lang, "вырезаны", "redacted").to_owned()
                                } else {
                                    tr(lang, "не найдены", "not detected").to_owned()
                                },
                            ),
                            (
                                tr(lang, "Несохранённых правок", "Unsaved edits").to_uppercase(),
                                if self.config.dirty {
                                    tr(lang, "есть", "yes").to_owned()
                                } else {
                                    tr(lang, "нет", "no").to_owned()
                                },
                            ),
                        ];
                        ui.columns(4, |cols| {
                            for (index, (label, value)) in metrics.into_iter().enumerate() {
                                cols[index].add(Label::new(crate::home::spaced_job(
                                    &label, 9.0, p.faint, 1.2,
                                )));
                                cols[index].add_space(2.0);
                                cols[index].label(
                                    RichText::new(value).size(14.0).monospace().color(p.text),
                                );
                            }
                        });
                    });
                },
            );
            ui.add_space(gap);
            ui.allocate_ui_with_layout(
                egui::vec2(rail_w, 0.0),
                Layout::top_down(Align::Min),
                |ui| {
                    ui.set_width(rail_w);
                    flat(ui, &p, |ui| {
                        ui.set_min_height(work_h);
                        section(
                            ui,
                            &p,
                            tr(lang, "Применение", "Apply"),
                            "config_get / config_set",
                        );
                        kv_wide(ui, &p, tr(lang, "Состояние", "State"), state);
                        kv_wide(
                            ui,
                            &p,
                            tr(lang, "Секреты", "Secrets"),
                            if redacted {
                                tr(lang, "вырезаны", "redacted")
                            } else {
                                tr(lang, "не найдены", "not detected")
                            },
                        );
                        kv_wide(
                            ui,
                            &p,
                            tr(lang, "Синхронизация", "Sync"),
                            if self.config.synced {
                                tr(lang, "с демоном", "with daemon")
                            } else {
                                tr(lang, "локальная копия", "local copy")
                            },
                        );
                        ui.add_space(6.0);
                        hline(ui, &p);
                        ui.add_space(4.0);
                        for text in [
                            tr(
                                lang,
                                "config_get забирает YAML у демона",
                                "config_get pulls YAML from the daemon",
                            ),
                            tr(
                                lang,
                                "config_set проверяет и применяет правки",
                                "config_set validates and applies edits",
                            ),
                            tr(
                                lang,
                                "секреты остаются вырезанными",
                                "secrets stay redacted",
                            ),
                            tr(
                                lang,
                                "невалидный YAML демон не применяет",
                                "the daemon refuses invalid YAML",
                            ),
                            tr(
                                lang,
                                "ошибка применения показывается над редактором",
                                "apply errors show above the editor",
                            ),
                            tr(
                                lang,
                                "несохранённые правки не попадают на диск",
                                "unsaved edits never reach disk",
                            ),
                        ] {
                            ui.horizontal(|ui| {
                                ui.spacing_mut().item_spacing.x = 8.0;
                                dot(ui, p.faint, 2.4);
                                ui.add(
                                    Label::new(RichText::new(text).size(12.0).color(p.dim))
                                        .wrap(),
                                );
                            });
                            ui.add_space(5.0);
                        }
                        ui.add_space(4.0);
                        Frame::new()
                            .fill(p.bg)
                            .stroke(Stroke::new(1.0, p.stroke))
                            .corner_radius(CORNER_SM)
                            .inner_margin(Margin::same(10))
                            .show(ui, |ui| {
                                ui.set_min_width(ui.available_width());
                                ui.label(
                                    RichText::new(tr(
                                        lang,
                                        "Локальная проверка смотрит только форму YAML. Окончательный вердикт даёт демон при сохранении.",
                                        "Local validation checks the YAML shape only. The daemon returns the final verdict on save.",
                                    ))
                                    .size(11.0)
                                    .color(p.faint),
                                );
                            });
                    });
                },
            );
        });
        ui.add_space(8.0);
        ui.label(
            RichText::new(tr(
                lang,
                "Панель никогда не показывает секреты сверх того, что прислал демон в config_yaml.",
                "The panel never displays secrets beyond what the daemon sends in config_yaml.",
            ))
            .size(10.5)
            .color(p.dim),
        );
        if let Some(action) = pending {
            self.dispatch_action(action);
        }
    }

    fn settings(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let mut refresh = false;
        let lang_before = self.prefs.lang;
        let lang = self.prefs.lang;
        let auto_before = self.auto_refresh;
        let interval_before = self.prefs.refresh_s;
        let mode_label = mode_badge(self.mode(), lang);
        let is_live = self.mode() == ApiMode::Live;
        let endpoint = self.endpoint();
        let token_configured = self.token_configured;
        let conn_label = self
            .conn
            .map(ConnectionState::label)
            .unwrap_or("STOPPED")
            .to_owned();
        let conn_detail = self.conn_detail.clone();
        let conn_attempt = self.conn_attempt;
        let conn_retry_s = self.conn_retry_s;
        let snapshot_age = age_label_lang(self.snapshot_age(), lang);
        let last_error = self.error.clone().unwrap_or_default();
        let events_label = match &self.backend {
            Backend::Remote(_) => conn_label.clone(),
            Backend::Local(_) if self.events.is_some() => {
                tr(lang, "подключён", "connected").to_owned()
            }
            Backend::Local(_) => tr(lang, "нет потока", "no stream").to_owned(),
            Backend::Failed { .. } => tr(lang, "ОСТАНОВЛЕН", "STOPPED").to_owned(),
        };
        let sse_ok = matches!(&self.backend, Backend::Local(_)) && self.events.is_some();
        let mut prefs_lang = lang;
        let autostart_state = self.autostart_status();
        let autostart_error = self.autostart_error.clone();
        let mut autostart_toggle = None;
        let snapshot_info = self.snap.as_ref().map(|snap| {
            (
                snap.generated_at_ms,
                snap.providers.len(),
                snap.app_version.clone(),
                snap.settings.clone(),
            )
        });
        let mode_color = if is_live { p.ok } else { p.accent };
        let token_color = if token_configured { p.ok } else { p.warn };
        let sse_color = if sse_ok { p.ok } else { p.warn };
        let provider_count_label = snapshot_info
            .as_ref()
            .map(|(_, count, _, _)| count.to_string())
            .unwrap_or_else(|| "—".to_owned());
        let version_label = snapshot_info
            .as_ref()
            .map(|(_, _, version, _)| version.as_str())
            .unwrap_or("—");
        // Open instrument rail instead of wrapping the whole status row in
        // another rounded box. Values get room to breathe; actions sit on the
        // right rail exactly like the journal toolbar.
        ui.horizontal(|ui| {
            ui.spacing_mut().item_spacing.x = 18.0;
            settings_status_item(
                ui,
                &p,
                tr(lang, "СНИМОК", "SNAPSHOT"),
                &snapshot_age,
                p.text,
            );
            settings_vline(ui, &p);
            settings_status_item(
                ui,
                &p,
                tr(lang, "ПРОВАЙДЕРЫ", "PROVIDERS"),
                &provider_count_label,
                p.text,
            );
            settings_vline(ui, &p);
            settings_status_item(
                ui,
                &p,
                tr(lang, "ТОКЕН", "TOKEN"),
                if token_configured {
                    tr(lang, "задан", "set")
                } else {
                    tr(lang, "не задан", "missing")
                },
                token_color,
            );
            settings_vline(ui, &p);
            settings_status_item(ui, &p, tr(lang, "ВЕРСИЯ", "VERSION"), version_label, p.dim);
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.spacing_mut().item_spacing.x = 10.0;
                if primary_button(ui, &p, tr(lang, "Редактор конфига", "Config editor")).clicked()
                {
                    self.screen = Screen::ConfigEditor;
                }
                if secondary_button(ui, &p, tr(lang, "Обновить", "Refresh"))
                    .on_hover_text(tr(
                        lang,
                        "запросить свежий снимок сейчас",
                        "request a fresh snapshot now",
                    ))
                    .clicked()
                {
                    refresh = true;
                }
            });
        });
        ui.add_space(6.0);
        hline(ui, &p);
        ui.add_space(6.0);
        two_columns(ui, 24.0, |cols| {
            flat(&mut cols[0], &p, |ui| {
                ui.set_min_width(ui.available_width());
                ui.spacing_mut().item_spacing.y = 0.0;
                section(
                    ui,
                    &p,
                    tr(lang, "Интерфейс", "Interface"),
                    tr(lang, "локальные настройки", "local preferences"),
                );
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(tr(lang, "Язык", "Language"))
                            .size(12.5)
                            .color(p.dim),
                    );
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        let mut pick = prefs_lang;
                        if segmented(
                            ui,
                            &p,
                            &[(Lang::Ru, "RU"), (Lang::En, "EN")],
                            &mut pick,
                            38.0,
                        ) {
                            prefs_lang = pick;
                        }
                    });
                });
                hline(ui, &p);
                toggle_row(
                    ui,
                    &p,
                    &mut self.auto_refresh,
                    tr(lang, "Автообновление снимка", "Auto-refresh snapshot"),
                );
                ui.add_space(2.0);
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(tr(lang, "Интервал", "Interval"))
                            .size(12.5)
                            .color(p.dim),
                    );
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        let suffix = tr(lang, "с", "s");
                        let intervals: Vec<(u64, String)> = [1_u64, 3, 5, 10, 30, 60]
                            .into_iter()
                            .map(|seconds| (seconds, format!("{seconds} {suffix}")))
                            .collect();
                        ui.add_enabled_ui(self.auto_refresh, |ui| {
                            segmented(ui, &p, &intervals, &mut self.prefs.refresh_s, 30.0);
                        });
                    });
                });
                hline(ui, &p);
                toggle_row(
                    ui,
                    &p,
                    &mut self.logs.follow,
                    tr(lang, "Прокручивать журнал к хвосту", "Follow log tail"),
                );
            });
            flat(&mut cols[1], &p, |ui| {
                ui.set_min_width(ui.available_width());
                ui.spacing_mut().item_spacing.y = 0.0;
                section(
                    ui,
                    &p,
                    tr(lang, "API", "API"),
                    tr(lang, "источник данных панели", "panel data source"),
                );
                ui.horizontal(|ui| {
                    ui.spacing_mut().item_spacing.x = 22.0;
                    settings_status_item(ui, &p, tr(lang, "РЕЖИМ", "MODE"), mode_label, mode_color);
                    settings_status_item(ui, &p, tr(lang, "SSE", "SSE"), &events_label, sse_color);
                });
                hline(ui, &p);
                ui.label(
                    RichText::new(tr(lang, "Адрес API", "API endpoint"))
                        .size(11.5)
                        .color(p.faint),
                );
                ui.add_space(3.0);
                ui.add(
                    Label::new(
                        RichText::new(&endpoint)
                            .size(12.5)
                            .monospace()
                            .color(p.text),
                    )
                    .truncate(),
                )
                .on_hover_text(&endpoint);
                ui.add_space(10.0);
                kv_wide(
                    ui,
                    &p,
                    tr(lang, "Токен", "Bearer token"),
                    if token_configured {
                        tr(
                            lang,
                            "задан (не показывается)",
                            "configured (not displayed)",
                        )
                    } else {
                        tr(lang, "не задан", "missing")
                    },
                );
                if is_live {
                    kv_wide(
                        ui,
                        &p,
                        tr(lang, "Попытка", "Attempt"),
                        &format!("{} · retry {}s", conn_attempt, conn_retry_s),
                    );
                }
                if let Some((generated_at_ms, provider_count, app_version, _)) = &snapshot_info {
                    kv_wide(
                        ui,
                        &p,
                        tr(lang, "Снимок", "Snapshot"),
                        &format!(
                            "{} ({} {})",
                            format_clock_ms(*generated_at_ms),
                            provider_count,
                            tr(lang, "провайдеров", "providers")
                        ),
                    );
                    kv_wide(ui, &p, tr(lang, "Версия", "Version"), app_version);
                }
                if !conn_detail.is_empty() {
                    kv_wide(
                        ui,
                        &p,
                        tr(lang, "Ошибка SSE", "SSE error"),
                        &truncate_text(&conn_detail, 160),
                    );
                }
                if !last_error.is_empty() {
                    kv_wide(
                        ui,
                        &p,
                        tr(lang, "Последняя ошибка", "Last error"),
                        &truncate_text(&last_error, 160),
                    );
                }
                ui.add_space(2.0);
                ui.label(
                    RichText::new(tr(
                        lang,
                        "HTTP snapshot · SSE · POST · токен не печатается",
                        "HTTP snapshot · SSE · POST · token is never printed",
                    ))
                    .size(11.5)
                    .color(p.dim),
                );
            });
        });
        if prefs_lang != lang_before {
            self.prefs.lang = prefs_lang;
        }
        let new_auto = self.auto_refresh;
        if new_auto != auto_before {
            self.set_auto_refresh(new_auto);
        }
        let new_interval = self.prefs.refresh_s;
        if new_interval != interval_before {
            self.set_refresh_interval(new_interval);
        }
        let lang = self.prefs.lang;
        ui.add_space(4.0);
        let server_items: Vec<(String, String)> = if let Some((_, _, _, settings)) = &snapshot_info
        {
            vec![
                ("data-root".to_owned(), settings.data_root.clone()),
                ("gateway".to_owned(), settings.gateway_addr.clone()),
                ("admin/UI".to_owned(), settings.admin_addr.clone()),
                ("pool".to_owned(), settings.pool_addr.clone()),
                (
                    tr(lang, "Хранение логов", "Log retention").to_owned(),
                    format!(
                        "{} {}",
                        settings.log_retention_days,
                        tr(lang, "дней", "days")
                    ),
                ),
                ("build".to_owned(), settings.build.clone()),
            ]
        } else {
            Vec::new()
        };
        let about_items = vec![
            ("rr-ui".to_owned(), UI_VERSION.to_owned()),
            ("eframe".to_owned(), EFRAME_VERSION.to_owned()),
            ("egui".to_owned(), EGUI_VERSION.to_owned()),
            (
                tr(lang, "Рендерер", "Renderer").to_owned(),
                tr(lang, "glow / OpenGL", "glow / OpenGL").to_owned(),
            ),
            (
                "wry/webview".to_owned(),
                tr(lang, "не используется", "not used").to_owned(),
            ),
            (
                "theme".to_owned(),
                tr(lang, "графит", "graphite").to_owned(),
            ),
        ];
        flat(ui, &p, |ui| {
            section(
                ui,
                &p,
                tr(lang, "Среда", "Environment"),
                tr(
                    lang,
                    "снимок rust-router и нативная оболочка",
                    "rust-router snapshot and native shell",
                ),
            );
            let full = ui.available_width();
            let gutter = 18.0;
            let col_w = ((full - gutter * 2.0 - 2.0) / 3.0).max(160.0);
            ui.horizontal_top(|ui| {
                ui.spacing_mut().item_spacing.x = 0.0;
                ui.allocate_ui_with_layout(
                    egui::vec2(col_w, 0.0),
                    Layout::top_down(Align::Min),
                    |ui| {
                        ui.set_width(col_w - 14.0);
                        ui.spacing_mut().item_spacing.y = 0.0;
                        ui.add(Label::new(crate::home::spaced_job(
                            &tr(lang, "Сервер", "Server").to_uppercase(),
                            9.5,
                            p.dim,
                            1.4,
                        )));
                        ui.add_space(8.0);
                        if server_items.is_empty() {
                            ui.label(
                                RichText::new(tr(lang, "нет снимка", "no snapshot"))
                                    .size(12.0)
                                    .color(p.dim),
                            );
                        } else {
                            for (label, value) in &server_items {
                                kv_wide(ui, &p, label, value);
                            }
                            ui.add_space(2.0);
                            ui.label(
                                RichText::new(tr(
                                    lang,
                                    "снимок rust-router · только чтение",
                                    "rust-router snapshot · read only",
                                ))
                                .size(11.0)
                                .color(p.faint),
                            );
                        }
                    },
                );
                let (divider, _) =
                    ui.allocate_exact_size(Vec2::new(1.0, 208.0), Sense::hover());
                ui.painter().rect_filled(divider, CornerRadius::ZERO, p.stroke);
                ui.add_space(gutter);
                ui.allocate_ui_with_layout(
                    egui::vec2(col_w, 0.0),
                    Layout::top_down(Align::Min),
                    |ui| {
                        ui.set_width(col_w - 14.0);
                        ui.spacing_mut().item_spacing.y = 0.0;
                        ui.add(Label::new(crate::home::spaced_job(
                            &tr(lang, "Автозапуск", "Autostart").to_uppercase(),
                            9.5,
                            p.dim,
                            1.4,
                        )));
                        ui.add_space(8.0);
                        if autostart_state.supported {
                            let mut enabled = autostart_state.enabled;
                            if toggle_row(
                                ui,
                                &p,
                                &mut enabled,
                                tr(
                                    lang,
                                    "Запускать rust-router при входе",
                                    "Start rust-router at login",
                                ),
                            )
                            .changed()
                            {
                                autostart_toggle = Some(enabled);
                            }
                            ui.add_space(4.0);
                            ui.add(
                                Label::new(
                                    RichText::new(&autostart_state.detail)
                                        .size(11.0)
                                        .color(p.faint),
                                )
                                .wrap(),
                            );
                        } else {
                            let mut unavailable = false;
                            ui.add_enabled_ui(false, |ui| {
                                toggle_row(
                                    ui,
                                    &p,
                                    &mut unavailable,
                                    tr(
                                        lang,
                                        "Запускать rust-router при входе",
                                        "Start rust-router at login",
                                    ),
                                );
                            })
                            .response
                            .on_hover_text(tr(
                                lang,
                                "нужен --stack-script; автозапуск не настроен",
                                "requires --stack-script; autostart is not configured",
                            ));
                            ui.add_space(4.0);
                            ui.add(
                                Label::new(
                                    RichText::new(tr(
                                        lang,
                                        "лаунчер не настроен; запустите панель с --stack-script",
                                        "launcher not configured; start the panel with --stack-script",
                                    ))
                                    .size(11.0)
                                    .color(p.faint),
                                )
                                .wrap(),
                            );
                        }
                        if let Some(err) = &autostart_error {
                            ui.add_space(4.0);
                            ui.add(
                                Label::new(RichText::new(err).size(11.0).color(p.err)).wrap(),
                            );
                        }
                    },
                );
                let (divider, _) =
                    ui.allocate_exact_size(Vec2::new(1.0, 208.0), Sense::hover());
                ui.painter().rect_filled(divider, CornerRadius::ZERO, p.stroke);
                ui.add_space(gutter);
                ui.allocate_ui_with_layout(
                    egui::vec2(col_w, 0.0),
                    Layout::top_down(Align::Min),
                    |ui| {
                        ui.set_width(col_w - 14.0);
                        ui.spacing_mut().item_spacing.y = 0.0;
                        ui.add(Label::new(crate::home::spaced_job(
                            &tr(lang, "О программе", "About").to_uppercase(),
                            9.5,
                            p.dim,
                            1.4,
                        )));
                        ui.add_space(8.0);
                        for (label, value) in &about_items {
                            kv_wide(ui, &p, label, value);
                        }
                        ui.add_space(2.0);
                        ui.add(
                            Label::new(
                                RichText::new(tr(
                                    lang,
                                    "egui · без Wails-биндингов · один процесс сможет поднять оба демона.",
                                    "egui · no Wails bindings · one process can later host both daemons.",
                                ))
                                .size(11.0)
                                .color(p.faint),
                            )
                            .wrap(),
                        );
                    },
                );
            });
        });
        if let Some(enabled) = autostart_toggle {
            if let Some(script) = self.stack_script.clone() {
                match autostart::set_enabled(&script, enabled) {
                    Ok(status) => {
                        self.autostart_status = Some(status);
                        self.autostart_error = None;
                    }
                    Err(err) => self.autostart_error = Some(err),
                }
            }
        }
        if refresh {
            self.request_refresh();
        }
    }

    fn provider_detail(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let lang = self.prefs.lang;
        let name = self.selected_provider.clone().unwrap_or_default();
        let mut back = false;
        let mut pending: Option<UiAction> = None;
        let mut edit = self.provider_edit.clone();
        let mut keys_form = self.provider_keys_form.clone();
        let mut provider_tab = self.provider_tab;
        let mut model_sort = self.provider_model_sort;
        let mut model_q = self.provider_model_q.clone();
        let mut edit_saved = false;
        let mut edit_cancelled = false;
        if self.snap.is_none() {
            self.empty_state(ui, lang);
            return;
        }
        let snap = self.snap.as_ref().unwrap();
        let Some(provider) = snap.provider(&name) else {
            ui.label(
                RichText::new(tr(lang, "Провайдер не найден", "Provider not found")).color(p.err),
            );
            if ui.button(tr(lang, "Назад", "Back")).clicked() {
                self.screen = Screen::Providers;
            }
            return;
        };
        let (state_label, state_color) = match provider.state {
            ProviderState::Ok => (tr(lang, "в сети", "online"), p.ok),
            ProviderState::Degraded => (tr(lang, "деградация", "degraded"), p.warn),
            ProviderState::Down => (tr(lang, "недоступен", "down"), p.err),
            ProviderState::Disabled => (tr(lang, "выключен", "disabled"), p.faint),
            ProviderState::Unknown => (tr(lang, "неизвестно", "unknown"), p.faint),
        };
        ui.horizontal(|ui| {
            if quiet_button(
                ui,
                &p,
                &format!("‹ {}", tr(lang, "Провайдеры", "Providers")),
            )
            .clicked()
            {
                back = true;
            }
            ui.add_space(8.0);
            dot(ui, state_color, 3.5);
            ui.label(
                RichText::new(&provider.name)
                    .size(14.5)
                    .strong()
                    .color(p.text),
            );
            ui.label(RichText::new(state_label).size(11.5).color(state_color));
            badge(ui, &p, &provider.kind, p.info);
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                for (label, value) in [
                    (
                        tr(lang, "ключи", "keys"),
                        format!("{}/{}", provider.keys_healthy, provider.keys_total),
                    ),
                    (
                        tr(lang, "модели", "models"),
                        provider.model_ids().len().to_string(),
                    ),
                    (
                        tr(lang, "egress", "egress"),
                        truncate_text(&provider.egress, 22),
                    ),
                    (
                        tr(lang, "auth", "auth"),
                        truncate_text(&provider.auth_mode, 16),
                    ),
                ] {
                    ui.add_space(14.0);
                    ui.label(RichText::new(value).size(11.5).monospace().color(p.text));
                    ui.label(RichText::new(label).size(11.0).color(p.faint));
                }
            });
        });
        ui.add_space(10.0);
        let tabs = [
            (
                ProviderTab::Summary,
                tr(lang, "Сводка", "Overview").to_owned(),
            ),
            (
                ProviderTab::Keys,
                format!(
                    "{} · {}/{}",
                    tr(lang, "Ключи", "Keys"),
                    provider.keys_healthy,
                    provider.keys_total
                ),
            ),
            (
                ProviderTab::Models,
                format!(
                    "{} · {}",
                    tr(lang, "Модели", "Models"),
                    provider.model_ids().len()
                ),
            ),
            (
                ProviderTab::Connection,
                tr(lang, "Связь", "Connection").to_owned(),
            ),
        ];
        flat_tabs(ui, &p, &tabs, &mut provider_tab);
        ui.add_space(3.0);
        hline(ui, &p);
        ui.add_space(2.0);
        if keys_form
            .as_ref()
            .is_none_or(|form| form.provider != provider.name)
        {
            keys_form = Some(ProviderKeysForm {
                provider: provider.name.clone(),
                add_text: String::new(),
                filter: String::new(),
            });
        }
        let book_reason = snap.unavailable_for("book");
        if provider_tab == ProviderTab::Connection {
            if let Some(form) = edit.as_mut().filter(|form| form.name == provider.name) {
                flat(ui, &p, |ui| {
                    ui.set_min_width(ui.available_width());
                    section(
                        ui,
                        &p,
                        tr(lang, "Настройки провайдера", "Provider settings"),
                        &format!(
                            "{} · {}",
                            provider.name,
                            tr(lang, "ключи не меняются", "keys stay untouched")
                        ),
                    );
                    ui.add_space(8.0);
                    let head = |ui: &mut Ui, label: &str, hint: &str| {
                        ui.horizontal(|ui| {
                            ui.spacing_mut().item_spacing.x = 6.0;
                            field_label(ui, &p, label);
                            if !hint.is_empty() {
                                ui.label(RichText::new(hint).size(10.0).color(p.faint));
                            }
                        });
                        ui.add_space(4.0);
                    };
                    head(ui, tr(lang, "Маршрут", "Route").to_uppercase().as_str(), "");
                    ui.columns(2, |cols| {
                        cols[0].vertical(|ui| {
                            head(ui, "Base URL", "");
                            let r = ui.add(
                                TextEdit::singleline(&mut form.base_url)
                                    .desired_width(f32::INFINITY)
                                    .font(egui::TextStyle::Monospace)
                                    .hint_text("https://api.example/v1"),
                            );
                            name_widget(&r, egui::accesskit::Role::TextInput, "base_url");
                            ui.add_space(10.0);
                            ui.horizontal(|ui| {
                                ui.spacing_mut().item_spacing.x = 10.0;
                                ui.vertical(|ui| {
                                    head(ui, tr(lang, "Транспорт", "Transport"), "");
                                    let mut transport_pick = form.transport.as_str();
                                    if segmented(
                                        ui,
                                        &p,
                                        &[("direct", "direct"), ("gate", "gate")],
                                        &mut transport_pick,
                                        58.0,
                                    ) {
                                        form.transport = transport_pick.to_owned();
                                    }
                                });
                                ui.vertical(|ui| {
                                    head(ui, tr(lang, "Таймаут, с", "Timeout, s"), "");
                                    let timeout = ui.add(
                                        egui::DragValue::new(&mut form.timeout_s)
                                            .range(1..=3600)
                                            .speed(5),
                                    );
                                    name_widget(
                                        &timeout,
                                        egui::accesskit::Role::SpinButton,
                                        "timeout_s",
                                    );
                                });
                            });
                            ui.add_space(10.0);
                            head(ui, tr(lang, "Авторизация", "Auth mode"), "");
                            let auth = egui::ComboBox::from_id_salt("provider-auth-mode")
                                .width(ui.available_width().min(180.0))
                                .selected_text(&form.auth_mode)
                                .show_ui(ui, |ui| {
                                    for mode in ["bearer", "header", "none", "public"] {
                                        ui.selectable_value(
                                            &mut form.auth_mode,
                                            mode.to_owned(),
                                            mode,
                                        );
                                    }
                                });
                            name_widget(
                                &auth.response,
                                egui::accesskit::Role::ComboBox,
                                "auth_mode",
                            );
                        });
                        cols[1].vertical(|ui| {
                            head(
                                ui,
                                tr(lang, "Модели", "Models"),
                                tr(
                                    lang,
                                    "через запятую · пусто = wildcard",
                                    "comma separated · empty = wildcard",
                                ),
                            );
                            let r = ui.add(
                                TextEdit::singleline(&mut form.models)
                                    .desired_width(f32::INFINITY)
                                    .font(egui::TextStyle::Monospace)
                                    .hint_text("muse-spark, glm-5.2"),
                            );
                            name_widget(&r, egui::accesskit::Role::TextInput, "models");
                            ui.add_space(10.0);
                            head(
                                ui,
                                tr(lang, "Прокси", "Proxy"),
                                tr(
                                    lang,
                                    "только для этого провайдера",
                                    "for this provider only",
                                ),
                            );
                            let r = ui.add(
                                TextEdit::singleline(&mut form.proxy)
                                    .desired_width(f32::INFINITY)
                                    .font(egui::TextStyle::Monospace)
                                    .hint_text("http://127.0.0.1:port"),
                            );
                            name_widget(&r, egui::accesskit::Role::TextInput, "proxy");
                            ui.add_space(10.0);
                            head(
                                ui,
                                "User-Agent",
                                tr(lang, "пусто = по умолчанию", "empty = default"),
                            );
                            let r = ui.add(
                                TextEdit::singleline(&mut form.user_agent)
                                    .desired_width(f32::INFINITY)
                                    .font(egui::TextStyle::Monospace)
                                    .hint_text("opencode/…"),
                            );
                            name_widget(&r, egui::accesskit::Role::TextInput, "user_agent");
                        });
                    });
                    ui.add_space(12.0);
                    hline(ui, &p);
                    ui.add_space(10.0);
                    head(
                        ui,
                        tr(lang, "Совместимость", "Compatibility")
                            .to_uppercase()
                            .as_str(),
                        "",
                    );
                    ui.columns(2, |cols| {
                        cols[0].vertical(|ui| {
                            ui.horizontal(|ui| {
                                ui.spacing_mut().item_spacing.x = 10.0;
                                switch(ui, &p, &mut form.responses_api);
                                ui.vertical(|ui| {
                                    ui.spacing_mut().item_spacing.y = 1.0;
                                    ui.label(
                                        RichText::new(tr(lang, "Responses API", "Responses API"))
                                            .size(12.0)
                                            .color(p.text),
                                    );
                                    ui.label(
                                        RichText::new(tr(
                                            lang,
                                            "передавать запросы через /responses",
                                            "route requests through /responses",
                                        ))
                                        .size(10.5)
                                        .color(p.faint),
                                    );
                                });
                            });
                        });
                        cols[1].vertical(|ui| {
                            head(
                                ui,
                                tr(lang, "Модели Responses", "Responses models"),
                                tr(lang, "через запятую", "comma separated"),
                            );
                            let r = ui.add(
                                TextEdit::singleline(&mut form.responses_models)
                                    .desired_width(f32::INFINITY)
                                    .font(egui::TextStyle::Monospace)
                                    .hint_text("muse-spark, …"),
                            );
                            name_widget(&r, egui::accesskit::Role::TextInput, "responses_models");
                        });
                    });
                    ui.add_space(10.0);
                    ui.horizontal(|ui| {
                        ui.spacing_mut().item_spacing.x = 10.0;
                        switch(ui, &p, &mut form.sync_prune);
                        ui.vertical(|ui| {
                            ui.spacing_mut().item_spacing.y = 1.0;
                            ui.label(
                                RichText::new(tr(
                                    lang,
                                    "Удалять исчезнувшие модели",
                                    "Prune missing models",
                                ))
                                .size(12.0)
                                .color(p.text),
                            );
                            ui.label(
                                RichText::new(tr(
                                    lang,
                                    "sync_provider_models уберёт их из конфига",
                                    "sync_provider_models removes them from config",
                                ))
                                .size(10.5)
                                .color(p.faint),
                            );
                        });
                    });
                    ui.add_space(12.0);
                    hline(ui, &p);
                    ui.add_space(8.0);
                    ui.horizontal(|ui| {
                        if primary_button(ui, &p, tr(lang, "Сохранить", "Save"))
                            .on_hover_text(tr(
                                lang,
                                "применяется к живому роутеру и сохраняется в data_root",
                                "applied to the live router and persisted in data_root",
                            ))
                            .clicked()
                        {
                            pending = Some(UiAction::UpsertProvider {
                                name: form.name.clone(),
                                base_url: form.base_url.trim().to_owned(),
                                models: split_csv(&form.models),
                                api_keys: Vec::new(),
                                transport: form.transport.clone(),
                                proxy: (!form.proxy.trim().is_empty())
                                    .then(|| form.proxy.trim().to_owned()),
                                auth_mode: Some(form.auth_mode.clone()),
                                user_agent: Some(form.user_agent.trim().to_owned()),
                                headers: None,
                                disabled_models: None,
                                model_reasoning: None,
                                timeout_s: Some(form.timeout_s),
                                responses_api: Some(form.responses_api),
                                responses_models: Some(split_csv(&form.responses_models)),
                                key_swap: None,
                                error_policy: None,
                            });
                            edit_saved = true;
                        }
                        if secondary_button(ui, &p, tr(lang, "Отмена", "Cancel")).clicked() {
                            edit_cancelled = true;
                        }
                        ui.label(
                            RichText::new(tr(
                                lang,
                                "изменения применятся сразу после сохранения",
                                "changes apply immediately after save",
                            ))
                            .size(10.5)
                            .color(p.faint),
                        );
                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            let label = if form.confirm_delete {
                                tr(lang, "Точно удалить?", "Confirm delete")
                            } else {
                                tr(lang, "Удалить провайдера", "Delete provider")
                            };
                            let color = if form.confirm_delete { p.err } else { p.dim };
                            let del =
                                egui::Button::new(RichText::new(label).size(11.5).color(color))
                                    .fill(Color32::TRANSPARENT)
                                    .stroke(Stroke::new(
                                        1.0,
                                        if form.confirm_delete {
                                            p.err.gamma_multiply(0.55)
                                        } else {
                                            p.stroke
                                        },
                                    ))
                                    .corner_radius(CORNER_SM)
                                    .min_size(Vec2::new(0.0, crate::theme::CONTROL_H_MD));
                            if ui
                                .add(del)
                                .on_hover_text(tr(
                                    lang,
                                    "первое нажатие просит подтверждение, второе удаляет",
                                    "first click asks to confirm, second click deletes",
                                ))
                                .clicked()
                            {
                                if form.confirm_delete {
                                    pending = Some(UiAction::DeleteProvider {
                                        name: form.name.clone(),
                                    });
                                    edit_saved = true;
                                } else {
                                    form.confirm_delete = true;
                                }
                            }
                        });
                    });
                });
            }
        }
        if provider_tab == ProviderTab::Summary {
            ui.add_space(8.0);
            ui.columns(4, |cols| {
                kpi(
                    &mut cols[0],
                    &p,
                    tr(lang, "Запросы", "Requests"),
                    &compact_int(provider.requests),
                    &format!(
                        "{} {}",
                        compact_int(provider.errors),
                        tr(lang, "ошибок", "errors")
                    ),
                    p.text,
                );
                kpi(
                    &mut cols[1],
                    &p,
                    tr(lang, "Доля ошибок", "Error rate"),
                    &format!("{:.1}%", provider.error_rate() * 100.0),
                    tr(lang, "за всё время", "all time"),
                    if provider.error_rate() < 0.05 {
                        p.ok
                    } else {
                        p.warn
                    },
                );
                kpi(
                    &mut cols[2],
                    &p,
                    "p95",
                    &format!("{} ms", provider.latency_ms),
                    tr(lang, "задержка", "latency"),
                    p.info,
                );
                kpi(
                    &mut cols[3],
                    &p,
                    tr(lang, "Ключи", "Keys"),
                    &format!("{}/{}", provider.keys_healthy, provider.keys_total),
                    tr(lang, "здоровые / всего", "healthy / total"),
                    if provider.keys_healthy == provider.keys_total {
                        p.ok
                    } else {
                        p.warn
                    },
                );
            });
            ui.add_space(10.0);
            let rows: Vec<&crate::model::HealthRow> = snap
                .health
                .iter()
                .filter(|row| row.name.is_empty() || row.name == provider.name)
                .collect();
            if rows.is_empty() {
                // An empty table with one warning looked like a broken card: the
                // header row stretched 900 px while a single line hid in the
                // corner. Until the first probe, show the probe contract itself.
                flat(ui, &p, |ui| {
                    ui.horizontal(|ui| {
                    ui.vertical(|ui| {
                        ui.label(
                            RichText::new(tr(lang, "Маршрут ещё не пробован", "Route not probed yet"))
                                .size(13.0)
                                .strong()
                                .color(p.text),
                        );
                        ui.label(
                            RichText::new(tr(
                                lang,
                                "healthcheck запрашивает /models через тот же egress, которым пойдёт трафик.",
                                "healthcheck calls /models through the same egress that will carry traffic.",
                            ))
                            .size(10.5)
                            .color(p.dim),
                        );
                        ui.add_space(5.0);
                        ui.horizontal(|ui| {
                            for (label, value) in [
                                (tr(lang, "адрес", "address"), provider.base_url.as_str()),
                                (tr(lang, "egress", "egress"), provider.egress.as_str()),
                                (
                                    tr(lang, "модели", "models"),
                                    if provider.model_ids().is_empty() {
                                        "—"
                                    } else {
                                        "configured"
                                    },
                                ),
                            ] {
                                ui.vertical(|ui| {
                                    ui.label(
                                        RichText::new(label.to_uppercase())
                                            .size(9.0)
                                            .monospace()
                                            .color(p.faint),
                                    );
                                    ui.label(
                                        RichText::new(truncate_text(value, 42))
                                            .size(10.0)
                                            .monospace()
                                            .color(p.dim),
                                    );
                                });
                                ui.add_space(16.0);
                            }
                        });
                    });
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if ui
                            .button(tr(lang, "Проверить сейчас", "Run healthcheck"))
                            .clicked()
                        {
                            pending = Some(UiAction::Healthcheck {
                                provider: provider.name.clone(),
                            });
                        }
                    });
                });
                });
            } else {
                flat(ui, &p, |ui| {
                    section(
                        ui,
                        &p,
                        tr(lang, "Проверка маршрутов", "Healthcheck"),
                        tr(
                            lang,
                            "последние пробы маршрутов и моделей",
                            "latest route and model probes",
                        ),
                    );
                    ui.horizontal(|ui| {
                        if ui
                            .button(tr(lang, "Проверить сейчас", "Run healthcheck"))
                            .clicked()
                        {
                            pending = Some(UiAction::Healthcheck {
                                provider: provider.name.clone(),
                            });
                        }
                        ui.label(
                            RichText::new(tr(lang, "действие: проверка", "action: healthcheck"))
                                .size(10.0)
                                .color(p.faint),
                        );
                    });
                    ui.add_space(4.0);
                    {
                        // Explicit column budgets keep the zebra rows and header
                        // reaching the card edge. A natural-width Grid stopped about
                        // 150 px short here and left a visibly unfinished band.
                        let gap = 10.0;
                        let table_w = ui.available_width().max(800.0);
                        let err_w = (table_w - 580.0 - gap * 5.0).max(160.0);
                        let widths = [160.0, 230.0, 70.0, 60.0, 60.0, err_w];
                        ScrollArea::horizontal()
                            .id_salt("provider-healthcheck-scroll")
                            .auto_shrink([false, true])
                            .show(ui, |ui| {
                                ui.set_min_width(table_w);
                                egui::Grid::new("provider-healthcheck-grid")
                                    .min_col_width(0.0)
                                    .num_columns(6)
                                    .spacing([gap, 5.0])
                                    .striped(true)
                                    .show(ui, |ui| {
                                        for (index, (width, label)) in widths
                                            .iter()
                                            .zip([
                                                tr(lang, "Провайдер", "Provider"),
                                                tr(lang, "Маршрут", "Route"),
                                                tr(lang, "Итог", "Status"),
                                                "HTTP",
                                                "ms",
                                                tr(lang, "Ошибка", "Error"),
                                            ])
                                            .enumerate()
                                        {
                                            table_cell_text(
                                                ui,
                                                *width,
                                                (2..=4).contains(&index),
                                                label,
                                                10.0,
                                                p.faint,
                                            );
                                        }
                                        ui.end_row();
                                        for row in rows {
                                            table_cell_text(
                                                ui, widths[0], false, &row.name, 10.0, p.text,
                                            );
                                            let route = if row.route.is_empty() {
                                                &row.channel_type
                                            } else {
                                                &row.route
                                            };
                                            table_cell_text(
                                                ui, widths[1], false, route, 10.0, p.dim,
                                            );
                                            table_cell(ui, widths[2], true, |ui| {
                                                ui.label(
                                                    RichText::new(if row.ok {
                                                        tr(lang, "ok", "ok")
                                                    } else {
                                                        tr(lang, "fail", "fail")
                                                    })
                                                    .size(10.0)
                                                    .color(if row.ok { p.ok } else { p.err }),
                                                );
                                            });
                                            table_cell_text(
                                                ui,
                                                widths[3],
                                                true,
                                                &row.http.to_string(),
                                                10.0,
                                                p.dim,
                                            );
                                            table_cell_text(
                                                ui,
                                                widths[4],
                                                true,
                                                &row.latency_ms.to_string(),
                                                10.0,
                                                p.dim,
                                            );
                                            table_cell(ui, widths[5], false, |ui| {
                                                let error = if row.last_err.is_empty() {
                                                    "—"
                                                } else {
                                                    row.last_err.as_str()
                                                };
                                                ui.add(
                                                    egui::Label::new(
                                                        RichText::new(truncate_text(error, 90))
                                                            .size(10.0)
                                                            .color(if row.last_err.is_empty() {
                                                                p.faint
                                                            } else {
                                                                p.err
                                                            }),
                                                    )
                                                    .truncate(),
                                                )
                                                .on_hover_text(&row.last_err);
                                            });
                                            ui.end_row();
                                        }
                                    });
                            });
                    }
                });
            }
            ui.add_space(10.0);
            flat(ui, &p, |ui| {
                ui.set_min_width(ui.available_width());
                section(
                    ui,
                    &p,
                    tr(lang, "Состояние провайдера", "Provider health"),
                    tr(
                        lang,
                        "breaker, последняя ошибка и выключенные модели",
                        "breaker, last error and disabled models",
                    ),
                );
                // One full-width striped row per fact: label on the left rail,
                // value on the right rail, like the Summary card. The earlier
                // two-column Grid either stopped mid-card or moved nested values
                // to the middle of the card; a single filler column lets the
                // zebra band reach both edges while the value stays on the rail.
                let row_w = ui.available_width();
                egui::Grid::new("provider-health")
                    .min_col_width(0.0)
                    .num_columns(1)
                    .spacing([0.0, 6.0])
                    .striped(true)
                    .show(ui, |ui| {
                        table_cell(ui, row_w, false, |ui| {
                            ui.label(tr(lang, "Breaker", "Breaker"));
                            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                let (color, label) = match provider.breaker.as_str() {
                                    "closed" => (p.ok, "closed"),
                                    "half_open" => (p.warn, "half-open"),
                                    "open" => (p.err, "open"),
                                    other => (p.faint, other),
                                };
                                // Added right-to-left: until sits on the rail,
                                // then the failure count, then the state badge.
                                if provider.breaker_until_s > 0 {
                                    ui.label(
                                        RichText::new(format!(
                                            "{} {}",
                                            tr(lang, "до", "until"),
                                            format_clock_ms(provider.breaker_until_s * 1000)
                                        ))
                                        .size(10.5)
                                        .monospace()
                                        .color(p.warn),
                                    );
                                }
                                ui.label(
                                    RichText::new(format!(
                                        "{} {}",
                                        provider.breaker_failures,
                                        tr(lang, "подряд ошибок", "consecutive failures")
                                    ))
                                    .size(10.5)
                                    .color(p.dim),
                                );
                                badge(ui, &p, label, color);
                            });
                        });
                        ui.end_row();
                        table_cell(ui, row_w, false, |ui| {
                            ui.label(tr(lang, "Последняя ошибка", "Last error"));
                            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                ui.add(
                                    egui::Label::new(
                                        RichText::new(if provider.last_err.is_empty() {
                                            "—".to_owned()
                                        } else {
                                            truncate_text(&provider.last_err, 160)
                                        })
                                        .size(10.5)
                                        .color(
                                            if provider.last_err.is_empty() {
                                                p.faint
                                            } else {
                                                p.err
                                            },
                                        ),
                                    )
                                    .truncate(),
                                )
                                .on_hover_text(&provider.last_err);
                            });
                        });
                        ui.end_row();
                        table_cell(ui, row_w, false, |ui| {
                            ui.label(tr(lang, "Выключенные модели", "Disabled models"));
                            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                if provider.disabled_models.is_empty() {
                                    ui.label(RichText::new("—").size(10.5).color(p.faint));
                                } else {
                                    for model in &provider.disabled_models {
                                        badge(ui, &p, model, p.err);
                                    }
                                }
                            });
                        });
                        ui.end_row();
                    });
            });
        }
        if provider_tab == ProviderTab::Keys {
            ui.add_space(10.0);
            flat(ui, &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Ключи провайдера", "Provider keys"),
                    tr(
                        lang,
                        "пул API-ключей: ротация, дефолт и bulk-добавление",
                        "API key pool: rotation, default and bulk add",
                    ),
                );
                let form = keys_form.get_or_insert_with(|| ProviderKeysForm {
                    provider: provider.name.clone(),
                    add_text: String::new(),
                    filter: String::new(),
                });
                let gap = 10.0;
                let table_w = ui.available_width();
                let usable = (table_w - gap * 4.0).max(400.0);
                let widths = [
                    usable * 0.33,
                    usable * 0.17,
                    usable * 0.16,
                    usable * 0.22,
                    usable * 0.12,
                ];
                if provider.keys.is_empty() {
                    Frame::new()
                        .fill(p.panel_alt)
                        .stroke(Stroke::new(1.0, p.stroke))
                        .corner_radius(CORNER_SM)
                        .inner_margin(Margin::symmetric(14, 11))
                        .show(ui, |ui| {
                            ui.set_min_width(ui.available_width());
                            ui.label(
                                RichText::new(tr(
                                    lang,
                                    "У провайдера ещё нет ключей",
                                    "This provider has no keys yet",
                                ))
                                .size(12.0)
                                .strong()
                                .color(p.text),
                            );
                            ui.label(
                                RichText::new(tr(
                                    lang,
                                    "Вставьте один или несколько ключей ниже — они сразу войдут в ротацию.",
                                    "Paste one or more keys below — they join rotation immediately.",
                                ))
                                .size(10.5)
                                .color(p.dim),
                            );
                        });
                } else {
                    let query = form.filter.trim().to_ascii_lowercase();
                    let shown_keys: Vec<&crate::model::ProviderKeyView> = provider
                        .keys
                        .iter()
                        .filter(|key| {
                            query.is_empty()
                                || key.masked.to_ascii_lowercase().contains(&query)
                                || key.id.to_ascii_lowercase().contains(&query)
                                || key.proxy.to_ascii_lowercase().contains(&query)
                                || ((query == "default" || query == "дефолт") && key.default)
                                || ((query == "off" || query == "выкл") && !key.enabled)
                        })
                        .collect();
                    ui.horizontal(|ui| {
                        ui.spacing_mut().item_spacing.x = 8.0;
                        search_field(
                            ui,
                            &p,
                            &mut form.filter,
                            tr(lang, "ключ, id или прокси", "key, id or proxy"),
                            "provider key search",
                            320.0,
                        );
                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            let count = if query.is_empty() {
                                provider.keys.len().to_string()
                            } else {
                                format!("{} / {}", shown_keys.len(), provider.keys.len())
                            };
                            ui.label(RichText::new(count).size(10.5).monospace().color(p.faint));
                            if !query.is_empty()
                                && quiet_button(ui, &p, tr(lang, "Сбросить", "Reset")).clicked()
                            {
                                form.filter.clear();
                            }
                        });
                    });
                    ui.add_space(6.0);
                    if shown_keys.is_empty() {
                        ui.label(
                            RichText::new(tr(
                                lang,
                                "Ни один ключ не подходит под фильтр.",
                                "No key matches this filter.",
                            ))
                            .size(11.5)
                            .color(p.dim),
                        );
                    } else {
                        let keys_h =
                            (shown_keys.len().min(5) as f32 * 48.0 + 26.0).clamp(120.0, 290.0);
                        ScrollArea::vertical()
                            .id_salt("provider-keys-scroll")
                            .max_height(keys_h)
                            .auto_shrink([false, true])
                            .show(ui, |ui| {
                                egui::Grid::new(("provider-keys", provider.name.as_str()))
                                    .min_col_width(0.0)
                                    .num_columns(5)
                                    .spacing([gap, 8.0])
                                    .striped(true)
                                    .show(ui, |ui| {
                                        for (index, (width, label)) in widths
                                            .iter()
                                            .zip([
                                                tr(lang, "Ключ / ID", "Key / ID"),
                                                tr(lang, "Ротация", "Rotation"),
                                                tr(lang, "Здоровье", "Health"),
                                                tr(lang, "Трафик", "Traffic"),
                                                tr(lang, "Тест", "Test"),
                                            ])
                                            .enumerate()
                                        {
                                            table_cell_text(
                                                ui,
                                                *width,
                                                index == 3,
                                                label,
                                                10.5,
                                                p.faint,
                                            );
                                        }
                                        ui.end_row();
                                        for (row_index, key) in shown_keys.iter().enumerate() {
                                            let proxy_note = if key.proxy.is_empty() {
                                                String::new()
                                            } else {
                                                format!(
                                                    "\n{}: {}",
                                                    tr(
                                                        lang,
                                                        "прокси ключа (не применяется)",
                                                        "key proxy (not applied)"
                                                    ),
                                                    key.proxy
                                                )
                                            };
                                            provider_key_cell(ui, widths[0], false, |ui| {
                                                ui.vertical(|ui| {
                                                    ui.spacing_mut().item_spacing.y = 2.0;
                                                    ui.horizontal(|ui| {
                                                        ui.spacing_mut().item_spacing.x = 6.0;
                                                        ui.label(
                                                            RichText::new(format!(
                                                                "#{}",
                                                                row_index + 1
                                                            ))
                                                            .size(10.5)
                                                            .color(p.faint),
                                                        );
                                                        ui.add(
                                                            egui::Label::new(mono(
                                                                &key.masked,
                                                                12.0,
                                                                p.text,
                                                            ))
                                                            .truncate(),
                                                        )
                                                        .on_hover_text(format!(
                                                            "{}{}",
                                                            key.masked, proxy_note
                                                        ));
                                                    });
                                                    ui.add(
                                                        egui::Label::new(mono(
                                                            &truncate_text(&key.id, 18),
                                                            10.5,
                                                            p.faint,
                                                        ))
                                                        .truncate(),
                                                    )
                                                    .on_hover_text(&key.id);
                                                });
                                            });
                                            provider_key_cell(ui, widths[1], false, |ui| {
                                                ui.horizontal(|ui| {
                                                    ui.spacing_mut().item_spacing.x = 9.0;
                                                    let mut enabled = key.enabled;
                                                    let sw = switch(ui, &p, &mut enabled)
                                                        .on_hover_text(tr(
                                                            lang,
                                                            "включён в ротацию ключей",
                                                            "included in key rotation",
                                                        ));
                                                    name_widget(
                                                        &sw,
                                                        egui::accesskit::Role::Switch,
                                                        format!("key {} enabled", key.id),
                                                    );
                                                    if sw.changed() {
                                                        pending = Some(
                                                            UiAction::SetProviderKeyEnabled {
                                                                provider: provider.name.clone(),
                                                                key_id: key.id.clone(),
                                                                enabled,
                                                            },
                                                        );
                                                    }
                                                    let star = egui::Button::new(
                                                        RichText::new(if key.default {
                                                            "★"
                                                        } else {
                                                            "☆"
                                                        })
                                                        .size(13.0)
                                                        .color(if key.default {
                                                            p.warn
                                                        } else {
                                                            p.faint
                                                        }),
                                                    )
                                                    .fill(Color32::TRANSPARENT)
                                                    .stroke(Stroke::NONE)
                                                    .corner_radius(CORNER_SM);
                                                    if ui
                                                        .add_enabled(key.enabled, star)
                                                        .on_hover_text(tr(
                                                            lang,
                                                            "сделать ключом по умолчанию (пробуется первым)",
                                                            "make this the default key (tried first)",
                                                        ))
                                                        .clicked()
                                                    {
                                                        pending =
                                                            Some(UiAction::SetProviderKeyDefault {
                                                                provider: provider.name.clone(),
                                                                key_id: key.id.clone(),
                                                            });
                                                    }
                                                });
                                            });
                                            provider_key_cell(ui, widths[2], false, |ui| {
                                                ui.vertical(|ui| {
                                                    ui.spacing_mut().item_spacing.y = 2.0;
                                                    let (label, color) = if !key.health_available {
                                                        (tr(lang, "нет данных", "unknown"), p.faint)
                                                    } else if key.healthy {
                                                        (tr(lang, "в норме", "healthy"), p.ok)
                                                    } else {
                                                        (tr(lang, "сбой", "unhealthy"), p.err)
                                                    };
                                                    ui.horizontal(|ui| {
                                                        dot(ui, color, 2.2);
                                                        ui.label(
                                                            RichText::new(label)
                                                                .size(11.5)
                                                                .color(color),
                                                        );
                                                    });
                                                    let backoff_s = if key.backoff_secs > 0 {
                                                        key.backoff_secs
                                                    } else if key.backoff_until_ms > 0 {
                                                        (key.backoff_until_ms
                                                            - snap.generated_at_ms)
                                                            .max(0)
                                                            / 1000
                                                    } else {
                                                        0
                                                    };
                                                    let (detail, detail_color) = if backoff_s > 0 {
                                                        (
                                                            format!(
                                                                "{} {backoff_s}s",
                                                                tr(lang, "пауза", "cool")
                                                            ),
                                                            p.warn,
                                                        )
                                                    } else if key.failures > 0 {
                                                        (
                                                            format!(
                                                                "{} {}",
                                                                key.failures,
                                                                tr(lang, "сбоев", "failures")
                                                            ),
                                                            p.faint,
                                                        )
                                                    } else {
                                                        ("—".to_owned(), p.faint)
                                                    };
                                                    ui.label(mono(&detail, 10.5, detail_color))
                                                        .on_hover_text(format!(
                                                            "{}: {}",
                                                            tr(lang, "сбоев", "failures"),
                                                            key.failures
                                                        ));
                                                });
                                            });
                                            provider_key_cell(ui, widths[3], true, |ui| {
                                                ui.with_layout(
                                                    Layout::top_down(Align::Max),
                                                    |ui| {
                                                        ui.spacing_mut().item_spacing.y = 2.0;
                                                        ui.label(
                                                            RichText::new(format!(
                                                                "{} / {}",
                                                                compact_int(key.requests),
                                                                compact_int(key.errors)
                                                            ))
                                                            .size(12.0)
                                                            .monospace()
                                                            .color(if key.errors > 0 {
                                                                p.err
                                                            } else {
                                                                p.text
                                                            }),
                                                        )
                                                        .on_hover_text(tr(
                                                            lang,
                                                            "запросы / ошибки",
                                                            "requests / errors",
                                                        ));
                                                        let last = key
                                                            .last_used_ms
                                                            .map(|ts| {
                                                                format_age(
                                                                    snap.generated_at_ms,
                                                                    ts,
                                                                )
                                                            })
                                                            .unwrap_or_else(|| "—".to_owned());
                                                        ui.label(mono(&last, 10.5, p.faint))
                                                            .on_hover_text(tr(
                                                                lang,
                                                                "последнее использование",
                                                                "last used",
                                                            ));
                                                    },
                                                );
                                            });
                                            provider_key_cell(ui, widths[4], false, |ui| {
                                                if secondary_button(
                                                    ui,
                                                    &p,
                                                    tr(lang, "Тест", "Test"),
                                                )
                                                .on_hover_text(tr(
                                                    lang,
                                                    "test_key на живом ключе",
                                                    "test_key against the live key",
                                                ))
                                                .clicked()
                                                {
                                                    pending = Some(UiAction::TestKey {
                                                        provider: provider.name.clone(),
                                                        key_id: key.id.clone(),
                                                    });
                                                }
                                            });
                                            ui.end_row();
                                        }
                                    });
                            });
                    }
                }
                ui.add_space(8.0);
                ui.label(
                    RichText::new(tr(lang, "Добавить ключи", "Add keys"))
                        .size(12.0)
                        .color(p.dim),
                );
                ui.add(
                    egui::TextEdit::multiline(&mut form.add_text)
                        .desired_rows(2)
                        .desired_width(f32::INFINITY)
                        .font(egui::TextStyle::Monospace)
                        .hint_text(tr(
                            lang,
                            "sk-…: по одному в строке или через запятую",
                            "sk-…: one per line or comma separated",
                        )),
                );
                ui.horizontal(|ui| {
                    let parsed = parse_provider_keys(&form.add_text);
                    if ui
                        .add_enabled_ui(!parsed.is_empty(), |ui| {
                            secondary_button(ui, &p, tr(lang, "Добавить ключи", "Add keys"))
                        })
                        .inner
                        .on_hover_text(tr(
                            lang,
                            "ключи сохраняются в data_root и сразу попадают в ротацию",
                            "keys persist in data_root and join rotation immediately",
                        ))
                        .clicked()
                    {
                        pending = Some(UiAction::AddProviderKeys {
                            provider: provider.name.clone(),
                            keys: parsed,
                        });
                        form.add_text.clear();
                    }
                    ui.label(
                        RichText::new(tr(
                            lang,
                            "выключенные ключи хранятся, но не используются",
                            "disabled keys are kept but not used",
                        ))
                        .size(11.5)
                        .color(p.faint),
                    );
                });
            });
        }
        if provider_tab == ProviderTab::Models {
            ui.add_space(10.0);
            flat(ui, &p, |ui| {
                let has_all = !provider.models_all.is_empty();
                let enabled_count = provider
                    .models_all
                    .iter()
                    .filter(|model| model.enabled)
                    .count();
                let query = model_q.trim().to_ascii_lowercase();
                let mut rows: Vec<(&str, Option<bool>)> = if has_all {
                    provider
                        .models_all
                        .iter()
                        .map(|entry| (entry.id.as_str(), Some(entry.enabled)))
                        .collect()
                } else {
                    provider
                        .models
                        .iter()
                        .map(|model| (model.as_str(), None))
                        .collect()
                };
                let total = rows.len();
                if !query.is_empty() {
                    rows.retain(|(id, _)| id.to_ascii_lowercase().contains(&query));
                }
                match model_sort {
                    ProviderModelSort::EnabledFirst => {
                        if has_all {
                            rows.sort_by(|a, b| {
                                b.1.cmp(&a.1).then_with(|| {
                                    a.0.to_ascii_lowercase().cmp(&b.0.to_ascii_lowercase())
                                })
                            });
                        }
                    }
                    ProviderModelSort::NameAsc => {
                        rows.sort_by_key(|a| a.0.to_ascii_lowercase());
                    }
                    ProviderModelSort::NameDesc => {
                        rows.sort_by_key(|a| std::cmp::Reverse(a.0.to_ascii_lowercase()));
                    }
                }
                section(
                    ui,
                    &p,
                    tr(lang, "Модели", "Models"),
                    &if has_all {
                        format!(
                            "{enabled_count}/{} {}",
                            provider.models_all.len(),
                            tr(lang, "включено", "enabled")
                        )
                    } else {
                        format!(
                            "{} {}",
                            provider.models.len(),
                            tr(lang, "доступно", "available")
                        )
                    },
                );
                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    ui.spacing_mut().item_spacing.x = 10.0;
                    search_field(
                        ui,
                        &p,
                        &mut model_q,
                        tr(lang, "поиск по модели", "filter models"),
                        "model search",
                        280.0,
                    );
                    let first_label = if has_all {
                        tr(lang, "Сначала включённые", "Enabled first")
                    } else {
                        tr(lang, "По списку", "Configured")
                    };
                    segmented(
                        ui,
                        &p,
                        &[
                            (ProviderModelSort::EnabledFirst, first_label),
                            (ProviderModelSort::NameAsc, "A → Z"),
                            (ProviderModelSort::NameDesc, "Z → A"),
                        ],
                        &mut model_sort,
                        92.0,
                    );
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        let count = if query.is_empty() {
                            total.to_string()
                        } else {
                            format!("{} / {}", rows.len(), total)
                        };
                        ui.label(RichText::new(count).size(10.5).monospace().color(p.faint));
                        if !query.is_empty()
                            && quiet_button(ui, &p, tr(lang, "Сбросить", "Reset")).clicked()
                        {
                            model_q.clear();
                        }
                    });
                });
                if !has_all {
                    ui.add_space(4.0);
                    ui.horizontal(|ui| {
                        ui.spacing_mut().item_spacing.x = 6.0;
                        dot(ui, p.info, 2.0);
                        ui.label(
                            RichText::new(tr(
                                lang,
                                "список из конфига · флаги включения появятся после синхронизации",
                                "configured list · enable switches appear after sync",
                            ))
                            .size(10.5)
                            .color(p.faint),
                        );
                    });
                }
                ui.add_space(8.0);
                if rows.is_empty() {
                    ui.add_space(10.0);
                    ui.label(
                        RichText::new(if total == 0 {
                            tr(lang, "Модели ещё не заданы.", "No models configured yet.")
                        } else {
                            tr(
                                lang,
                                "Ни одна модель не подходит под фильтр.",
                                "No model matches the filter.",
                            )
                        })
                        .size(11.5)
                        .color(p.dim),
                    );
                } else {
                    let gap = 12.0;
                    let table_w = ui.available_width().max(620.0);
                    let enabled_w = 72.0;
                    let reasoning_w = 142.0;
                    let test_w = 88.0;
                    let columns = if has_all { 4 } else { 3 };
                    let model_w = (table_w
                        - gap * (columns - 1) as f32
                        - if has_all { enabled_w } else { 0.0 }
                        - reasoning_w
                        - test_w)
                        .max(220.0);
                    let list_h = ((rows.len().min(8) as f32) * 40.0 + 32.0).clamp(120.0, 340.0);
                    ScrollArea::vertical()
                        .id_salt(("provider-models-scroll", provider.name.as_str()))
                        .max_height(list_h)
                        .auto_shrink([false, true])
                        .show(ui, |ui| {
                            ui.set_min_width(table_w);
                            egui::Grid::new(("provider-models-grid", provider.name.as_str()))
                                .min_col_width(0.0)
                                .num_columns(columns)
                                .spacing([gap, 6.0])
                                .striped(true)
                                .show(ui, |ui| {
                                    table_cell_text(
                                        ui,
                                        model_w,
                                        false,
                                        tr(lang, "Модель", "Model"),
                                        10.5,
                                        p.faint,
                                    );
                                    if has_all {
                                        table_cell_text(
                                            ui,
                                            enabled_w,
                                            true,
                                            tr(lang, "Вкл", "On"),
                                            10.5,
                                            p.faint,
                                        );
                                    }
                                    table_cell_text(
                                        ui,
                                        reasoning_w,
                                        false,
                                        "Reasoning",
                                        10.5,
                                        p.faint,
                                    );
                                    table_cell_text(
                                        ui,
                                        test_w,
                                        false,
                                        tr(lang, "Проба", "Probe"),
                                        10.5,
                                        p.faint,
                                    );
                                    ui.end_row();
                                    for (model_id, enabled_opt) in rows {
                                        let outcome =
                                            self.model_test_result.as_ref().filter(|outcome| {
                                                outcome.provider == provider.name
                                                    && outcome.model == model_id
                                            });
                                        let row_h = match outcome {
                                            Some(outcome) => {
                                                42.0 + if !outcome.preview.is_empty() {
                                                    15.0
                                                } else {
                                                    0.0
                                                } + if !outcome.error.is_empty() {
                                                    15.0
                                                } else {
                                                    0.0
                                                }
                                            }
                                            None => 38.0,
                                        };
                                        ui.allocate_ui_with_layout(
                                            egui::vec2(model_w, row_h),
                                            Layout::top_down(Align::Min),
                                            |ui| {
                                                ui.set_width(model_w);
                                                ui.set_min_height(row_h);
                                                ui.add_space(5.0);
                                                ui.add(
                                                    egui::Label::new(mono(model_id, 12.0, p.text))
                                                        .truncate(),
                                                )
                                                .on_hover_text(model_id);
                                                if let Some(outcome) = outcome {
                                                    let color =
                                                        if outcome.ok { p.ok } else { p.err };
                                                    let status = if outcome.status > 0 {
                                                        format!(
                                                            "HTTP {} · {} ms",
                                                            outcome.status, outcome.ms
                                                        )
                                                    } else {
                                                        format!("{} ms", outcome.ms)
                                                    };
                                                    ui.label(
                                                        RichText::new(status)
                                                            .size(10.5)
                                                            .monospace()
                                                            .color(color),
                                                    );
                                                    if !outcome.preview.is_empty() {
                                                        ui.add(
                                                            egui::Label::new(
                                                                RichText::new(truncate_text(
                                                                    &outcome.preview,
                                                                    180,
                                                                ))
                                                                .size(11.0)
                                                                .color(p.dim),
                                                            )
                                                            .truncate(),
                                                        )
                                                        .on_hover_text(&outcome.preview);
                                                    }
                                                    if !outcome.error.is_empty() {
                                                        ui.add(
                                                            egui::Label::new(
                                                                RichText::new(truncate_text(
                                                                    &outcome.error,
                                                                    180,
                                                                ))
                                                                .size(10.5)
                                                                .monospace()
                                                                .color(p.err),
                                                            )
                                                            .truncate(),
                                                        )
                                                        .on_hover_text(&outcome.error);
                                                    }
                                                }
                                            },
                                        );
                                        if has_all {
                                            provider_row_cell(ui, enabled_w, row_h, true, |ui| {
                                                let mut enabled = enabled_opt.unwrap_or(false);
                                                let sw = switch(ui, &p, &mut enabled)
                                                    .on_hover_text(tr(
                                                        lang,
                                                        "set_model_enabled",
                                                        "set_model_enabled",
                                                    ));
                                                name_widget(
                                                    &sw,
                                                    egui::accesskit::Role::Switch,
                                                    format!("model {model_id} enabled"),
                                                );
                                                if sw.changed() {
                                                    pending = Some(UiAction::SetModelEnabled {
                                                        provider: provider.name.clone(),
                                                        model: model_id.to_owned(),
                                                        enabled,
                                                    });
                                                }
                                            });
                                        }
                                        provider_row_cell(ui, reasoning_w, row_h, false, |ui| {
                                            let current = provider
                                                .model_reasoning
                                                .get(model_id)
                                                .map(String::as_str)
                                                .unwrap_or("");
                                            let mut selected = current.to_owned();
                                            let reasoning = egui::ComboBox::from_id_salt((
                                                "model-reasoning",
                                                provider.name.as_str(),
                                                model_id,
                                            ))
                                            .width(120.0)
                                            .selected_text(if selected.is_empty() {
                                                tr(lang, "по умолчанию", "default")
                                            } else {
                                                selected.as_str()
                                            })
                                            .show_ui(ui, |ui| {
                                                for effort in [
                                                    "", "off", "low", "medium", "high", "max",
                                                    "xhigh",
                                                ] {
                                                    ui.selectable_value(
                                                        &mut selected,
                                                        effort.to_owned(),
                                                        if effort.is_empty() {
                                                            tr(lang, "по умолчанию", "default")
                                                        } else {
                                                            effort
                                                        },
                                                    );
                                                }
                                            });
                                            name_widget(
                                                &reasoning.response,
                                                egui::accesskit::Role::ComboBox,
                                                format!("reasoning {model_id}"),
                                            );
                                            if selected != current {
                                                pending = Some(UiAction::SetModelReasoning {
                                                    provider: provider.name.clone(),
                                                    model: model_id.to_owned(),
                                                    effort: selected,
                                                });
                                            }
                                        });
                                        provider_row_cell(ui, test_w, row_h, false, |ui| {
                                            if secondary_button(ui, &p, tr(lang, "Тест", "Test"))
                                                .on_hover_text(tr(
                                                    lang,
                                                    "отправить короткий запрос этой модели",
                                                    "send a short prompt to this model",
                                                ))
                                                .clicked()
                                            {
                                                pending = Some(UiAction::ModelTest {
                                                    provider: provider.name.clone(),
                                                    model: model_id.to_owned(),
                                                    prompt: "ping".to_owned(),
                                                    max_tokens: 32,
                                                });
                                            }
                                        });
                                        ui.end_row();
                                    }
                                });
                        });
                }
                ui.add_space(8.0);
                ui.horizontal(|ui| {
                    let prune_id =
                        ui.make_persistent_id(("provider-model-prune", provider.name.as_str()));
                    let mut prune =
                        ui.data(|data| data.get_temp::<bool>(prune_id).unwrap_or(false));
                    let sw = switch(ui, &p, &mut prune).on_hover_text(tr(
                        lang,
                        "sync_provider_models удалит модели, которых больше нет у провайдера",
                        "sync_provider_models removes models the provider no longer returns",
                    ));
                    name_widget(&sw, egui::accesskit::Role::Switch, "prune missing models");
                    if sw.changed() {
                        ui.data_mut(|data| data.insert_temp(prune_id, prune));
                    }
                    ui.label(
                        RichText::new(tr(lang, "удалить исчезнувшие", "prune missing"))
                            .size(11.0)
                            .color(p.dim),
                    );
                    ui.add_space(6.0);
                    if secondary_button(ui, &p, tr(lang, "Синхронизировать модели", "Sync models"))
                        .on_hover_text(tr(
                            lang,
                            "sync_provider_models: запросить /models и обновить список",
                            "sync_provider_models: fetch /models and refresh the list",
                        ))
                        .clicked()
                    {
                        pending = Some(UiAction::SyncProviderModels {
                            provider: provider.name.clone(),
                            prune,
                        });
                    }
                    if let Some(result) = &self.model_sync_message {
                        if result.0 == provider.name {
                            ui.label(RichText::new(&result.1).size(10.5).color(if result.2 {
                                p.ok
                            } else {
                                p.err
                            }));
                        }
                    }
                    if provider.name == "deepai-code" {
                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            if secondary_button(
                                ui,
                                &p,
                                tr(lang, "Войти в DeepAI", "DeepAI sign-in"),
                            )
                            .on_hover_text(tr(
                                lang,
                                "открывает браузер и добавляет ключ",
                                "opens the browser and adds the key",
                            ))
                            .clicked()
                            {
                                pending = Some(UiAction::DeepAILogin {
                                    provider: provider.name.clone(),
                                });
                            }
                        });
                    }
                });
            });
        }
        if provider_tab == ProviderTab::Connection {
            ui.add_space(10.0);
            let timeout = provider.timeout_s.to_string();
            let user_agent = if provider.user_agent.is_empty() {
                tr(lang, "по умолчанию", "default")
            } else {
                provider.user_agent.as_str()
            };
            let auth_mode = if provider.auth_mode.is_empty() {
                "—"
            } else {
                provider.auth_mode.as_str()
            };
            let health = snap.health.iter().find(|row| row.name == provider.name);
            two_columns(ui, 24.0, |cols| {
                flat(&mut cols[0], &p, |ui| {
                    ui.set_min_width(ui.available_width());
                    section(
                        ui,
                        &p,
                        tr(lang, "Параметры связи", "Connection parameters"),
                        tr(
                            lang,
                            "base URL и параметры запроса",
                            "base URL and request settings",
                        ),
                    );
                    kv_wide(ui, &p, "base_url", &provider.base_url);
                    kv_wide(ui, &p, tr(lang, "Egress", "Egress"), &provider.egress);
                    kv_wide(ui, &p, tr(lang, "Авторизация", "Auth"), auth_mode);
                    kv_wide(
                        ui,
                        &p,
                        tr(lang, "Таймаут", "Timeout"),
                        &format!("{timeout} s"),
                    );
                    kv_wide(ui, &p, "User-Agent", user_agent);
                    ui.add_space(12.0);
                    hline(ui, &p);
                    ui.add_space(8.0);
                    ui.label(
                        RichText::new(format!(
                            "{}: {} · {}: {} · {}: {}",
                            tr(lang, "ключей", "keys"),
                            provider.keys_total,
                            tr(lang, "моделей", "models"),
                            provider.model_ids().len(),
                            tr(lang, "тип", "type"),
                            provider.kind
                        ))
                        .size(11.5)
                        .monospace()
                        .color(p.faint),
                    );
                });
                flat(&mut cols[1], &p, |ui| {
                    ui.set_min_width(ui.available_width());
                    section(
                        ui,
                        &p,
                        tr(lang, "Проверка", "Probe"),
                        tr(
                            lang,
                            "healthcheck и книга маршрутов",
                            "healthcheck and route book",
                        ),
                    );
                    if let Some(row) = health {
                        let color = if row.ok { p.ok } else { p.err };
                        ui.horizontal(|ui| {
                            ui.spacing_mut().item_spacing.x = 8.0;
                            dot(ui, color, 3.5);
                            ui.label(
                                RichText::new(format!("HTTP {}", row.http))
                                    .size(20.0)
                                    .monospace()
                                    .color(color),
                            );
                            ui.label(
                                RichText::new(format!("{} ms · GET /models", row.latency_ms))
                                    .size(11.5)
                                    .monospace()
                                    .color(p.faint),
                            );
                        });
                        ui.add_space(10.0);
                        kv_wide(ui, &p, tr(lang, "Endpoint", "Endpoint"), &row.endpoint);
                        kv_wide(ui, &p, tr(lang, "Маршрут", "Route"), &row.route);
                        kv_wide(
                            ui,
                            &p,
                            tr(lang, "Транспорт", "Transport"),
                            if row.transport_ready {
                                tr(lang, "готов", "ready")
                            } else {
                                tr(lang, "недоступен", "missing")
                            },
                        );
                        if !row.last_err.is_empty() {
                            kv_wide(
                                ui,
                                &p,
                                tr(lang, "Ошибка", "Error"),
                                &truncate_text(&row.last_err, 60),
                            );
                        }
                    } else {
                        ui.label(
                            RichText::new(tr(
                                lang,
                                "Провайдер ещё не проверялся.",
                                "The provider has not been probed yet.",
                            ))
                            .size(12.0)
                            .color(p.dim),
                        );
                    }
                    ui.add_space(8.0);
                    ui.horizontal(|ui| {
                        if secondary_button(
                            ui,
                            &p,
                            tr(lang, "Проверить провайдера", "Test provider"),
                        )
                        .clicked()
                        {
                            pending = Some(UiAction::TestProvider {
                                name: provider.name.clone(),
                            });
                        }
                        let reload = ui.add_enabled_ui(book_reason.is_none(), |ui| {
                            secondary_button(ui, &p, tr(lang, "Перечитать книгу", "Reload book"))
                        });
                        if reload.inner.clicked() {
                            pending = Some(UiAction::ReloadBook);
                        }
                        if let Some(reason) = book_reason {
                            reload.inner.on_hover_text(reason);
                        }
                    });
                    if let Some(reason) = book_reason {
                        ui.add_space(4.0);
                        ui.label(
                            RichText::new(truncate_text(reason, 120))
                                .size(11.0)
                                .color(p.warn),
                        );
                    }
                });
            });
            ui.add_space(10.0);
            flat(ui, &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Журнал провайдера", "Provider journal"),
                    &provider.name,
                );
                let mut shown = 0;
                for entry in snap.logs.iter().rev() {
                    let hits = entry.message.to_ascii_lowercase().contains(&provider.name)
                        || entry.target.to_ascii_lowercase().contains(&provider.name);
                    if !hits {
                        continue;
                    }
                    log_line(ui, &p, entry, lang);
                    shown += 1;
                    if shown >= 4 {
                        break;
                    }
                }
                if shown == 0 {
                    ui.label(RichText::new(tr(lang, "нет записей", "no entries")).color(p.faint));
                }
            });
        }
        if provider_tab == ProviderTab::Summary {
            ui.add_space(10.0);
            flat(ui, &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Свежие записи", "Recent entries"),
                    &provider.name,
                );
                let mut shown = 0;
                for entry in snap.logs.iter().rev() {
                    let hits = entry.message.to_ascii_lowercase().contains(&provider.name)
                        || entry.target.to_ascii_lowercase().contains(&provider.name);
                    if !hits {
                        continue;
                    }
                    log_line(ui, &p, entry, lang);
                    shown += 1;
                    if shown >= 6 {
                        break;
                    }
                }
                if shown == 0 {
                    ui.label(RichText::new(tr(lang, "нет записей", "no entries")).color(p.faint));
                }
            });
        }
        if back {
            self.screen = Screen::Providers;
        }
        self.provider_edit = if edit_saved || edit_cancelled {
            None
        } else {
            edit
        };
        self.provider_keys_form = keys_form;
        self.provider_tab = provider_tab;
        self.provider_model_sort = model_sort;
        self.provider_model_q = model_q;
        if let Some(action) = pending {
            self.dispatch_action(action);
        }
    }

    fn empty_state(&mut self, ui: &mut Ui, lang: Lang) {
        let p = self.palette;
        let mut retry = false;
        card(ui, &p, |ui| {
            ui.label(
                RichText::new(tr(lang, "Нет снимка данных", "No data snapshot"))
                    .size(18.0)
                    .strong()
                    .color(p.warn),
            );
            ui.add_space(4.0);
            ui.label(
                RichText::new(match self.mode() {
                    ApiMode::Live => tr(
                        lang,
                        "Живой режим не подменяет данные моком. Проверьте --ui-url/RR_UI_URL и --ui-token/RR_UI_TOKEN.",
                        "Live mode never falls back to mock data. Check --ui-url/RR_UI_URL and --ui-token/RR_UI_TOKEN.",
                    ),
                    ApiMode::Mock => tr(
                        lang,
                        "Мок-источник не ответил (режим --mock).",
                        "The mock source did not answer (--mock mode).",
                    ),
                })
                .size(11.5)
                .color(p.dim),
            );
            if let Some(err) = &self.error {
                ui.add_space(6.0);
                ui.label(
                    RichText::new(truncate_text(err, 320))
                        .size(11.0)
                        .monospace()
                        .color(p.err),
                );
            }
            if let Some(conn) = self.conn {
                ui.add_space(4.0);
                ui.label(
                    RichText::new(format!(
                        "{} · attempt {} · retry {}s {}",
                        conn.label(),
                        self.conn_attempt,
                        self.conn_retry_s,
                        self.conn_detail
                    ))
                    .size(10.5)
                    .color(p.warn),
                );
            }
            ui.add_space(8.0);
            if ui.button(tr(lang, "Повторить", "Retry")).clicked() {
                retry = true;
            }
        });
        if retry {
            self.request_refresh();
        }
    }
}

// ---------------------------------------------------------------------------
// Free rendering helpers (keep the borrow checker happy and screens readable)
// ---------------------------------------------------------------------------

fn screen_key(screen: Screen) -> &'static str {
    match screen {
        Screen::Home => "screen-home",
        Screen::Providers => "screen-providers",
        Screen::Keys => "screen-keys",
        Screen::Logs => "screen-logs",
        Screen::Settings => "screen-settings",
        Screen::Usage => "screen-usage",
        Screen::Combos => "screen-combos",
        Screen::Playground => "screen-playground",
        Screen::ConfigEditor => "screen-config",
        Screen::ProviderDetail => "screen-provider",
    }
}

/// Split the bulk-add box into keys: one per line or comma separated,
/// trimmed and deduplicated. Empty input yields no action.
fn parse_provider_keys(text: &str) -> Vec<String> {
    let mut keys: Vec<String> = Vec::new();
    for raw in text.split([',', '\n', '\r']) {
        let raw = raw.trim();
        if !raw.is_empty() && !keys.iter().any(|key| key == raw) {
            keys.push(raw.to_owned());
        }
    }
    keys
}

fn mode_badge(mode: ApiMode, lang: Lang) -> &'static str {
    match (mode, lang) {
        (ApiMode::Mock, Lang::Ru) => "ДЕМО",
        _ => mode.label(),
    }
}

#[allow(dead_code)]
fn format_age_lang(now_ms: i64, then_ms: i64, lang: Lang) -> String {
    let raw = format_age(now_ms, then_ms);
    if lang != Lang::Ru {
        return raw;
    }
    let split = raw.find(|c: char| c.is_alphabetic()).unwrap_or(raw.len());
    let (number, unit) = raw.split_at(split);
    let unit = match unit {
        "s" => "с",
        "m" => "мин",
        "h" => "ч",
        "d" => "д",
        other => other,
    };
    format!("{number} {unit}")
}

fn ru_plural(n: usize, one: &'static str, few: &'static str, many: &'static str) -> &'static str {
    let n10 = n % 10;
    let n100 = n % 100;
    if n10 == 1 && n100 != 11 {
        one
    } else if (2..=4).contains(&n10) && !(12..=14).contains(&n100) {
        few
    } else {
        many
    }
}

fn truncate_text(text: &str, max: usize) -> String {
    let text = text.trim();
    if text.chars().count() <= max {
        text.to_owned()
    } else {
        let cut: String = text.chars().take(max).collect();
        format!("{cut}…")
    }
}

/// Trim a single-line label to a measured width. Provider names are free
/// text from the daemon (the live list contains ids such as
/// `openai-compatible-chat-…`), so character counts alone let a long id run
/// under the status pill. Measure the real font and keep the ellipsis.
fn fit_text_width(ui: &Ui, text: &str, font: egui::FontId, max_width: f32) -> String {
    let text = text.trim();
    if text.is_empty() || max_width <= 0.0 {
        return String::new();
    }
    let painter = ui.painter();
    let measure = |candidate: &str| {
        painter
            .layout_no_wrap(candidate.to_owned(), font.clone(), Color32::WHITE)
            .size()
            .x
    };
    if measure(text) <= max_width {
        return text.to_owned();
    }
    let chars: Vec<char> = text.chars().collect();
    let mut low = 0usize;
    let mut high = chars.len();
    while low < high {
        let mid = (low + high).div_ceil(2);
        let mut candidate: String = chars[..mid].iter().collect();
        candidate.push('…');
        if measure(&candidate) <= max_width {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    if low == 0 {
        "…".to_owned()
    } else {
        let mut out: String = chars[..low].iter().collect();
        out.push('…');
        out
    }
}

fn age_label_lang(age: Option<Duration>, lang: Lang) -> String {
    if lang != Lang::Ru {
        return age_label(age);
    }
    match age {
        None => "никогда".to_owned(),
        Some(age) => {
            let secs = age.as_secs();
            if secs < 60 {
                format!("{secs} с назад")
            } else if secs < 3_600 {
                format!("{} мин {} с назад", secs / 60, secs % 60)
            } else {
                format!("{} ч {} мин назад", secs / 3_600, (secs % 3_600) / 60)
            }
        }
    }
}

fn age_label(age: Option<Duration>) -> String {
    match age {
        None => "never".to_owned(),
        Some(age) => {
            let secs = age.as_secs();
            if secs < 60 {
                format!("{secs}s ago")
            } else if secs < 3_600 {
                format!("{}m{}s ago", secs / 60, secs % 60)
            } else {
                format!("{}h{}m ago", secs / 3_600, (secs % 3_600) / 60)
            }
        }
    }
}

#[allow(dead_code)]
fn unavailable_banner(ui: &mut Ui, p: &Palette, lang: Lang, rows: &[String]) {
    card(ui, p, |ui| {
        section(
            ui,
            p,
            tr(
                lang,
                "Недоступно в этой сборке",
                "Unavailable in this build",
            ),
            tr(lang, "причины от сервера", "reasons reported by the server"),
        );
        for row in rows.iter().take(6) {
            ui.horizontal(|ui| {
                dot(ui, p.warn, 3.0);
                ui.label(
                    RichText::new(truncate_text(row, 190))
                        .size(10.5)
                        .color(p.dim),
                );
            });
        }
        if rows.len() > 6 {
            ui.label(
                RichText::new(format!("+{} more", rows.len() - 6))
                    .size(10.0)
                    .color(p.faint),
            );
        }
    });
}

#[allow(dead_code)]
fn request_table(ui: &mut Ui, p: &Palette, lang: Lang, rows: &[RequestRow]) {
    ScrollArea::horizontal()
        .id_salt("requests-scroll")
        .auto_shrink([false, true])
        .show(ui, |ui| {
            egui::Grid::new("requests-grid")
                .num_columns(7)
                .spacing([12.0, 6.0])
                .striped(true)
                .show(ui, |ui| {
                    table_head(
                        ui,
                        p,
                        &[
                            tr(lang, "Время", "Time"),
                            tr(lang, "Модель", "Model"),
                            tr(lang, "Провайдер", "Provider"),
                            tr(lang, "Статус", "Status"),
                            tr(lang, "Задержка", "Latency"),
                            tr(lang, "Токены", "Tokens"),
                            tr(lang, "Ошибка", "Error"),
                        ],
                    );
                    let mut latest: Vec<&RequestRow> = rows.iter().collect();
                    latest.sort_by(|a, b| b.id.cmp(&a.id).then_with(|| b.ts_ms.cmp(&a.ts_ms)));
                    for row in latest.into_iter().take(10) {
                        ui.label(mono(&row.time_label(), 10.0, p.faint));
                        ui.label(mono(&row.model, 10.5, p.text));
                        ui.label(mono(&row.provider, 10.5, p.dim));
                        let (label, color) = if row.ok() {
                            ("OK".to_owned(), p.ok)
                        } else if row.http_status > 0 {
                            (row.http_status.to_string(), p.err)
                        } else {
                            ("ERR".to_owned(), p.err)
                        };
                        badge(ui, p, &label, color);
                        ui.label(
                            RichText::new(format!("{} ms", row.duration_ms))
                                .size(10.5)
                                .monospace()
                                .color(p.dim),
                        );
                        ui.label(
                            RichText::new(compact_int(row.prompt.saturating_add(row.completion)))
                                .size(10.5)
                                .monospace()
                                .color(p.dim),
                        );
                        let error = if row.error.is_empty() {
                            "—".to_owned()
                        } else {
                            truncate_text(&row.error, 48)
                        };
                        ui.label(
                            RichText::new(error)
                                .size(10.0)
                                .color(if row.error.is_empty() { p.faint } else { p.err }),
                        );
                        ui.end_row();
                    }
                });
        });
}

/// A compact segmented-control chip. The selected state is an accent tint and
/// a 1 px accent outline, not a barely-different grey: the provider filter and
/// the usage window are the only controls on their rows and must read at a
/// glance on the graphite card.
fn filter_chip(ui: &mut Ui, p: &Palette, label: &str, selected: bool, min_width: f32) -> bool {
    ui.add(
        Button::new(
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
        .min_size(egui::vec2(min_width, 25.0)),
    )
    .clicked()
}

#[allow(dead_code)]
fn outline_pill(ui: &mut Ui, p: &Palette, text: &str, color: Color32) {
    let _ = p;
    Frame::new()
        .fill(color.gamma_multiply(0.10))
        .stroke(Stroke::new(1.0, color.gamma_multiply(0.45)))
        .corner_radius(CORNER_SM)
        .inner_margin(Margin::symmetric(8, 3))
        .show(ui, |ui| {
            ui.label(RichText::new(text).size(9.5).monospace().color(color));
        });
}

#[allow(dead_code, clippy::too_many_arguments)]
fn hero_header(
    ui: &mut Ui,
    p: &Palette,
    eyebrow: &str,
    title: &str,
    emphasis: &str,
    sub: &str,
    pill: &str,
    pill_color: Color32,
    extra: Option<(&str, Color32)>,
) {
    ui.horizontal(|ui| {
        ui.label(mono(eyebrow, 9.5, p.accent).strong());
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            outline_pill(ui, p, pill, pill_color);
            if let Some((text, color)) = extra {
                outline_pill(ui, p, text, color);
            }
        });
    });
    ui.add_space(5.0);
    ui.horizontal(|ui| {
        ui.label(RichText::new(title).size(25.0).strong().color(p.text));
        if !emphasis.is_empty() {
            ui.label(RichText::new(emphasis).size(25.0).strong().color(p.accent));
        }
    });
    if !sub.is_empty() {
        ui.label(RichText::new(sub).size(11.0).color(p.faint));
    }
    ui.add_space(10.0);
}

#[allow(dead_code, clippy::too_many_arguments)]
fn mini_chart(
    ui: &mut Ui,
    p: &Palette,
    values: &[f32],
    color: Color32,
    height: f32,
    labels: Option<(&str, &str)>,
    ceiling: Option<f32>,
    fill_area: bool,
) {
    if values.is_empty() {
        return;
    }
    let label_h = if labels.is_some() { 13.0 } else { 0.0 };
    let (rect, _) = ui.allocate_exact_size(
        egui::vec2(ui.available_width(), height + label_h),
        Sense::hover(),
    );
    let painter = ui.painter_at(rect);
    let plot = egui::Rect::from_min_max(
        egui::pos2(rect.left() + 44.0, rect.top() + 7.0),
        egui::pos2(rect.right() - 6.0, rect.bottom() - 7.0 - label_h),
    );
    let data_max = values.iter().copied().fold(0.0_f32, f32::max).max(1.0);
    // A raw data maximum labels the middle tick with half a request (1115,
    // 557, …). Round to a nice step and use 3 intervals where possible so a
    // reader can place the line without arithmetic. The pool chart keeps its
    // own declared ceiling: 0 / total/2 / total are meaningful there.
    let (max, ticks) = match ceiling {
        Some(value) => (value.max(data_max).max(1.0), 2usize),
        None => {
            let step = nice_axis_step(data_max / 3.0);
            let steps = (data_max / step).ceil().max(1.0);
            (step * steps, steps as usize)
        }
    };
    for tick in 0..=ticks {
        let frac = tick as f32 / ticks as f32;
        let y = plot.bottom() - plot.height() * frac;
        painter.line_segment(
            [egui::pos2(plot.left(), y), egui::pos2(plot.right(), y)],
            Stroke::new(1.0, p.stroke.gamma_multiply(0.55)),
        );
        painter.text(
            egui::pos2(plot.left() - 7.0, y),
            egui::Align2::RIGHT_CENTER,
            compact_int((max * frac) as u64),
            egui::FontId::monospace(8.5),
            p.faint,
        );
    }
    let points: Vec<egui::Pos2> = values
        .iter()
        .enumerate()
        .map(|(index, value)| {
            let x = if values.len() > 1 {
                plot.left() + plot.width() * index as f32 / (values.len() - 1) as f32
            } else {
                plot.center().x
            };
            let y = plot.bottom() - plot.height() * (*value / max).clamp(0.0, 1.0);
            egui::pos2(x, y)
        })
        .collect();
    if fill_area {
        let mut mesh = egui::Mesh::default();
        // Vertical wash instead of a flat block: the usage charts should read
        // like the home token chart, where the line fades into the surface.
        let top = Color32::from_rgba_unmultiplied(
            color.r(),
            color.g(),
            color.b(),
            (color.a() as f32 * 0.28) as u8,
        );
        let bottom = Color32::from_rgba_unmultiplied(color.r(), color.g(), color.b(), 0);
        for point in &points {
            mesh.colored_vertex(*point, top);
            mesh.colored_vertex(egui::pos2(point.x, plot.bottom()), bottom);
        }
        for index in 0..points.len().saturating_sub(1) {
            let base = (index * 2) as u32;
            mesh.add_triangle(base, base + 1, base + 2);
            mesh.add_triangle(base + 1, base + 3, base + 2);
        }
        painter.add(egui::Shape::mesh(mesh));
    }
    painter.add(egui::Shape::line(points.clone(), Stroke::new(1.4, color)));
    if let Some(last) = points.last() {
        painter.circle_filled(*last, 2.0, color);
    }
    if let Some((left, right)) = labels {
        let baseline = egui::pos2(plot.left(), rect.bottom() - 1.0);
        painter.text(
            baseline,
            egui::Align2::LEFT_BOTTOM,
            left,
            egui::FontId::monospace(8.5),
            p.faint,
        );
        painter.text(
            egui::pos2(plot.right(), rect.bottom() - 1.0),
            egui::Align2::RIGHT_BOTTOM,
            right,
            egui::FontId::monospace(8.5),
            p.faint,
        );
    }
}

/// Two readable numbers under a mini chart: the observed peak and the mean
/// per point. The card previously ended right below the 54 px line and left a
/// full third of the column empty; the footer also makes the scale honest
/// without adding a second chart.
#[allow(dead_code)]
fn chart_footer(ui: &mut Ui, p: &Palette, lang: Lang, series: &[f32]) {
    if series.is_empty() {
        return;
    }
    let peak = series.iter().copied().fold(0.0_f32, f32::max);
    let mean = series.iter().sum::<f32>() / series.len() as f32;
    ui.add_space(4.0);
    ui.horizontal(|ui| {
        ui.label(mono(tr(lang, "пик", "peak"), 8.5, p.faint));
        ui.label(mono(&compact_int(peak.round() as u64), 9.5, p.dim));
        ui.add_space(10.0);
        ui.label(mono(tr(lang, "среднее", "mean"), 8.5, p.faint));
        ui.label(mono(
            &format!(
                "{}/{}",
                compact_int(mean.round() as u64),
                tr(lang, "день", "day")
            ),
            9.5,
            p.dim,
        ));
    });
}

fn format_usage_metric(value: f64, metric: UsageMetric) -> String {
    match metric {
        UsageMetric::Requests | UsageMetric::Tokens => compact_int(value.max(0.0).round() as u64),
        UsageMetric::Spend => money(value.max(0.0).round() as u64),
    }
}

/// Full-width main chart for the Usage tab. One metric at a time, but the
/// hover card still carries requests and errors so the chart answers "what
/// happened that day" without switching the table below.
fn usage_main_chart(
    ui: &mut Ui,
    p: &Palette,
    lang: Lang,
    days: &[crate::model::UsageDay],
    values: &[f64],
    metric: UsageMetric,
    height: f32,
) {
    let (rect, response) =
        ui.allocate_exact_size(egui::vec2(ui.available_width(), height), Sense::hover());
    let painter = ui.painter_at(rect);
    painter.rect_filled(rect, CornerRadius::same(12), p.canvas);
    painter.rect_stroke(
        rect,
        CornerRadius::same(12),
        Stroke::new(1.0, p.stroke),
        StrokeKind::Inside,
    );
    if days.is_empty() || values.is_empty() {
        painter.text(
            rect.center(),
            egui::Align2::CENTER_CENTER,
            tr(
                lang,
                "за выбранное окно дневных данных нет",
                "no daily data for the selected window",
            ),
            egui::FontId::monospace(11.0),
            p.faint,
        );
        return;
    }
    let plot = egui::Rect::from_min_max(
        egui::pos2(rect.left() + 58.0, rect.top() + 14.0),
        egui::pos2(rect.right() - 16.0, rect.bottom() - 30.0),
    );
    let raw_max = values.iter().copied().fold(0.0_f64, f64::max).max(1.0);
    // Round the axis, not the measured peak: the max badge keeps the honest
    // value, while ticks read 0 / 20k / 40k / 60k instead of arbitrary
    // fractions of the data maximum.
    let step = f64::from(nice_axis_step((raw_max / 3.0) as f32));
    let steps = (raw_max / step).ceil().max(1.0) as usize;
    let axis_max = step * steps as f64;
    for tick in 0..=steps {
        let frac = tick as f32 / steps as f32;
        let y = plot.bottom() - plot.height() * frac;
        painter.line_segment(
            [egui::pos2(plot.left(), y), egui::pos2(plot.right(), y)],
            Stroke::new(1.0, p.stroke.gamma_multiply(0.45)),
        );
        painter.text(
            egui::pos2(rect.left() + 12.0, y),
            egui::Align2::LEFT_CENTER,
            format_usage_metric(axis_max * f64::from(frac), metric),
            egui::FontId::monospace(9.5),
            p.faint,
        );
    }
    let slot = plot.width() / values.len().max(1) as f32;
    let points: Vec<egui::Pos2> = values
        .iter()
        .enumerate()
        .map(|(index, value)| {
            let x = plot.left() + slot * (index as f32 + 0.5);
            let y = plot.bottom() - plot.height() * (*value / axis_max).clamp(0.0, 1.0) as f32;
            egui::pos2(x, y)
        })
        .collect();
    let mut mesh = egui::Mesh::default();
    for point in &points {
        mesh.colored_vertex(*point, p.accent.gamma_multiply(0.30));
        mesh.colored_vertex(
            egui::pos2(point.x, plot.bottom()),
            p.accent.gamma_multiply(0.015),
        );
    }
    for index in 0..points.len().saturating_sub(1) {
        let base = (index * 2) as u32;
        mesh.add_triangle(base, base + 1, base + 2);
        mesh.add_triangle(base + 1, base + 3, base + 2);
    }
    painter.add(egui::Shape::mesh(mesh));
    painter.add(egui::Shape::line(
        points.clone(),
        Stroke::new(2.0, p.accent),
    ));
    let max_index = values
        .iter()
        .enumerate()
        .max_by(|a, b| a.1.partial_cmp(b.1).unwrap_or(std::cmp::Ordering::Equal))
        .map(|(index, _)| index)
        .unwrap_or(0);
    let min_index = values
        .iter()
        .enumerate()
        .min_by(|a, b| a.1.partial_cmp(b.1).unwrap_or(std::cmp::Ordering::Equal))
        .map(|(index, _)| index)
        .unwrap_or(0);
    for index in [min_index, max_index] {
        if let Some(point) = points.get(index) {
            painter.circle_filled(*point, 3.0, p.accent);
            painter.circle_stroke(*point, 3.0, Stroke::new(2.0, p.canvas));
        }
    }
    if let Some(last) = points.last() {
        painter.circle_stroke(*last, 6.2, Stroke::new(1.0, p.accent.gamma_multiply(0.38)));
    }
    if let Some(point) = points.get(max_index) {
        let text = format!(
            "{} {}",
            tr(lang, "макс", "max"),
            format_usage_metric(values[max_index], metric)
        );
        let width = text.chars().count() as f32 * 5.6 + 13.0;
        let height = 18.0;
        let x = (point.x - width * 0.5).clamp(rect.left() + 5.0, rect.right() - width - 5.0);
        let y = if point.y > rect.top() + 48.0 {
            point.y - height - 9.0
        } else {
            point.y + 9.0
        };
        let badge = egui::Rect::from_min_size(egui::pos2(x, y), egui::vec2(width, height));
        painter.rect_filled(badge, CornerRadius::same(9), p.canvas);
        painter.rect_stroke(
            badge,
            CornerRadius::same(9),
            Stroke::new(1.0, p.accent),
            StrokeKind::Inside,
        );
        painter.text(
            badge.center(),
            egui::Align2::CENTER_CENTER,
            text,
            egui::FontId::monospace(9.5),
            p.text,
        );
    }
    let step = (values.len() / 5).max(1);
    for index in (0..values.len())
        .step_by(step)
        .chain(std::iter::once(values.len() - 1))
    {
        let day = days.get(index).map(|day| day.day.as_str()).unwrap_or("");
        let short = day.get(5..).unwrap_or(day);
        let last = index + 1 == values.len();
        let (x, align) = if last {
            (plot.right(), egui::Align2::RIGHT_TOP)
        } else {
            (
                points[index].x - short.chars().count() as f32 * 3.0,
                egui::Align2::LEFT_TOP,
            )
        };
        painter.text(
            egui::pos2(x, plot.bottom() + 8.0),
            align,
            short,
            egui::FontId::monospace(9.5),
            p.faint,
        );
    }
    if let Some(pointer) = response
        .hover_pos()
        .filter(|_| std::env::var_os("RR_PANEL_SHOT").is_none())
    {
        if plot.contains(pointer) {
            let index = (((pointer.x - plot.left()) / slot).floor() as usize)
                .min(values.len().saturating_sub(1));
            let point = points[index];
            painter.line_segment(
                [
                    egui::pos2(point.x, plot.top()),
                    egui::pos2(point.x, plot.bottom()),
                ],
                Stroke::new(1.0, p.accent.gamma_multiply(0.58)),
            );
            painter.circle_stroke(point, 4.2, Stroke::new(1.4, p.accent));
            let tooltip = egui::Rect::from_min_size(
                egui::pos2(
                    (point.x + 10.0).min(rect.right() - 228.0),
                    (point.y - 58.0).max(rect.top() + 4.0),
                ),
                egui::vec2(220.0, 52.0),
            );
            painter.rect_filled(tooltip, CornerRadius::same(7), p.panel_alt);
            painter.rect_stroke(
                tooltip,
                CornerRadius::same(7),
                Stroke::new(1.0, p.stroke),
                StrokeKind::Inside,
            );
            painter.text(
                tooltip.left_top() + egui::vec2(8.0, 7.0),
                egui::Align2::LEFT_TOP,
                days[index].day.as_str(),
                egui::FontId::monospace(9.5),
                p.dim,
            );
            painter.text(
                tooltip.left_top() + egui::vec2(8.0, 22.0),
                egui::Align2::LEFT_TOP,
                format!(
                    "{}: {} · {} req · {} err",
                    metric.label(lang),
                    format_usage_metric(values[index], metric),
                    days[index].requests.max(0),
                    days[index].errors.max(0)
                ),
                egui::FontId::monospace(9.5),
                p.text,
            );
        }
    }
}

/// Smallest 1–2–2.5–5–10 step that covers `raw`. Keeps usage axes honest
/// (a 2 230-request day becomes 0 / 1k / 2k / 3k, not 0 / 1115 / 2230).
fn nice_axis_step(raw: f32) -> f32 {
    let raw = raw.max(1.0);
    let base = 10f32.powf(raw.log10().floor());
    let fraction = raw / base;
    let multiplier = if fraction <= 1.0 {
        1.0
    } else if fraction <= 2.0 {
        2.0
    } else if fraction <= 2.5 {
        2.5
    } else if fraction <= 5.0 {
        5.0
    } else {
        10.0
    };
    (base * multiplier).max(1.0)
}

#[allow(dead_code)]
fn home_token_chart(ui: &mut Ui, p: &Palette, lang: Lang, days: &[crate::model::UsageDay]) {
    let slice = if days.len() > 30 {
        &days[days.len() - 30..]
    } else {
        days
    };
    card(ui, p, |ui| {
        let range = match (slice.first(), slice.last()) {
            (Some(first), Some(last)) => format!("{} · {}", first.day, last.day),
            _ => String::new(),
        };
        caption(
            ui,
            p,
            &format!(
                "{} · 30 {}",
                tr(lang, "ТОКЕНЫ", "TOKENS"),
                tr(lang, "ДНЕЙ", "DAYS")
            ),
            &range,
        );
        if slice.is_empty() {
            ui.label(
                RichText::new(tr(lang, "по дням данных нет", "no per-day data"))
                    .size(11.0)
                    .color(p.faint),
            );
            return;
        }
        let values: Vec<f64> = slice
            .iter()
            .map(|day| day.prompt.saturating_add(day.completion).max(0) as f64)
            .collect();
        let max = values
            .iter()
            .fold(0.0_f64, |acc, value| acc.max(*value))
            .max(1.0);
        let (rect, response) =
            ui.allocate_exact_size(egui::vec2(ui.available_width(), 232.0), Sense::hover());
        let painter = ui.painter_at(rect);
        let plot = egui::Rect::from_min_max(
            egui::pos2(rect.left() + 52.0, rect.top() + 8.0),
            egui::pos2(rect.right() - 10.0, rect.bottom() - 24.0),
        );
        for tick in 0..=4 {
            let frac = tick as f32 / 4.0;
            let y = plot.bottom() - plot.height() * frac;
            painter.line_segment(
                [egui::pos2(plot.left(), y), egui::pos2(plot.right(), y)],
                Stroke::new(1.0, p.stroke.gamma_multiply(0.55)),
            );
            painter.text(
                egui::pos2(plot.left() - 8.0, y),
                egui::Align2::RIGHT_CENTER,
                compact_int((max * frac as f64) as u64),
                egui::FontId::monospace(9.0),
                p.faint,
            );
        }
        let points: Vec<egui::Pos2> = values
            .iter()
            .enumerate()
            .map(|(index, value)| {
                let x = if values.len() > 1 {
                    plot.left() + plot.width() * index as f32 / (values.len() - 1) as f32
                } else {
                    plot.center().x
                };
                let y = plot.bottom() - plot.height() * (*value / max) as f32;
                egui::pos2(x, y)
            })
            .collect();
        let mut mesh = egui::Mesh::default();
        let fill = p.accent.gamma_multiply(0.14);
        for point in &points {
            mesh.colored_vertex(*point, fill);
            mesh.colored_vertex(egui::pos2(point.x, plot.bottom()), fill);
        }
        for index in 0..points.len().saturating_sub(1) {
            let base = (index * 2) as u32;
            mesh.add_triangle(base, base + 1, base + 2);
            mesh.add_triangle(base + 1, base + 3, base + 2);
        }
        painter.add(egui::Shape::mesh(mesh));
        painter.add(egui::Shape::line(
            points.clone(),
            Stroke::new(1.6, p.accent),
        ));
        for point in &points {
            painter.circle_filled(*point, 1.7, p.accent);
        }
        let label_count = values.len().min(5);
        for slot in 0..label_count {
            let index = if label_count > 1 {
                slot * (values.len() - 1) / (label_count - 1)
            } else {
                0
            };
            let day = slice[index].day.as_str();
            let short = day.get(5..).unwrap_or(day);
            let (x, align) = if slot == 0 {
                (plot.left(), egui::Align2::LEFT_TOP)
            } else if slot + 1 == label_count {
                (plot.right(), egui::Align2::RIGHT_TOP)
            } else {
                (points[index].x, egui::Align2::CENTER_TOP)
            };
            painter.text(
                egui::pos2(x, plot.bottom() + 7.0),
                align,
                short,
                egui::FontId::monospace(9.0),
                p.faint,
            );
        }
        if let Some(pointer) = response.hover_pos() {
            if plot.contains(pointer) {
                let ratio = ((pointer.x - plot.left()) / plot.width().max(1.0)).clamp(0.0, 1.0);
                let index = ((ratio * (values.len() - 1) as f32).round() as usize)
                    .min(values.len().saturating_sub(1));
                let point = points[index];
                painter.line_segment(
                    [
                        egui::pos2(point.x, plot.top()),
                        egui::pos2(point.x, plot.bottom()),
                    ],
                    Stroke::new(1.0, p.accent.gamma_multiply(0.6)),
                );
                painter.circle_stroke(point, 3.2, Stroke::new(1.2, p.accent));
                let tooltip = egui::Rect::from_min_size(
                    egui::pos2(
                        (point.x + 10.0).min(rect.right() - 156.0),
                        (point.y - 46.0).max(rect.top() + 4.0),
                    ),
                    egui::vec2(150.0, 38.0),
                );
                painter.rect_filled(tooltip, CORNER_SM, p.raised);
                painter.rect_stroke(
                    tooltip,
                    CORNER_SM,
                    Stroke::new(1.0, p.stroke),
                    egui::StrokeKind::Inside,
                );
                painter.text(
                    tooltip.left_top() + egui::vec2(8.0, 6.0),
                    egui::Align2::LEFT_TOP,
                    slice[index].day.as_str(),
                    egui::FontId::monospace(9.0),
                    p.dim,
                );
                painter.text(
                    tooltip.left_top() + egui::vec2(8.0, 20.0),
                    egui::Align2::LEFT_TOP,
                    format!(
                        "{} tok · {} req",
                        compact_int(values[index].max(0.0) as u64),
                        slice[index].requests.max(0)
                    ),
                    egui::FontId::monospace(9.0),
                    p.text,
                );
            }
        }
    });
}

#[allow(dead_code)]
fn mini_stat(ui: &mut Ui, p: &Palette, label: &str, value: &str) {
    ui.vertical(|ui| {
        ui.label(RichText::new(label).size(8.5).monospace().color(p.faint));
        ui.label(RichText::new(value).size(12.0).monospace().color(p.text));
    });
}

#[allow(dead_code)]
fn home_activity(
    ui: &mut Ui,
    p: &Palette,
    lang: Lang,
    days: &[crate::model::UsageDay],
    models: &[crate::model::UsageModel],
) {
    let slice = if days.len() > 90 {
        &days[days.len() - 90..]
    } else {
        days
    };
    if slice.is_empty() && models.is_empty() {
        return;
    }
    ui.columns(2, |cols| {
        card(&mut cols[0], p, |ui| {
            let active_days = slice.iter().filter(|day| day.requests > 0).count();
            caption(
                ui,
                p,
                &format!(
                    "{} · 90 {}",
                    tr(lang, "АКТИВНОСТЬ", "ACTIVITY"),
                    tr(lang, "ДНЕЙ", "DAYS")
                ),
                &format!("{} {}", active_days, tr(lang, "активных", "active")),
            );
            if slice.is_empty() {
                ui.label(
                    RichText::new(tr(lang, "нет данных", "no data"))
                        .size(10.5)
                        .color(p.faint),
                );
                return;
            }
            let values: Vec<i64> = slice
                .iter()
                .map(|day| day.prompt.saturating_add(day.completion).max(0))
                .collect();
            let max = values.iter().copied().max().unwrap_or(0).max(1);
            let gap = if values.len() > 45 { 1.0 } else { 3.0 };
            let cell = ((ui.available_width() - gap * (values.len().saturating_sub(1)) as f32)
                / values.len().max(1) as f32)
                .clamp(2.0, 12.0);
            let width = cell * values.len() as f32 + gap * (values.len().saturating_sub(1)) as f32;
            let bar_area = (cell * 6.0).clamp(36.0, 80.0);
            let (rect, _) =
                ui.allocate_exact_size(egui::vec2(width, bar_area + 20.0), Sense::hover());
            let painter = ui.painter_at(rect);
            for (index, value) in values.iter().enumerate() {
                let frac = (*value as f32 / max as f32).clamp(0.0, 1.0);
                let height = (bar_area * frac).max(2.0);
                let color = if *value <= 0 {
                    p.panel_alt
                } else {
                    p.accent.gamma_multiply(0.22 + 0.72 * frac)
                };
                let bar_rect = egui::Rect::from_min_size(
                    egui::pos2(
                        rect.left() + index as f32 * (cell + gap),
                        rect.top() + bar_area - height,
                    ),
                    egui::vec2(cell, height),
                );
                painter.rect_filled(bar_rect, CornerRadius::same(1), color);
            }
            painter.text(
                egui::pos2(rect.left(), rect.top() + bar_area + 5.0),
                egui::Align2::LEFT_TOP,
                slice
                    .first()
                    .map(|day| day.day.get(5..).unwrap_or(day.day.as_str()))
                    .unwrap_or(""),
                egui::FontId::monospace(8.5),
                p.faint,
            );
            painter.text(
                egui::pos2(rect.right(), rect.top() + bar_area + 5.0),
                egui::Align2::RIGHT_TOP,
                slice
                    .last()
                    .map(|day| day.day.get(5..).unwrap_or(day.day.as_str()))
                    .unwrap_or(""),
                egui::FontId::monospace(8.5),
                p.faint,
            );
            let total: u64 = values.iter().map(|value| (*value).max(0) as u64).sum();
            let per_day = total / active_days.max(1) as u64;
            ui.add_space(6.0);
            ui.horizontal(|ui| {
                mini_stat(ui, p, tr(lang, "В ДЕНЬ", "PER DAY"), &compact_int(per_day));
                ui.add_space(20.0);
                mini_stat(ui, p, tr(lang, "ПИК", "PEAK"), &compact_int(max as u64));
                ui.add_space(20.0);
                mini_stat(ui, p, tr(lang, "СУММА", "TOTAL"), &compact_int(total));
            });
        });
        card(&mut cols[1], p, |ui| {
            caption(
                ui,
                p,
                tr(lang, "ТОП-3 МОДЕЛИ", "TOP-3 MODELS"),
                tr(lang, "по токенам", "by tokens"),
            );
            let mut ranked: Vec<&crate::model::UsageModel> = models.iter().collect();
            ranked.sort_by(|a, b| {
                b.total
                    .cmp(&a.total)
                    .then_with(|| b.requests.cmp(&a.requests))
            });
            if ranked.is_empty() {
                ui.label(
                    RichText::new(tr(lang, "нет данных", "no data"))
                        .size(10.5)
                        .color(p.faint),
                );
                return;
            }
            let max = ranked.first().map(|row| row.total.max(1)).unwrap_or(1);
            for (index, row) in ranked.into_iter().take(3).enumerate() {
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(format!("{:02}", index + 1))
                            .size(9.5)
                            .monospace()
                            .color(p.faint),
                    );
                    ui.vertical(|ui| {
                        ui.label(
                            RichText::new(truncate_text(&row.model, 34))
                                .size(11.5)
                                .color(p.text),
                        );
                        ui.label(
                            RichText::new(format!(
                                "{} · {} req · {} err",
                                if row.provider.is_empty() {
                                    "—"
                                } else {
                                    row.provider.as_str()
                                },
                                row.requests.max(0),
                                row.errors.max(0)
                            ))
                            .size(9.0)
                            .color(p.faint),
                        );
                        bar(
                            ui,
                            p,
                            Some(row.total.max(0) as f32 / max as f32),
                            p.accent,
                            ui.available_width().min(210.0),
                        );
                    });
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        ui.label(
                            RichText::new(compact_int(row.total.max(0) as u64))
                                .size(10.5)
                                .monospace()
                                .color(p.dim),
                        );
                    });
                });
                ui.add_space(3.0);
            }
        });
    });
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum JournalLevel {
    Ok,
    Retry,
    Warn,
    Err,
}

fn journal_color(level: JournalLevel, p: &Palette) -> Color32 {
    match level {
        // A normal turn is neutral white; the status chip must not paint
        // healthy traffic green and make the table look like an alarm wall.
        JournalLevel::Ok => p.text,
        JournalLevel::Retry => p.retry,
        // Slow is a quiet grey next to a normal row, not an amber alarm.
        JournalLevel::Warn => p.dim,
        JournalLevel::Err => p.err,
    }
}

fn journal_level_label(level: JournalLevel, lang: Lang) -> &'static str {
    match level {
        JournalLevel::Ok => tr(lang, "ок", "ok"),
        JournalLevel::Retry => tr(lang, "ретрай", "retry"),
        JournalLevel::Warn => tr(lang, "медл", "slow"),
        JournalLevel::Err => tr(lang, "ошибка", "err"),
    }
}

/// Generation window used for tokens/sec: total duration minus time to
/// first token when TTFB was measured. Falls back to the full duration for
/// legacy rows, non-stream calls and malformed timings.
fn journal_generation_ms(row: &RequestRow) -> u64 {
    const MIN_STREAM_WINDOW_MS: u64 = 250;
    let ttfb = row.ttfb_ms.max(0) as u64;
    if ttfb > 0 && row.duration_ms > ttfb.saturating_add(MIN_STREAM_WINDOW_MS) {
        row.duration_ms - ttfb
    } else {
        // Non-stream requests record TTFB at response delivery, so
        // duration - ttfb is only handler overhead (0–100 ms). Dividing
        // thousands of tokens by that made the journal show ~100k tok/s.
        row.duration_ms
    }
}

/// Date presets for the request journal. Values are exactly what
/// `query_requests.since` accepts: an empty string, a UTC `YYYY-MM-DD` day,
/// or a Unix second timestamp (the store normalizes both).
fn journal_since_options(lang: Lang) -> Vec<(String, String)> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let day = 86_400_u64;
    vec![
        (
            String::new(),
            tr(lang, "за всё время", "all time").to_owned(),
        ),
        (
            journal_utc_date(now),
            tr(lang, "сегодня", "today").to_owned(),
        ),
        (
            now.saturating_sub(day).to_string(),
            tr(lang, "24 часа", "24 hours").to_owned(),
        ),
        (
            now.saturating_sub(day * 7).to_string(),
            tr(lang, "7 дней", "7 days").to_owned(),
        ),
        (
            now.saturating_sub(day * 30).to_string(),
            tr(lang, "30 дней", "30 days").to_owned(),
        ),
    ]
}

/// UTC calendar date for a Unix second timestamp, using the civil-from-days
/// algorithm so the UI crate needs no date dependency.
fn journal_utc_date(secs: u64) -> String {
    let days = (secs / 86_400) as i64;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let mut year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    year += i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}")
}

/// Average output tokens per second for the journal row. `None` when no
/// completion tokens or no generation time were recorded.
fn journal_tokens_per_sec(row: &RequestRow) -> Option<f64> {
    if row.completion == 0 {
        return None;
    }
    let gen_ms = journal_generation_ms(row);
    if gen_ms == 0 {
        return None;
    }
    Some(row.completion as f64 / (gen_ms as f64 / 1000.0))
}

/// Status classification before the relative TTFB check. Only real failures
/// and retries leave the neutral `ok` bucket.
fn journal_base_level(row: &RequestRow) -> JournalLevel {
    if !row.ok() || row.http_status >= 400 {
        JournalLevel::Err
    } else if row.attempts > 1 || row.retry_ms > 0 {
        JournalLevel::Retry
    } else {
        JournalLevel::Ok
    }
}

/// Relative slow-request threshold for the current journal page. TTFB is
/// the only input: total request duration is dominated by model generation
/// and must never decide whether a turn is marked slow. Legacy rows without
/// a TTFB stay neutral, and a page needs enough samples for a p90 to mean
/// anything.
#[derive(Clone, Copy, Debug, Default)]
struct JournalThresholds {
    slow_ttfb_ms: Option<u64>,
}

impl JournalThresholds {
    fn from_rows(rows: &[RequestRow]) -> Self {
        let mut samples: Vec<u64> = rows
            .iter()
            .filter(|row| journal_base_level(row) == JournalLevel::Ok)
            .filter(|row| row.ttfb_ms > 0)
            .map(|row| row.ttfb_ms as u64)
            .collect();
        if samples.len() < 4 {
            return Self::default();
        }
        samples.sort_unstable();
        let p50 = percentile_ms(&samples, 0.50);
        let p90 = percentile_ms(&samples, 0.90);
        // p90 alone can be low on an all-fast page; requiring a 2x jump over
        // the median keeps ordinary jitter out of the slow bucket while a
        // genuinely stalled turn still lands above both bounds.
        let threshold = p90.max(p50.saturating_mul(2));
        Self {
            slow_ttfb_ms: (threshold > 0).then_some(threshold),
        }
    }

    fn level(&self, row: &RequestRow) -> JournalLevel {
        let base = journal_base_level(row);
        if base == JournalLevel::Ok
            && row.ttfb_ms > 0
            && self
                .slow_ttfb_ms
                .is_some_and(|threshold| row.ttfb_ms as u64 > threshold)
        {
            return JournalLevel::Warn;
        }
        base
    }
}

fn journal_matches(row: &RequestRow, query: &str) -> bool {
    let needle = query.trim().to_ascii_lowercase();
    if needle.is_empty() {
        return true;
    }
    let haystack = format!(
        "{} {} {} {} {} {} {} {} {} {} {} {} {}",
        row.id,
        row.model,
        row.requested_model,
        row.provider,
        row.status,
        row.error,
        row.lane_id,
        row.account,
        row.public_ip,
        row.group64,
        row.proxy,
        row.rid,
        row.path
    )
    .to_ascii_lowercase();
    haystack.contains(&needle)
}

fn compact_timestamp(ts: &str) -> String {
    let label = ts.trim_end_matches('Z').replace('T', " ");
    if let Some((date, time)) = label.split_once(' ') {
        let day = date.get(5..).unwrap_or(date);
        let time = time.trim_end_matches('Z').split('.').next().unwrap_or(time);
        return format!("{day} {time}");
    }
    label
}

fn journal_clock(row: &RequestRow) -> String {
    let label = row.time_label();
    if let Some((date, time)) = label.split_once('T') {
        let day = date.get(5..).unwrap_or(date);
        let time = time.trim_end_matches('Z').split('.').next().unwrap_or(time);
        return format!("{day} {time}");
    }
    if let Some((date, time)) = label.rsplit_once(' ') {
        let day = date.get(5..).unwrap_or(date);
        return format!("{day} {time}");
    }
    label
}

fn journal_time(row: &RequestRow) -> String {
    let label = row.time_label();
    if let Some((_, time)) = label.split_once('T') {
        return time
            .trim_end_matches('Z')
            .split('.')
            .next()
            .unwrap_or(time)
            .to_owned();
    }
    if let Some((_, time)) = label.rsplit_once(' ') {
        return time.to_owned();
    }
    label
}

fn human_ms(ms: u64) -> String {
    if ms == 0 {
        "—".to_owned()
    } else if ms >= 1_000 {
        format!("{:.1}s", ms as f64 / 1_000.0)
    } else {
        format!("{ms}ms")
    }
}

fn journal_level_chip(
    ui: &mut Ui,
    p: &Palette,
    lang: Lang,
    level: JournalLevel,
    count: usize,
    active: bool,
) -> bool {
    let color = journal_color(level, p);
    ui.add(
        Button::new(
            RichText::new(format!("● {} {}", journal_level_label(level, lang), count))
                .size(9.5)
                .monospace()
                .color(if active { color } else { p.faint }),
        )
        .fill(if active {
            color.gamma_multiply(0.08)
        } else {
            Color32::TRANSPARENT
        })
        .stroke(Stroke::new(
            1.0,
            if active {
                color.gamma_multiply(0.30)
            } else {
                p.stroke
            },
        ))
        .corner_radius(CORNER_SM)
        .min_size(egui::vec2(78.0, 23.0)),
    )
    .clicked()
}

fn journal_status_chip(
    ui: &mut Ui,
    p: &Palette,
    lang: Lang,
    row: &RequestRow,
    level: JournalLevel,
) -> egui::Response {
    let color = journal_color(level, p);
    ui.add(
        Button::new(
            RichText::new(journal_level_label(level, lang))
                .size(9.0)
                .monospace()
                .color(color),
        )
        .fill(color.gamma_multiply(0.08))
        .stroke(Stroke::new(1.0, color.gamma_multiply(0.30)))
        .corner_radius(CORNER_SM)
        .min_size(egui::vec2(58.0, 20.0)),
    )
    .on_hover_text(format!(
        "HTTP {} · attempts {} · ttfb {} ms · wait {} · retry {}\n{}\n{}\n{}\n{}",
        row.http_status,
        row.attempts,
        row.ttfb_ms,
        row.waited_ms,
        row.retry_ms,
        row.status,
        row.error,
        row.lane_id,
        row.group64
    ))
}

fn percentile_ms(values: &[u64], q: f64) -> u64 {
    if values.is_empty() {
        return 0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let index = ((sorted.len() - 1) as f64 * q.clamp(0.0, 1.0)).round() as usize;
    sorted[index.min(sorted.len() - 1)]
}

fn journal_ribbon(
    ui: &mut Ui,
    p: &Palette,
    lang: Lang,
    rows: &[&RequestRow],
    thresholds: JournalThresholds,
) {
    let ok_2xx = rows
        .iter()
        .filter(|row| (200..300).contains(&row.http_status))
        .count();
    let n_429 = rows.iter().filter(|row| row.http_status == 429).count();
    let n_5xx = rows
        .iter()
        .filter(|row| (500..600).contains(&row.http_status))
        .count();
    let durations: Vec<u64> = rows
        .iter()
        .map(|row| row.duration_ms.max(row.waited_ms.max(0) as u64))
        .filter(|value| *value > 0)
        .collect();
    let p50 = percentile_ms(&durations, 0.50);
    let p95 = percentile_ms(&durations, 0.95);
    let max_duration = durations.iter().copied().max().unwrap_or(0);
    let tokens: u64 = rows
        .iter()
        .map(|row| row.prompt.saturating_add(row.completion))
        .sum();
    // The table is newest-first; the ribbon reads oldest-to-newest.
    let ordered: Vec<&RequestRow> = rows.iter().rev().copied().collect();
    let first = ordered
        .first()
        .map(|row| journal_clock(row))
        .unwrap_or_default();
    let last = ordered
        .last()
        .map(|row| journal_clock(row))
        .unwrap_or_default();
    let range = if first.is_empty() {
        String::new()
    } else if first == last {
        first.clone()
    } else {
        format!("{first} · {last}")
    };
    ui.scope(|ui| {
        ui.horizontal(|ui| {
            ui.label(
                RichText::new(tr(
                    lang,
                    "ЛЕНТА ЗАПРОСОВ · ДЛИТЕЛЬНОСТЬ",
                    "REQUEST RIBBON · LATENCY",
                ))
                .size(9.5)
                .monospace()
                .strong()
                .color(p.dim),
            );
            ui.label(RichText::new(range).size(9.0).monospace().color(p.faint));
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.label(
                    RichText::new(format!(
                        "{} {} · {} p50 · {} p95 · {} {}",
                        rows.len(),
                        tr(lang, "запросов", "requests"),
                        human_ms(p50),
                        human_ms(p95),
                        compact_int(tokens),
                        tr(lang, "токенов", "tokens")
                    ))
                    .size(9.0)
                    .monospace()
                    .color(p.faint),
                );
            });
        });
        ui.horizontal(|ui| {
            ui.label(
                RichText::new(format!(
                    "{} × 2xx · {} × 429 · {} × 5xx · {} {}",
                    ok_2xx,
                    n_429,
                    n_5xx,
                    tr(lang, "макс", "max"),
                    human_ms(max_duration)
                ))
                .size(9.0)
                .monospace()
                .color(p.dim),
            );
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                for level in [
                    JournalLevel::Err,
                    JournalLevel::Warn,
                    JournalLevel::Retry,
                    JournalLevel::Ok,
                ] {
                    let present = ordered.iter().any(|row| thresholds.level(row) == level);
                    if !present {
                        continue;
                    }
                    ui.label(
                        RichText::new(format!("● {}", journal_level_label(level, lang)))
                            .size(8.5)
                            .monospace()
                            .color(journal_color(level, p)),
                    );
                }
            });
        });
        ui.add_space(3.0);
        // A status ribbon reads in one pass; the chart below is deliberately
        // quiet and unboxed so the journal stays a stripe, not a stack of
        // cards. The Go panel uses the same grammar.
        let (strip, _) =
            ui.allocate_exact_size(egui::vec2(ui.available_width(), 6.0), Sense::hover());
        ui.painter().rect_filled(strip, 1.0, p.panel_alt);
        if !ordered.is_empty() {
            let slot = strip.width() / ordered.len() as f32;
            for (index, row) in ordered.iter().enumerate() {
                let x0 = strip.left() + index as f32 * slot;
                let x1 = if index + 1 == ordered.len() {
                    strip.right()
                } else {
                    x0 + (slot - 0.6).max(0.6)
                };
                ui.painter().rect_filled(
                    egui::Rect::from_min_max(
                        egui::pos2(x0, strip.top() + 1.0),
                        egui::pos2(x1, strip.bottom() - 1.0),
                    ),
                    0.0,
                    journal_color(thresholds.level(row), p),
                );
            }
        }
        ui.add_space(4.0);
        let (rect, _) =
            ui.allocate_exact_size(egui::vec2(ui.available_width(), 58.0), Sense::hover());
        let painter = ui.painter_at(rect);
        let plot = egui::Rect::from_min_max(
            egui::pos2(rect.left(), rect.top() + 4.0),
            egui::pos2(rect.right(), rect.bottom() - 13.0),
        );
        if rows.is_empty() {
            painter.text(
                plot.center(),
                egui::Align2::CENTER_CENTER,
                tr(lang, "нет строк", "no rows"),
                egui::FontId::monospace(10.0),
                p.faint,
            );
            return;
        }
        // One bar per request: the ribbon above carries status, these bars
        // carry the only honest numeric axis available in a request row —
        // latency. A count-per-interval histogram would be a flat wall at
        // the default 12-row page, so it would decorate, not inform.
        for tick in 0..=2 {
            let frac = tick as f32 / 2.0;
            let y = plot.bottom() - plot.height() * frac;
            painter.line_segment(
                [egui::pos2(plot.left(), y), egui::pos2(plot.right(), y)],
                Stroke::new(1.0, p.stroke.gamma_multiply(0.42)),
            );
        }
        let bar_width = plot.width() / ordered.len().max(1) as f32;
        let max_bar = max_duration.max(1) as f32;
        for (index, row) in ordered.iter().enumerate() {
            let duration = row.duration_ms.max(row.waited_ms.max(0) as u64);
            let height = (plot.height() * duration as f32 / max_bar).max(2.0);
            let x = plot.left() + index as f32 * bar_width;
            let bar = egui::Rect::from_min_max(
                egui::pos2(x + 1.0, plot.bottom() - height),
                egui::pos2(x + bar_width - 1.0, plot.bottom()),
            );
            let color = journal_color(thresholds.level(row), p);
            painter.rect_filled(bar, CornerRadius::same(1), color.gamma_multiply(0.78));
            let response = ui
                .interact(
                    bar.expand2(egui::vec2(0.0, 4.0)),
                    ui.scope_id().with(("journal-ribbon-bar", index)),
                    Sense::hover(),
                )
                .on_hover_ui_at_pointer(|ui| {
                    ui.set_max_width(280.0);
                    ui.label(
                        RichText::new(format!(
                            "{} · {} · {}",
                            journal_clock(row),
                            row.status,
                            human_ms(duration)
                        ))
                        .size(10.5)
                        .monospace()
                        .color(p.text),
                    );
                    ui.label(
                        RichText::new(format!(
                            "{} · {}",
                            if row.model.is_empty() {
                                "—"
                            } else {
                                row.model.as_str()
                            },
                            if row.provider.is_empty() {
                                "—"
                            } else {
                                row.provider.as_str()
                            }
                        ))
                        .size(10.0)
                        .monospace()
                        .color(p.dim),
                    );
                    ui.label(
                        RichText::new(format!(
                            "{} · {} tok · lane {}",
                            row.http_status,
                            compact_int(row.prompt.saturating_add(row.completion)),
                            if row.lane_id.is_empty() {
                                "—"
                            } else {
                                row.lane_id.as_str()
                            }
                        ))
                        .size(10.0)
                        .monospace()
                        .color(p.faint),
                    );
                });
            if response.hovered() {
                painter.rect_stroke(
                    bar.expand(1.0),
                    CornerRadius::same(2),
                    Stroke::new(1.0, color.gamma_multiply(0.9)),
                    StrokeKind::Inside,
                );
            }
        }
        let labels = [
            ordered.first().map(|row| journal_clock(row)),
            ordered.last().map(|row| journal_clock(row)),
        ];
        if let Some(Some(first)) = labels.first() {
            painter.text(
                egui::pos2(plot.left(), plot.bottom() + 4.0),
                egui::Align2::LEFT_TOP,
                first,
                egui::FontId::monospace(8.5),
                p.faint,
            );
        }
        if let Some(Some(last)) = labels.last() {
            painter.text(
                egui::pos2(plot.right(), plot.bottom() + 4.0),
                egui::Align2::RIGHT_TOP,
                last,
                egui::FontId::monospace(8.5),
                p.faint,
            );
        }
    });
    let (line, _) = ui.allocate_exact_size(egui::vec2(ui.available_width(), 1.0), Sense::hover());
    ui.painter()
        .rect_filled(line, 0.0, p.stroke.gamma_multiply(0.7));
    ui.add_space(8.0);
}

#[derive(Clone, Copy)]
enum NavIcon {
    Home,
    Providers,
    Key,
    Journal,
    Settings,
    Usage,
    Combos,
    Config,
}

fn nav_icon(screen: Screen) -> NavIcon {
    match screen {
        Screen::Home => NavIcon::Home,
        Screen::Providers | Screen::ProviderDetail => NavIcon::Providers,
        Screen::Keys => NavIcon::Key,
        Screen::Logs => NavIcon::Journal,
        Screen::Settings => NavIcon::Settings,
        Screen::Usage => NavIcon::Usage,
        Screen::Combos => NavIcon::Combos,
        Screen::Playground => NavIcon::Config,
        Screen::ConfigEditor => NavIcon::Config,
    }
}

/// Daemon versions already carry their product name (`arouter 0.1.0`), while
/// the demo version is a bare semver. Prefix only the bare form so the live
/// footer never reads `varouter`.
fn version_label(app_version: &str) -> String {
    let version = app_version.trim_end_matches("-demo");
    if version.starts_with(|c: char| c.is_ascii_digit()) {
        format!("v{version}")
    } else {
        version.to_owned()
    }
}

fn mix_color(a: Color32, b: Color32, t: f32) -> Color32 {
    let t = t.clamp(0.0, 1.0);
    let ch = |a: u8, b: u8| (a as f32 + (b as f32 - a as f32) * t).round() as u8;
    Color32::from_rgba_unmultiplied(
        ch(a.r(), b.r()),
        ch(a.g(), b.g()),
        ch(a.b(), b.b()),
        ch(a.a(), b.a()),
    )
}

/// A full-width sidebar row with a hand-drawn line icon.  The previous
/// implementation stacked bordered buttons, which read as a form rather than
/// navigation; the Go panel uses plain rows with a red active block.
fn nav_row(ui: &mut Ui, p: &Palette, label: &str, icon: NavIcon, selected: bool) -> egui::Response {
    let (rect, response) =
        ui.allocate_exact_size(egui::vec2(ui.available_width(), 48.0), Sense::click());
    let hover = ui.ctx().animate_bool_with_time(
        egui::Id::unique(("nav-hover", label)),
        response.hovered() && !selected,
        0.15,
    );
    let rail = ui.ctx().animate_bool_with_time(
        egui::Id::unique(("nav-rail", label)),
        selected || response.hovered(),
        0.18,
    );
    let shift = egui::vec2(4.0 * hover, -hover);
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
            StrokeKind::Inside,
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
            StrokeKind::Inside,
        );
    }
    if rail > 0.0 {
        let h = rect.height() * 0.6 * rail;
        painter.rect_filled(
            egui::Rect::from_center_size(
                egui::pos2(rect.left() + 5.5 + shift.x, rect.center().y),
                egui::vec2(3.0, h),
            ),
            CornerRadius::same(2),
            p.accent,
        );
    }
    let icon_rect = egui::Rect::from_center_size(
        egui::pos2(rect.left() + 25.0 + shift.x, rect.center().y + shift.y),
        egui::vec2(17.0, 17.0),
    );
    let ink = mix_color(p.dim, p.text, if selected { 1.0 } else { hover });
    draw_nav_icon(painter, icon_rect, icon, ink);
    painter.text(
        egui::pos2(rect.left() + 46.0 + shift.x, rect.center().y + shift.y),
        egui::Align2::LEFT_CENTER,
        label,
        crate::theme::semibold(13.0),
        ink,
    );
    name_widget(&response, egui::accesskit::Role::Button, label);
    response
}

fn draw_nav_icon(painter: &egui::Painter, rect: egui::Rect, icon: NavIcon, color: Color32) {
    let s = Stroke::new(1.25, color);
    let l = rect.left();
    let r = rect.right();
    let t = rect.top();
    let b = rect.bottom();
    let c = rect.center();
    match icon {
        NavIcon::Home => {
            painter.line_segment(
                [egui::pos2(l + 2.0, c.y - 1.0), egui::pos2(c.x, t + 2.0)],
                s,
            );
            painter.line_segment(
                [egui::pos2(c.x, t + 2.0), egui::pos2(r - 2.0, c.y - 1.0)],
                s,
            );
            painter.line_segment([egui::pos2(l + 4.0, c.y), egui::pos2(l + 4.0, b - 2.0)], s);
            painter.line_segment([egui::pos2(r - 4.0, c.y), egui::pos2(r - 4.0, b - 2.0)], s);
            painter.line_segment(
                [egui::pos2(l + 4.0, b - 2.0), egui::pos2(r - 4.0, b - 2.0)],
                s,
            );
            painter.line_segment(
                [
                    egui::pos2(c.x - 2.0, b - 2.0),
                    egui::pos2(c.x - 2.0, c.y + 4.0),
                ],
                s,
            );
        }
        NavIcon::Providers => {
            for index in 0..2 {
                let y = t + 2.0 + index as f32 * 7.0;
                let row =
                    egui::Rect::from_min_max(egui::pos2(l + 2.0, y), egui::pos2(r - 2.0, y + 5.0));
                painter.rect_stroke(row, CornerRadius::same(1), s, egui::StrokeKind::Inside);
                painter.line_segment(
                    [
                        egui::pos2(row.left() + 2.0, row.center().y),
                        egui::pos2(row.left() + 5.0, row.center().y),
                    ],
                    Stroke::new(1.0, color),
                );
                painter.circle_filled(egui::pos2(row.right() - 2.5, row.center().y), 0.9, color);
            }
        }
        NavIcon::Key => {
            painter.circle_stroke(egui::pos2(l + 5.0, c.y), 3.2, s);
            painter.line_segment([egui::pos2(l + 8.0, c.y), egui::pos2(r - 2.0, c.y)], s);
            painter.line_segment(
                [egui::pos2(r - 6.0, c.y), egui::pos2(r - 6.0, c.y + 4.0)],
                s,
            );
            painter.line_segment(
                [egui::pos2(r - 10.0, c.y), egui::pos2(r - 10.0, c.y + 3.0)],
                s,
            );
        }
        NavIcon::Journal => {
            painter.rect_stroke(
                egui::Rect::from_min_max(
                    egui::pos2(l + 3.0, t + 2.0),
                    egui::pos2(r - 3.0, b - 2.0),
                ),
                CornerRadius::same(1),
                s,
                egui::StrokeKind::Inside,
            );
            for index in 0..3 {
                let y = t + 6.0 + index as f32 * 3.0;
                painter.line_segment(
                    [egui::pos2(l + 5.5, y), egui::pos2(r - 5.5, y)],
                    Stroke::new(1.0, color),
                );
            }
        }
        NavIcon::Usage => {
            let base = b - 2.0;
            painter.line_segment(
                [egui::pos2(l + 2.0, base), egui::pos2(r - 2.0, base)],
                Stroke::new(1.0, color),
            );
            for (index, height) in [6.0, 10.0, 8.0].into_iter().enumerate() {
                let x = l + 3.5 + index as f32 * 4.2;
                painter.rect_filled(
                    egui::Rect::from_min_size(
                        egui::pos2(x, base - height),
                        egui::vec2(2.4, height),
                    ),
                    CornerRadius::same(1),
                    color,
                );
            }
        }
        NavIcon::Combos => {
            for index in 0..3 {
                let y = t + 4.0 + index as f32 * 3.5;
                painter.add(egui::Shape::closed_line(
                    vec![
                        egui::pos2(c.x, y - 2.2),
                        egui::pos2(r - 3.0, y + 0.8),
                        egui::pos2(c.x, y + 3.8),
                        egui::pos2(l + 3.0, y + 0.8),
                    ],
                    Stroke::new(1.0, color),
                ));
            }
        }
        NavIcon::Settings => {
            painter.circle_stroke(c, 4.4, s);
            painter.circle_stroke(c, 1.4, Stroke::new(1.0, color));
            for tooth in 0..8 {
                let angle = tooth as f32 / 8.0 * std::f32::consts::TAU;
                let (sin, cos) = angle.sin_cos();
                painter.line_segment(
                    [
                        egui::pos2(c.x + cos * 6.0, c.y + sin * 6.0),
                        egui::pos2(c.x + cos * 7.6, c.y + sin * 7.6),
                    ],
                    Stroke::new(1.3, color),
                );
            }
        }
        NavIcon::Config => {
            painter.line_segment([egui::pos2(l + 6.0, t + 3.0), egui::pos2(l + 3.0, c.y)], s);
            painter.line_segment([egui::pos2(l + 3.0, c.y), egui::pos2(l + 6.0, b - 3.0)], s);
            painter.line_segment([egui::pos2(r - 6.0, t + 3.0), egui::pos2(r - 3.0, c.y)], s);
            painter.line_segment([egui::pos2(r - 3.0, c.y), egui::pos2(r - 6.0, b - 3.0)], s);
            painter.line_segment(
                [
                    egui::pos2(c.x + 2.0, t + 2.0),
                    egui::pos2(c.x - 2.0, b - 2.0),
                ],
                Stroke::new(1.0, color),
            );
        }
    }
}

/// Graphite instrument backdrop shared by every page: one flat background
/// plus a very sparse diagonal grain. The old vertical gradient and red bloom
/// made the content area read as a lighter rectangle against the sidebar, so
/// the base now stays exactly on the shell colour.
fn graphite_backdrop(ui: &mut Ui, p: &Palette) {
    let rect = ui.max_rect();
    ui.painter().rect_filled(rect, CornerRadius::ZERO, p.bg);
    // Graphite texture: two sparse 45-degree families. The major lines sit
    // every 64 px, the minor ones halfway between; both stay below 3% white so
    // they read as material, never as a pattern.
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

fn header_action(ui: &mut Ui, p: &Palette, action: &str, hint: &str) -> bool {
    ui.add(
        Button::new(RichText::new(action).size(11.5).strong().color(p.bg))
            .fill(p.accent)
            .stroke(Stroke::NONE)
            .corner_radius(CORNER_SM)
            .min_size(egui::vec2(0.0, 26.0)),
    )
    .on_hover_text(hint)
    .clicked()
}

fn header_mode(ui: &mut Ui, p: &Palette, mode: ApiMode, lang: Lang) {
    let _ = p;
    crate::widgets::status_pill(
        ui,
        mode_badge(mode, lang),
        if mode == ApiMode::Mock { p.info } else { p.ok },
    );
}

fn rows_label(lang: Lang, count: usize) -> String {
    let label = compact_int(count as u64);
    if matches!(lang, Lang::Ru) {
        let word = if label.ends_with('k') {
            "строк"
        } else {
            let mod100 = count % 100;
            let mod10 = count % 10;
            if (11..=14).contains(&mod100) {
                "строк"
            } else if mod10 == 1 {
                "строка"
            } else if (2..=4).contains(&mod10) {
                "строки"
            } else {
                "строк"
            }
        };
        format!("{label} {word}")
    } else {
        format!("{label} rows")
    }
}

fn mono(text: &str, size: f32, color: Color32) -> RichText {
    RichText::new(text).size(size).monospace().color(color)
}

fn journal_cell(ui: &mut Ui, width: f32, add: impl FnOnce(&mut Ui)) {
    ui.allocate_ui_with_layout(
        egui::vec2(width, 18.0),
        Layout::left_to_right(Align::Center),
        |ui| {
            ui.set_width(width);
            add(ui);
        },
    );
}

fn journal_cell_right(ui: &mut Ui, width: f32, add: impl FnOnce(&mut Ui)) {
    ui.allocate_ui_with_layout(
        egui::vec2(width, 18.0),
        Layout::right_to_left(Align::Center),
        |ui| {
            ui.set_width(width);
            add(ui);
        },
    );
}

const KEY_COL_NAME: f32 = 92.0;
const KEY_COL_KEY: f32 = 102.0;
const KEY_COL_MODELS: f32 = 202.0;
const KEY_COL_TOKENS: f32 = 118.0;
const KEY_COL_REQS: f32 = 108.0;
const KEY_COL_STATUS: f32 = 88.0;
const KEY_COL_ACTIONS: f32 = 138.0;

fn provider_row_cell(ui: &mut Ui, width: f32, height: f32, right: bool, add: impl FnOnce(&mut Ui)) {
    ui.allocate_ui_with_layout(
        egui::vec2(width, height),
        if right {
            Layout::right_to_left(Align::Center)
        } else {
            Layout::left_to_right(Align::Center)
        },
        |ui| {
            ui.set_width(width);
            ui.set_min_height(height);
            add(ui);
        },
    );
}

fn provider_key_cell(ui: &mut Ui, width: f32, right: bool, add: impl FnOnce(&mut Ui)) {
    provider_row_cell(ui, width, 40.0, right, add);
}

fn key_cell(ui: &mut Ui, width: f32, add: impl FnOnce(&mut Ui)) {
    ui.allocate_ui_with_layout(
        egui::vec2(width, 36.0),
        Layout::left_to_right(Align::Center),
        |ui| {
            ui.set_width(width);
            ui.set_min_height(36.0);
            add(ui);
        },
    );
}

fn key_cell_actions(ui: &mut Ui, width: f32, add: impl FnOnce(&mut Ui)) {
    ui.allocate_ui_with_layout(
        egui::vec2(width, 36.0),
        Layout::right_to_left(Align::Center),
        |ui| {
            ui.set_width(width);
            ui.set_min_height(36.0);
            ui.add_space(6.0);
            add(ui);
        },
    );
}

fn keys_head(ui: &mut Ui, p: &Palette, lang: Lang) {
    let cols = [
        (KEY_COL_NAME, tr(lang, "Имя", "Name")),
        (KEY_COL_KEY, tr(lang, "Ключ", "Key")),
        (KEY_COL_MODELS, tr(lang, "Модели", "Models")),
        (KEY_COL_TOKENS, tr(lang, "Токены", "Tokens")),
        (KEY_COL_REQS, tr(lang, "Запросы", "Reqs")),
        (KEY_COL_STATUS, tr(lang, "Статус", "State")),
        (KEY_COL_ACTIONS, tr(lang, "Действия", "Actions")),
    ];
    for (width, label) in cols {
        let right = width == KEY_COL_ACTIONS;
        ui.allocate_ui_with_layout(
            egui::vec2(width, 24.0),
            if right {
                Layout::right_to_left(Align::Center)
            } else {
                Layout::left_to_right(Align::Center)
            },
            |ui| {
                ui.set_width(width);
                if right {
                    ui.add_space(6.0);
                }
                ui.label(RichText::new(label).size(10.0).color(p.faint).strong());
            },
        );
    }
    ui.end_row();
}

fn records_label(lang: Lang, n: usize) -> String {
    if lang == Lang::Ru {
        let word = match n % 100 {
            11..=14 => "записей",
            _ => match n % 10 {
                1 => "запись",
                2..=4 => "записи",
                _ => "записей",
            },
        };
        format!("{n} {word}")
    } else {
        format!("{n} records")
    }
}

fn short_timestamp(label: &str) -> String {
    if let Some((date, time)) = label.split_once('T') {
        let day = date.get(5..).unwrap_or(date);
        let time = time.trim_end_matches('Z').split('.').next().unwrap_or(time);
        return format!("{day} {time}");
    }
    label.to_owned()
}

/// Key/value row for wide summary cards: label on the card rail, value on the
/// opposite rail. `widgets::kv` right-aligns the label in a 150 px gutter and
/// leaves the second half of a 500 px card empty.
fn kv_wide(ui: &mut Ui, p: &Palette, key: &str, value: &str) {
    ui.horizontal(|ui| {
        ui.label(RichText::new(key).size(12.0).color(p.dim));
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            ui.add(
                Label::new(RichText::new(value).size(12.0).monospace().color(p.text)).truncate(),
            )
            .on_hover_text(value);
        });
    });
    ui.add_space(8.0);
}

/// Two equal columns with a wider gutter while each column keeps the normal
/// row spacing. Using `columns` directly with parent `item_spacing.x` widened
/// also stretches every horizontal control cluster inside the columns.
fn two_columns<R>(ui: &mut Ui, gap: f32, add: impl FnOnce(&mut [Ui]) -> R) -> R {
    let inner_gap = ui.spacing().item_spacing.x;
    ui.spacing_mut().item_spacing.x = gap;
    let out = ui.columns(2, |cols| {
        for col in cols.iter_mut() {
            col.spacing_mut().item_spacing.x = inner_gap;
        }
        add(cols)
    });
    ui.spacing_mut().item_spacing.x = inner_gap;
    out
}

fn settings_status_item(ui: &mut Ui, p: &Palette, label: &str, value: &str, color: Color32) {
    ui.vertical(|ui| {
        ui.spacing_mut().item_spacing.y = 3.0;
        ui.add(Label::new(crate::home::spaced_job(
            label, 9.0, p.faint, 1.2,
        )));
        ui.add(Label::new(RichText::new(value).size(15.0).monospace().color(color)).truncate())
            .on_hover_text(value);
    });
}

fn settings_vline(ui: &mut Ui, p: &Palette) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(1.0, 30.0), Sense::hover());
    ui.painter().rect_filled(rect, CornerRadius::ZERO, p.stroke);
}

#[allow(dead_code)]
fn settings_pair_grid(ui: &mut Ui, p: &Palette, items: &[(String, String)]) {
    let half = items.len().div_ceil(2);
    ui.columns(2, |cols| {
        for (index, col) in cols.iter_mut().enumerate() {
            col.spacing_mut().item_spacing.y = 0.0;
            let slice = if index == 0 {
                &items[..half]
            } else {
                &items[half..]
            };
            for (label, value) in slice {
                kv_wide(col, p, label, value);
            }
        }
    });
}

fn table_head(ui: &mut Ui, p: &Palette, cols: &[&str]) {
    for col in cols {
        ui.label(RichText::new(*col).size(10.0).color(p.faint).strong());
    }
    ui.end_row();
}

/// Header row plus an empty filler column. Keeps zebra stripes reaching the
/// card edge when the real columns already fit and no scrollbar is needed.
#[allow(dead_code)]
fn table_head_fill(ui: &mut Ui, p: &Palette, cols: &[&str], fill_w: f32) {
    for col in cols {
        ui.label(RichText::new(*col).size(10.0).color(p.faint).strong());
    }
    ui.allocate_exact_size(egui::vec2(fill_w, 1.0), Sense::hover());
    ui.end_row();
}

/// One fixed-width table cell. Egui's Grid sizes a column to its widest child,
/// which is why instrument tables used to stop 300-600 px before the card
/// edge. Every table in this panel now states its column budget explicitly.
fn table_cell(ui: &mut Ui, width: f32, right: bool, add: impl FnOnce(&mut Ui)) {
    ui.allocate_ui_with_layout(
        egui::vec2(width, 22.0),
        if right {
            Layout::right_to_left(Align::Center)
        } else {
            Layout::left_to_right(Align::Center)
        },
        |ui| {
            ui.set_width(width);
            add(ui);
        },
    );
}

fn table_cell_text(
    ui: &mut Ui,
    width: f32,
    right: bool,
    text: &str,
    size: f32,
    color: egui::Color32,
) {
    table_cell(ui, width, right, |ui| {
        ui.add(
            egui::Label::new(RichText::new(text).size(size).monospace().color(color)).truncate(),
        )
        .on_hover_text(text);
    });
}

fn table_share_cell(ui: &mut Ui, p: &Palette, width: f32, share: f32) {
    table_cell(ui, width, true, |ui| {
        ui.spacing_mut().item_spacing.x = 4.0;
        let share = share.clamp(0.0, 1.0);
        ui.label(
            RichText::new(format!("{:.0}%", share * 100.0))
                .size(9.5)
                .monospace()
                .color(p.dim),
        );
        let (track, _) = ui.allocate_exact_size(egui::vec2(38.0, 4.0), Sense::hover());
        ui.painter().rect_filled(track, CornerRadius::same(2), p.bg);
        if share > 0.0 {
            ui.painter().rect_filled(
                egui::Rect::from_min_size(track.min, egui::vec2(track.width() * share, 4.0)),
                CornerRadius::same(2),
                p.accent.gamma_multiply(0.8),
            );
        }
    });
}

fn blend_color(a: Color32, b: Color32, t: f32) -> Color32 {
    let t = t.clamp(0.0, 1.0);
    Color32::from_rgb(
        (a.r() as f32 + (b.r() as f32 - a.r() as f32) * t).round() as u8,
        (a.g() as f32 + (b.g() as f32 - a.g() as f32) * t).round() as u8,
        (a.b() as f32 + (b.b() as f32 - a.b() as f32) * t).round() as u8,
    )
}

/// One compact provider card: icon + name + tier, model pills, four meta
/// chips, a health bar and the uptime line. Modelled on the Go `prov-card`
/// markup, but painted with egui so hover and the click target stay crisp.
fn provider_section_header(
    ui: &mut Ui,
    p: &Palette,
    lang: Lang,
    section: ProviderSection,
    count: usize,
    openness: f32,
) -> Response {
    let width = ui.available_width().max(240.0);
    let (rect, response) = ui.allocate_exact_size(egui::vec2(width, 34.0), Sense::click());
    let mut row_ui = ui.new_child(
        egui::UiBuilder::new()
            .max_rect(rect)
            .layout(Layout::top_down(Align::Min)),
    );
    row_ui.set_clip_rect(rect.intersect(ui.clip_rect()));
    let ui = &mut row_ui;
    let hover = ui.ctx().animate_bool_with_time(
        response.id.with("provider-section-hover"),
        response.hovered(),
        0.12,
    );
    if hover > 0.0 {
        ui.painter().rect_filled(
            rect.shrink2(egui::vec2(4.0, 2.0)),
            CornerRadius::same(8),
            Color32::from_rgba_unmultiplied(
                p.raised.r(),
                p.raised.g(),
                p.raised.b(),
                (hover * 105.0) as u8,
            ),
        );
    }
    let title_text = section.label(lang).to_uppercase();
    let title_color = if hover > 0.5 { p.text } else { p.dim };
    let title_job = crate::home::spaced_job(&title_text, 11.0, title_color, 1.7);
    let title_galley = ui.painter().layout_job(title_job);
    let title_pos = egui::pos2(
        rect.left() + 4.0,
        rect.center().y - title_galley.size().y * 0.5,
    );
    ui.painter()
        .galley(title_pos, title_galley.clone(), title_color);
    let count_text = count.to_string();
    let count_job = crate::home::spaced_job(&count_text, 10.5, p.accent, 1.2);
    let count_galley = ui.painter().layout_job(count_job);
    let count_left = title_pos.x + title_galley.size().x + 8.0;
    ui.painter().galley(
        egui::pos2(count_left, rect.center().y - count_galley.size().y * 0.5),
        count_galley.clone(),
        p.accent,
    );
    let line_left = count_left + count_galley.size().x + 12.0;
    let line = egui::Rect::from_min_max(
        egui::pos2(line_left, rect.center().y),
        egui::pos2(rect.right() - 34.0, rect.center().y + 1.0),
    );
    ui.painter().rect_filled(
        line,
        CornerRadius::ZERO,
        p.stroke
            .gamma_multiply(if hover > 0.5 { 0.95 } else { 0.62 }),
    );
    // A caret rotates from ">" to "v" as the section opens; the whole header
    // is the hit target, so the user can collapse a long provider list in one
    // click without aiming at a tiny arrow.
    let center = egui::pos2(rect.right() - 17.0, rect.center().y);
    let angle = -(1.0 - openness.clamp(0.0, 1.0)) * std::f32::consts::FRAC_PI_2;
    let (sin, cos) = angle.sin_cos();
    let rotate = |x: f32, y: f32| center + egui::vec2(x * cos - y * sin, x * sin + y * cos);
    let points = [rotate(-4.0, -2.0), rotate(0.0, 2.5), rotate(4.0, -2.0)];
    ui.painter().add(egui::Shape::line(
        points.to_vec(),
        Stroke::new(1.4, if hover > 0.5 { p.text } else { p.faint }),
    ));
    name_widget(
        &response,
        egui::accesskit::Role::Button,
        format!(
            "{} {} · {}",
            tr(lang, "категория", "category"),
            title_text,
            if openness > 0.5 {
                tr(lang, "развёрнуто", "expanded")
            } else {
                tr(lang, "свёрнуто", "collapsed")
            }
        ),
    );
    response.on_hover_cursor(egui::CursorIcon::PointingHand)
}

fn provider_compact_row(
    ui: &mut Ui,
    p: &Palette,
    lang: Lang,
    provider: &ProviderView,
    width: f32,
    clicked: &mut Option<String>,
) {
    let height = 30.0;
    let (rect, response) = ui.allocate_exact_size(egui::vec2(width, height), Sense::click());
    let mut row_ui = ui.new_child(
        egui::UiBuilder::new()
            .max_rect(rect)
            .layout(Layout::top_down(Align::Min)),
    );
    row_ui.set_clip_rect(rect.intersect(ui.clip_rect()));
    let ui = &mut row_ui;
    let hover = ui.ctx().animate_bool_with_time(
        response.id.with("provider-compact-hover"),
        response.hovered(),
        0.12,
    );
    if hover > 0.0 {
        ui.painter().rect_filled(
            rect.shrink2(egui::vec2(4.0, 2.0)),
            CornerRadius::same(7),
            Color32::from_rgba_unmultiplied(
                p.raised.r(),
                p.raised.g(),
                p.raised.b(),
                (hover * 155.0) as u8,
            ),
        );
    }
    if response.clicked() {
        *clicked = Some(provider.name.clone());
    }
    name_widget(
        &response,
        egui::accesskit::Role::Button,
        format!("провайдер {}", provider.name),
    );
    let y = rect.center().y;
    let right_label = tr(lang, "нет ключей", "no keys");
    let right_galley = ui.painter().layout_no_wrap(
        right_label.to_owned(),
        egui::FontId::new(9.5, egui::FontFamily::Monospace),
        p.faint,
    );
    let name_limit = (width * 0.36).clamp(110.0, 180.0);
    let name = fit_text_width(ui, &provider.name, crate::theme::semibold(12.0), name_limit);
    ui.painter().text(
        egui::pos2(rect.left() + 9.0, y),
        egui::Align2::LEFT_CENTER,
        name,
        crate::theme::semibold(12.0),
        if response.hovered() { p.text } else { p.dim },
    );
    let meta_left = rect.left() + 9.0 + name_limit + 14.0;
    let meta_right = rect.right() - right_galley.size().x - 12.0;
    let mut meta = provider.kind.clone();
    if !provider.models.is_empty() {
        meta.push_str(&format!(" · {} models", provider.models.len()));
    }
    if provider.keys_total > 0 {
        meta.push_str(&format!(" · {} keys", provider.keys_total));
    }
    let meta = fit_text_width(
        ui,
        &meta,
        egui::FontId::new(9.8, egui::FontFamily::Monospace),
        (meta_right - meta_left).max(24.0),
    );
    ui.painter().text(
        egui::pos2(meta_left, y),
        egui::Align2::LEFT_CENTER,
        meta,
        egui::FontId::new(9.8, egui::FontFamily::Monospace),
        p.faint,
    );
    ui.painter().galley(
        egui::pos2(
            rect.right() - right_galley.size().x - 7.0,
            y - right_galley.size().y * 0.5,
        ),
        right_galley,
        p.faint,
    );
    let line = egui::Rect::from_min_max(
        egui::pos2(rect.left() + 4.0, rect.bottom() - 1.0),
        egui::pos2(rect.right() - 4.0, rect.bottom()),
    );
    ui.painter()
        .rect_filled(line, CornerRadius::ZERO, p.stroke.gamma_multiply(0.45));
    let _ = response.on_hover_cursor(egui::CursorIcon::PointingHand);
}

fn provider_card(
    ui: &mut Ui,
    p: &Palette,
    lang: Lang,
    provider: &ProviderView,
    width: f32,
    clicked: &mut Option<String>,
) {
    // 140 px: the 128 px card put the health bar under the footer baseline,
    // so the green bar read as a strike-through on "N запросов · M ошибок".
    let height = 140.0;
    let (rect, response) = ui.allocate_exact_size(egui::vec2(width, height), Sense::click());
    let mut card_ui = ui.new_child(
        egui::UiBuilder::new()
            .max_rect(rect)
            .layout(Layout::top_down(Align::Min)),
    );
    card_ui.set_clip_rect(rect.intersect(ui.clip_rect()));
    let ui = &mut card_ui;
    let hover_t = ui.ctx().animate_bool_with_time(
        egui::Id::unique(("provider-card-hover", provider.name.as_str())),
        response.hovered(),
        0.14,
    );
    let fill = blend_color(p.panel_alt, p.raised, hover_t);
    let stroke = Stroke::new(1.0, blend_color(p.stroke, p.accent, hover_t * 0.8));
    ui.painter().rect_filled(rect, CORNER, fill);
    ui.painter()
        .rect_stroke(rect, CORNER, stroke, egui::StrokeKind::Inside);
    if response.clicked() {
        *clicked = Some(provider.name.clone());
    }
    let response = response.on_hover_cursor(egui::CursorIcon::PointingHand);
    // Offscreen captures inherit the last pointer position. A card tooltip
    // painted over the neighbouring card looked like a broken title in the
    // evidence shots; live hover keeps it, screenshots never show floating UI.
    let response = if std::env::var_os("RR_PANEL_SHOT").is_none() {
        response.on_hover_text(format!(
            "{}\n{}{}",
            provider.base_url,
            if provider.last_err.is_empty() {
                String::new()
            } else {
                format!(
                    "{}: {}",
                    tr(lang, "последняя ошибка", "last error"),
                    truncate_text(&provider.last_err, 160)
                )
            },
            if provider.keys_total == 0 {
                "\nno keys configured"
            } else {
                ""
            }
        ))
    } else {
        response
    };
    name_widget(
        &response,
        egui::accesskit::Role::Button,
        format!("провайдер {}", provider.name),
    );

    let inner = egui::Rect::from_min_max(
        rect.min + egui::vec2(14.0, 12.0),
        rect.max - egui::vec2(20.0, 12.0),
    );
    let icon = egui::Rect::from_min_size(inner.left_top(), egui::vec2(28.0, 28.0));
    ui.painter()
        .rect_filled(icon, CornerRadius::same(8), p.accent.gamma_multiply(0.16));
    ui.painter().rect_stroke(
        icon,
        CornerRadius::same(8),
        Stroke::new(1.0, p.stroke),
        egui::StrokeKind::Inside,
    );
    let initial = provider
        .name
        .chars()
        .filter(|c| c.is_alphanumeric())
        .take(2)
        .collect::<String>()
        .to_ascii_uppercase();
    let initial = if initial.is_empty() {
        "?".to_owned()
    } else {
        initial
    };
    ui.painter().text(
        icon.center(),
        egui::Align2::CENTER_CENTER,
        initial,
        crate::theme::bold_sans(13.0),
        p.text,
    );
    let text_left = inner.left() + 36.0;
    // Leave the status pill its own rail on the right; without this a long
    // daemon-generated id painted straight through the pill.
    let title_width = (inner.right() - text_left - 82.0).max(48.0);
    let title = fit_text_width(
        ui,
        &provider.name,
        crate::theme::semibold(13.5),
        title_width,
    );
    ui.painter().text(
        egui::pos2(text_left, inner.top() + 1.0),
        egui::Align2::LEFT_TOP,
        title,
        crate::theme::semibold(13.5),
        p.text,
    );
    let tier = if provider.tier.trim().is_empty() {
        provider.egress.as_str()
    } else {
        provider.tier.as_str()
    };
    let subtitle = fit_text_width(
        ui,
        &format!("{} · {}", provider.kind, tier),
        egui::FontId::new(10.0, egui::FontFamily::Monospace),
        title_width,
    );
    ui.painter().text(
        egui::pos2(text_left, inner.top() + 18.0),
        egui::Align2::LEFT_TOP,
        subtitle,
        egui::FontId::new(10.0, egui::FontFamily::Monospace),
        p.faint,
    );
    let (status, status_color) = if provider.breaker == "open" {
        (tr(lang, "Брейкер", "Breaker"), p.err)
    } else if provider.breaker == "half_open" {
        (tr(lang, "Проба", "Probe"), p.warn)
    } else if provider.state == ProviderState::Disabled {
        (tr(lang, "Выкл", "Off"), p.faint)
    } else if provider.keys_total > 0 && provider.keys_healthy == 0 {
        (tr(lang, "Пауза", "Paused"), p.warn)
    } else {
        (tr(lang, "В сети", "Online"), p.ok)
    };
    let galley = ui.painter().layout_no_wrap(
        status.to_owned(),
        egui::FontId::new(10.0, egui::FontFamily::Monospace),
        status_color,
    );
    let pill = egui::Rect::from_min_size(
        egui::pos2(inner.right() - galley.size().x - 27.0, inner.top() + 6.0),
        egui::vec2(galley.size().x + 19.0, 17.0),
    );
    ui.painter().rect_filled(
        pill,
        CornerRadius::same(9),
        status_color.gamma_multiply(0.13),
    );
    ui.painter().circle_filled(
        egui::pos2(pill.left() + 7.0, pill.center().y),
        2.0,
        status_color,
    );
    ui.painter().galley(
        egui::pos2(pill.left() + 17.0, pill.center().y - galley.size().y * 0.5),
        galley,
        status_color,
    );

    let body = egui::Rect::from_min_max(
        egui::pos2(inner.left(), inner.top() + 38.0),
        inner.right_bottom(),
    );
    let mut child = ui.new_child(
        egui::UiBuilder::new()
            .max_rect(body)
            .layout(Layout::top_down(Align::Min)),
    );
    child.spacing_mut().item_spacing = egui::vec2(5.0, 3.0);
    child.set_width(body.width());
    // The card body lives inside a collapsing section too. Intersect with
    // the inherited clip (the collapse animation narrows it) instead of
    // replacing it with the full card rect, or pills/bar/footer remain
    // painted below the fold and overlap the next section's cards.
    child.set_clip_rect(body.intersect(ui.clip_rect()));
    child.horizontal(|ui| {
        if provider.models.is_empty() {
            provider_pill(ui, p, tr(lang, "wildcard", "wildcard"), p.faint);
        } else {
            // Choose how many model pills fit before the +N overflow pill;
            // a fixed take(2/3) pushed long names past the card edge.
            let available = ui.available_width();
            let mut shown = 0usize;
            let mut used = 0.0f32;
            for (index, model) in provider.models.iter().enumerate() {
                let mut width = provider_pill_width(model);
                if index > 0 {
                    width += 5.0;
                }
                let remaining = provider.models.len() - index - 1;
                let reserve = if remaining > 0 {
                    provider_pill_width(&format!("+{remaining}")) + 5.0
                } else {
                    0.0
                };
                if used + width + reserve > available && shown > 0 {
                    break;
                }
                used += width;
                shown += 1;
            }
            let shown = shown.max(1).min(provider.models.len());
            for model in provider.models.iter().take(shown) {
                let disabled = provider.disabled_models.contains(model);
                provider_pill(ui, p, model, if disabled { p.faint } else { p.dim });
            }
            if provider.models.len() > shown {
                provider_pill(
                    ui,
                    p,
                    &format!("+{}", provider.models.len() - shown),
                    p.faint,
                );
            }
        }
    });
    child.horizontal(|ui| {
        let keys_word = match lang {
            Lang::Ru => ru_plural(provider.keys_total, "ключ", "ключа", "ключей"),
            Lang::En if provider.keys_total == 1 => "key",
            Lang::En => "keys",
        };
        meta_chip(
            ui,
            p,
            &format!("{} {}", provider.keys_total, keys_word),
            p.dim,
        );
        let live_word = match lang {
            Lang::Ru => ru_plural(provider.keys_healthy, "живой", "живых", "живых"),
            Lang::En => "live",
        };
        meta_chip(
            ui,
            p,
            &format!("{} {}", provider.keys_healthy, live_word),
            if provider.state == ProviderState::Disabled {
                p.faint
            } else if provider.keys_healthy > 0 {
                p.ok
            } else {
                p.faint
            },
        );
        meta_chip(
            ui,
            p,
            &if provider.latency_ms > 0 {
                format!("{} ms", provider.latency_ms)
            } else {
                "—".to_owned()
            },
            if provider.latency_ms > 1000 {
                p.warn
            } else {
                p.dim
            },
        );
        meta_chip(
            ui,
            p,
            &format!(
                "{} {}",
                compact_int(provider.requests),
                tr(lang, "зап.", "req")
            ),
            p.dim,
        );
    });
    child.add_space(2.0);
    let disabled = provider.state == ProviderState::Disabled;
    let frac = if provider.keys_total == 0 {
        0.0
    } else {
        provider.keys_healthy as f32 / provider.keys_total as f32
    };
    let hw = child.available_width();
    let (bar_rect, bar_resp) = child.allocate_exact_size(egui::vec2(hw, 4.0), Sense::hover());
    child
        .painter()
        .rect_filled(bar_rect, CornerRadius::same(2), p.bg);
    if frac > 0.0 {
        child.painter().rect_filled(
            egui::Rect::from_min_size(
                bar_rect.min,
                // Eight healthy keys out of ninety-seven is 8 %: an 8 px
                // sliver on a 568 px card read as a rendering bug. Keep a
                // visible minimum while the footer keeps the true percent.
                egui::vec2((bar_rect.width() * frac).max(3.0), bar_rect.height()),
            ),
            CornerRadius::same(2),
            if disabled {
                p.faint
            } else if frac >= 0.7 {
                p.ok
            } else if frac >= 0.35 {
                p.warn
            } else {
                p.err
            },
        );
    }
    let _ = bar_resp.on_hover_text(format!(
        "{} {} / {}",
        tr(lang, "живых ключей", "live keys"),
        provider.keys_healthy,
        provider.keys_total
    ));
    // Paint the footer directly inside the card bounds. The old nested
    // right_to_left row inherited the child's full width and drew the percent
    // against the border (measured at x562-569 in a 568 px card).
    let pct = if provider.keys_total == 0 {
        "—".to_owned()
    } else {
        format!("{} {:.0}%", tr(lang, "ключи", "keys"), frac * 100.0)
    };
    let errors_word = match lang {
        Lang::Ru => ru_plural(provider.errors as usize, "ошибка", "ошибки", "ошибок"),
        Lang::En if provider.errors == 1 => "error",
        Lang::En => "errors",
    };
    let footer = format!(
        "{} {} · {} {}",
        compact_int(provider.requests),
        tr(lang, "запросов", "requests"),
        provider.errors,
        errors_word
    );
    let pct_color = if disabled || provider.keys_total == 0 {
        p.faint
    } else if frac >= 0.7 {
        p.ok
    } else if frac > 0.0 {
        p.warn
    } else {
        p.err
    };
    let pct_galley = ui.painter().layout_no_wrap(
        pct,
        egui::FontId::new(9.5, egui::FontFamily::Monospace),
        pct_color,
    );
    let pct_w = pct_galley.size().x;
    let footer = fit_text_width(
        ui,
        &footer,
        egui::FontId::new(9.5, egui::FontFamily::Monospace),
        (inner.width() - pct_w - 8.0).max(36.0),
    );
    ui.painter().text(
        egui::pos2(inner.left(), inner.bottom()),
        egui::Align2::LEFT_BOTTOM,
        footer,
        egui::FontId::new(9.5, egui::FontFamily::Monospace),
        p.faint,
    );
    ui.painter().galley(
        egui::pos2(inner.right() - pct_w, inner.bottom() - pct_galley.size().y),
        pct_galley,
        pct_color,
    );
}

#[allow(dead_code)]
fn provider_add_tile(ui: &mut Ui, p: &Palette, lang: Lang, width: f32, open_add: &mut bool) {
    let (rect, response) = ui.allocate_exact_size(egui::vec2(width, 140.0), Sense::click());
    let mut tile_ui = ui.new_child(
        egui::UiBuilder::new()
            .max_rect(rect)
            .layout(Layout::top_down(Align::Min)),
    );
    tile_ui.set_clip_rect(rect.intersect(ui.clip_rect()));
    let ui = &mut tile_ui;
    let hover = ui.ctx().animate_bool_with_time(
        egui::Id::unique("provider-add-hover"),
        response.hovered(),
        0.14,
    );
    ui.painter().rect_filled(
        rect,
        CORNER,
        blend_color(p.panel_alt, p.raised, hover * 0.55),
    );
    ui.painter().rect_stroke(
        rect,
        CORNER,
        Stroke::new(1.0, blend_color(p.stroke, p.accent, hover * 0.7)),
        egui::StrokeKind::Inside,
    );
    ui.painter().text(
        rect.center() - egui::vec2(0.0, 9.0),
        egui::Align2::CENTER_CENTER,
        "+",
        crate::theme::semibold(22.0),
        if hover > 0.0 { p.accent } else { p.dim },
    );
    ui.painter().text(
        rect.center() + egui::vec2(0.0, 14.0),
        egui::Align2::CENTER_CENTER,
        tr(lang, "Добавить провайдера", "Add provider"),
        egui::FontId::proportional(11.0),
        p.dim,
    );
    if response.clicked() {
        *open_add = true;
    }
    response.on_hover_cursor(egui::CursorIcon::PointingHand);
}

fn provider_pill_width(text: &str) -> f32 {
    let chars = text.chars().count().min(26) as f32;
    (chars * 6.15 + 18.0).max(30.0)
}

fn provider_pill(ui: &mut Ui, p: &Palette, text: &str, color: Color32) {
    Frame::new()
        .fill(p.bg)
        .stroke(Stroke::new(1.0, p.stroke))
        .corner_radius(CornerRadius::same(4))
        .inner_margin(Margin::symmetric(5, 1))
        .show(ui, |ui| {
            let text = truncate_text(text, 26);
            ui.add(
                Label::new(
                    RichText::new(text.clone())
                        .size(10.5)
                        .monospace()
                        .color(color),
                )
                .truncate(),
            )
            .on_hover_text(text);
        });
}

fn meta_chip(ui: &mut Ui, p: &Palette, text: &str, color: Color32) {
    // Quiet metric without another bordered pill: the provider card already
    // carries framed model pills and a status chip, so a fourth outline row
    // made the card read as a grid of boxes instead of one instrument.
    ui.horizontal(|ui| {
        ui.spacing_mut().item_spacing.x = 4.0;
        dot(ui, color, 1.8);
        ui.label(RichText::new(text).size(10.5).monospace().color(p.dim));
    });
}

#[allow(dead_code)]
fn provider_state_chip(ui: &mut Ui, p: &Palette, lang: Lang, state: ProviderState) {
    let (text, color) = match state {
        ProviderState::Ok => (tr(lang, "OK", "OK"), p.ok),
        ProviderState::Degraded => (tr(lang, "ДЕГРАД", "DEGRADED"), p.warn),
        ProviderState::Down => (tr(lang, "НЕДОСТУПЕН", "DOWN"), p.err),
        ProviderState::Disabled => (tr(lang, "ВЫКЛ", "OFF"), p.faint),
        ProviderState::Unknown => ("?", p.faint),
    };
    badge(ui, p, text, color);
}

fn key_state_chip(ui: &mut Ui, p: &Palette, lang: Lang, key: &KeyView) {
    let (text, color) = match key.state() {
        KeyState::Active => (tr(lang, "активен", "active"), p.ok),
        KeyState::Tight => (tr(lang, "у лимита", "near limit"), p.warn),
        KeyState::Exhausted => (tr(lang, "исчерпан", "exhausted"), p.err),
        KeyState::Revoked => (tr(lang, "отозван", "revoked"), p.faint),
    };
    let (rect, response) = ui.allocate_exact_size(egui::vec2(82.0, 24.0), Sense::hover());
    ui.painter()
        .circle_filled(egui::pos2(rect.left() + 4.0, rect.center().y), 2.2, color);
    ui.painter().text(
        egui::pos2(rect.left() + 12.0, rect.center().y),
        egui::Align2::LEFT_CENTER,
        text,
        egui::FontId::new(11.0, egui::FontFamily::Proportional),
        color,
    );
    response.on_hover_text(text);
}

fn log_row(ui: &mut Ui, p: &Palette, entry: &LogEntry, row_h: f32) {
    let level_color = log_color(p, entry.level);
    ui.horizontal(|ui| {
        ui.add_sized(
            [146.0, row_h],
            Label::new(mono(&format_log_stamp(entry.ts_ms), 10.0, p.faint)).truncate(),
        );
        ui.add_sized(
            [34.0, row_h],
            Label::new(
                RichText::new(entry.level.tag())
                    .size(10.0)
                    .monospace()
                    .color(level_color),
            )
            .truncate(),
        );
        ui.add_sized(
            [118.0, row_h],
            Label::new(mono(&entry.target, 10.5, p.dim)).truncate(),
        );
        let row = ui.add(
            Label::new(mono(&entry.message, 11.0, p.text))
                .truncate()
                .sense(Sense::hover()),
        );
        // Screenshot evidence must not bake a hover tooltip into the row: the
        // offscreen capture keeps the last pointer position, and the full message
        // then doubles the row text in the PNG.
        if std::env::var_os("RR_PANEL_SHOT").is_none() {
            row.on_hover_text(&entry.message);
        }
    });
}

/// Daemon log rows carry their date: a 10k-line buffer can span midnight, so
/// a bare `HH:MM:SS.mmm` is not a timestamp.
fn format_log_stamp(ms: i64) -> String {
    let days = ms.div_euclid(86_400_000);
    let in_day = ms.rem_euclid(86_400_000);
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    let h = in_day / 3_600_000;
    let mi = (in_day / 60_000) % 60;
    let s = (in_day / 1_000) % 60;
    let milli = in_day % 1_000;
    format!("{y:04}-{m:02}-{d:02} {h:02}:{mi:02}:{s:02}.{milli:03}")
}

fn log_line(ui: &mut Ui, p: &Palette, entry: &LogEntry, lang: Lang) {
    let color = log_color(p, entry.level);
    let _ = lang;
    ui.horizontal(|ui| {
        ui.label(mono(&format_clock_ms(entry.ts_ms), 10.0, p.faint));
        ui.label(
            RichText::new(entry.level.tag())
                .size(9.5)
                .monospace()
                .color(color),
        );
        ui.label(mono(&entry.target, 10.0, p.dim));
        ui.add(
            Label::new(mono(&entry.message, 10.5, p.text))
                .truncate()
                .sense(Sense::hover()),
        )
        .on_hover_text(&entry.message);
    });
}

fn log_color(p: &Palette, level: LogLevel) -> Color32 {
    match level {
        LogLevel::Error => p.err,
        LogLevel::Warn => p.warn,
        LogLevel::Info => p.info,
        LogLevel::Debug => p.dim,
        LogLevel::Trace | LogLevel::Unknown => p.faint,
    }
}

// ---------------------------------------------------------------------------
// Native launch and headless rendering
// ---------------------------------------------------------------------------

impl eframe::App for PanelApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.ui(ui);
        maybe_capture_window(ui);
    }
}

/// Test/evidence hook: `RR_PANEL_SHOT=<path>.bmp` captures the rendered
/// window once and writes a 24-bit BMP. Used by the visual QA scripts; it has
/// no effect unless the variable is set.
fn maybe_capture_window(ui: &egui::Ui) {
    let Ok(path) = std::env::var("RR_PANEL_SHOT") else {
        return;
    };
    let id = egui::Id::unique("rr_panel_shot_frame");
    let frame = ui.ctx().data(|data| data.get_temp::<u64>(id).unwrap_or(0));
    if frame >= 1000 {
        return;
    }
    // Live snapshots arrive over HTTP after the first paint. QA can delay the
    // capture with RR_PANEL_SHOT_FRAME so the evidence shows loaded data, not
    // the loading skeleton. The mock path keeps the 36-frame default.
    let settle_frames = std::env::var("RR_PANEL_SHOT_FRAME")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .unwrap_or(36)
        .clamp(2, 1000);
    // Page transitions and the card reveal animations run on the order of a
    // few hundred ms. Capturing at frame 6 photographed them mid-flight (a
    // provider card could be measured 28 px taller than its neighbour). Wait
    // for the UI to settle so the evidence matches what the user sees.
    if frame < settle_frames {
        ui.ctx().data_mut(|data| data.insert_temp(id, frame + 1));
        ui.ctx().request_repaint();
        return;
    }
    ui.ctx().data_mut(|data| data.insert_temp(id, 1000u64));
    let path = std::path::PathBuf::from(path);
    let callback = egui::ScreenshotCallback::new(move |image| {
        if let Err(err) = write_bmp(&path, &image) {
            eprintln!("RR_PANEL_SHOT: save {}: {err}", path.display());
        } else {
            println!("RR_PANEL_SHOT: wrote {}", path.display());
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
        out.resize(out.len() + pad, 0);
    }
    std::fs::File::create(path)?.write_all(&out)
}

/// How the native panel creates its graphics context.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RendererChoice {
    /// Glow on the hardware driver, unless this is a remote desktop session.
    #[default]
    Auto,
    /// Always request a hardware OpenGL context.
    Glow,
    /// Force Mesa llvmpipe / software OpenGL (RDP, VM, broken GPU driver).
    Software,
}

impl RendererChoice {
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "auto" => Some(Self::Auto),
            "glow" | "gl" | "hardware" => Some(Self::Glow),
            "software" | "soft" | "mesa" | "llvmpipe" => Some(Self::Software),
            _ => None,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Glow => "glow",
            Self::Software => "software",
        }
    }
}

#[derive(Clone, Debug)]
pub struct RendererPlan {
    pub requested: RendererChoice,
    /// `hardware` or `software`.
    pub effective: &'static str,
    pub remote_session: bool,
    /// Mesa `opengl32.dll` directory used on Windows; `None` when not needed
    /// or when the operator has to install Mesa.
    pub software_dll_dir: Option<std::path::PathBuf>,
    pub note: String,
}

fn remote_session() -> bool {
    #[cfg(windows)]
    {
        // SAFETY: GetSystemMetrics has no pointers and always succeeds.
        unsafe {
            windows_sys::Win32::UI::WindowsAndMessaging::GetSystemMetrics(
                windows_sys::Win32::UI::WindowsAndMessaging::SM_REMOTESESSION,
            ) != 0
        }
    }
    #[cfg(not(windows))]
    {
        // X11 over SSH is not a reliable signal; a remote X server still has
        // a real GLX stack unless the operator forces software.
        std::env::var_os("SSH_CONNECTION").is_some()
            && std::env::var_os("RR_PANEL_REMOTE_X11").is_none()
    }
}

fn find_software_gl() -> Option<std::path::PathBuf> {
    #[cfg(windows)]
    {
        let mut candidates = Vec::new();
        if let Some(dir) = std::env::var_os("RR_MESA_DIR") {
            candidates.push(std::path::PathBuf::from(dir));
        }
        if let Ok(exe) = std::env::current_exe() {
            if let Some(parent) = exe.parent() {
                candidates.push(parent.join("mesa"));
                candidates.push(parent.to_path_buf());
            }
        }
        candidates
            .into_iter()
            .find(|dir| dir.join("opengl32.dll").is_file())
    }
    #[cfg(not(windows))]
    {
        None
    }
}

/// Resolve the requested renderer without opening a window. `--renderer-check`
/// prints this plan so an RDP/VM setup can be diagnosed before a driver error.
pub fn plan_renderer(requested: RendererChoice) -> RendererPlan {
    let remote = remote_session();
    let software = match requested {
        RendererChoice::Glow => false,
        RendererChoice::Software => true,
        RendererChoice::Auto => remote,
    };
    let software_dll_dir = if software { find_software_gl() } else { None };
    let note = if software {
        #[cfg(windows)]
        {
            match &software_dll_dir {
                Some(dir) => format!(
                    "software OpenGL: Mesa opengl32.dll from {} (RDP/VM path)",
                    dir.display()
                ),
                None => "software OpenGL requested, but no Mesa opengl32.dll was found; \
                         install mesa-dist-win and set RR_MESA_DIR (or place it in ./mesa next to panel.exe)"
                    .to_owned(),
            }
        }
        #[cfg(not(windows))]
        {
            "software OpenGL via Mesa llvmpipe (LIBGL_ALWAYS_SOFTWARE=1)".to_owned()
        }
    } else {
        "hardware OpenGL through the display driver".to_owned()
    };
    RendererPlan {
        requested,
        effective: if software { "software" } else { "hardware" },
        remote_session: remote,
        software_dll_dir,
        note,
    }
}

/// Prepare the process for a software GL context. On Windows this puts the
/// Mesa directory ahead of System32 in the DLL search order; the system
/// opengl32.dll is GDI Generic 1.1 and cannot host egui.
pub fn prepare_renderer(plan: &RendererPlan) {
    if plan.effective != "software" {
        return;
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        if let Some(dir) = &plan.software_dll_dir {
            let mut wide: Vec<u16> = dir.as_os_str().encode_wide().chain([0]).collect();
            // SAFETY: the buffer is NUL-terminated and lives for the call.
            unsafe {
                windows_sys::Win32::System::LibraryLoader::SetDllDirectoryW(wide.as_mut_ptr());
            }
        }
    }
    #[cfg(not(windows))]
    {
        std::env::set_var("LIBGL_ALWAYS_SOFTWARE", "1");
        std::env::set_var("GALLIUM_DRIVER", "llvmpipe");
    }
}

pub fn print_renderer_plan(plan: &RendererPlan) {
    println!(
        "renderer: requested={} effective={} remote_session={} mesa={}",
        plan.requested.label(),
        plan.effective,
        plan.remote_session,
        plan.software_dll_dir
            .as_ref()
            .map(|dir| dir.display().to_string())
            .unwrap_or_else(|| "none".to_owned())
    );
    println!("  {}", plan.note);
}

/// The stack supervisor launches GUI processes with `-WindowStyle Hidden`
/// (so no console flashes) and sets `RR_PANEL_START_MINIMIZED`. An
/// undecorated eframe window launched hidden never appears in the taskbar;
/// once its winit HWND exists, show it minimized without stealing focus.
pub fn schedule_start_minimized(title: &'static str) {
    if std::env::var_os("RR_PANEL_START_MINIMIZED").is_none()
        || std::env::var_os("RR_PANEL_OFFSCREEN").is_some()
        || std::env::var_os("RR_WPANEL_OFFSCREEN").is_some()
    {
        return;
    }
    #[cfg(windows)]
    std::thread::spawn(move || {
        use windows_sys::Win32::Foundation::{BOOL, HWND, LPARAM};
        use windows_sys::Win32::UI::WindowsAndMessaging::{
            EnumWindows, GetWindowTextLengthW, GetWindowTextW, GetWindowThreadProcessId,
            ShowWindow, SW_SHOWMINNOACTIVE,
        };
        struct Ctx {
            pid: u32,
            title: Vec<u16>,
            hwnd: isize,
        }
        unsafe extern "system" fn visit(hwnd: HWND, lparam: LPARAM) -> BOOL {
            let ctx = &mut *(lparam as *mut Ctx);
            let mut pid = 0_u32;
            GetWindowThreadProcessId(hwnd, &mut pid);
            if pid == ctx.pid {
                let len = GetWindowTextLengthW(hwnd);
                if len > 0 {
                    let mut buf = vec![0_u16; len as usize + 1];
                    let n = GetWindowTextW(hwnd, buf.as_mut_ptr(), buf.len() as i32);
                    if n > 0 && buf[..n as usize] == ctx.title[..] {
                        ctx.hwnd = hwnd as isize;
                        return 0;
                    }
                }
            }
            1
        }
        let title = title.encode_utf16().collect::<Vec<u16>>();
        let pid = std::process::id();
        for _ in 0..80 {
            let mut ctx = Ctx {
                pid,
                title: title.clone(),
                hwnd: 0,
            };
            unsafe {
                EnumWindows(Some(visit), &mut ctx as *mut Ctx as LPARAM);
            }
            if ctx.hwnd != 0 {
                // Let winit finish its first show so our minimized state is
                // the last visibility command, not overwritten by startup.
                // Call twice: the first may still be consumed by the process
                // STARTUPINFO SW_HIDE from a hidden launcher.
                std::thread::sleep(std::time::Duration::from_millis(140));
                unsafe {
                    ShowWindow(ctx.hwnd as HWND, SW_SHOWMINNOACTIVE);
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
                unsafe {
                    ShowWindow(ctx.hwnd as HWND, SW_SHOWMINNOACTIVE);
                }
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(40));
        }
    });
    #[cfg(not(windows))]
    let _ = title;
}

pub fn run_native(app: PanelApp) -> eframe::Result<()> {
    run_native_with(app, RendererChoice::Auto)
}

pub fn run_native_with(app: PanelApp, requested: RendererChoice) -> eframe::Result<()> {
    let plan = plan_renderer(requested);
    print_renderer_plan(&plan);
    prepare_renderer(&plan);
    let explicit_size = std::env::var_os("RR_PANEL_SIZE").is_some();
    let base_size = std::env::var("RR_PANEL_SIZE")
        .ok()
        .and_then(|raw| {
            let (width, height) = raw.split_once('x')?;
            Some([width.trim().parse().ok()?, height.trim().parse().ok()?])
        })
        .unwrap_or([crate::fit::DESIGN_W, crate::fit::DESIGN_H]);
    // QA captures and explicit size overrides stay pixel-exact. Normal runs
    // fit the canonical 1180×760 canvas onto the current work area by zoom
    // instead of reflowing columns at a narrower width.
    let fit = if explicit_size
        || std::env::var_os("RR_PANEL_OFFSCREEN").is_some()
        || std::env::var_os("RR_UI_NO_FIT").is_some()
    {
        crate::fit::Fit {
            window: base_size,
            zoom: 1.0,
        }
    } else {
        crate::fit::fit_base(base_size)
    };
    let size = fit.window;
    // One fixed logical window size keeps every panel, chart and column
    // budget identical across monitors; resizing used to reflow Home at
    // ~1140 px and clip the keys actions column. RR_PANEL_SIZE remains a QA
    // override, but the shipped window is not user-resizable.
    let mut viewport = egui::ViewportBuilder::default()
        .with_inner_size(size)
        .with_min_inner_size(size)
        .with_max_inner_size(size)
        .with_resizable(false)
        .with_title("OmniGate · AI ROUTER")
        .with_icon(crate::widgets::route_icon(PALETTE.accent))
        // Undecorated window with an in-app masthead: the taskbar entry must
        // stay on for normal runs, otherwise Alt-Tab cannot find the panel.
        .with_decorations(false)
        .with_taskbar(true);
    let offscreen = std::env::var_os("RR_PANEL_OFFSCREEN").is_some();
    if offscreen {
        // Visual QA must never steal focus. The window stays a normal,
        // renderable surface, but it is undecorated, absent from the taskbar,
        // not activated on show, and placed far outside the desktop.
        viewport = viewport
            .with_visible(true)
            .with_active(false)
            .with_decorations(false)
            .with_taskbar(false)
            .with_position([-20_000.0, -20_000.0]);
    }
    let options = eframe::NativeOptions {
        viewport,
        renderer: eframe::Renderer::Glow,
        // A restored position from a smaller window can push the adaptive
        // canvas below the taskbar; centering keeps the whole panel visible.
        centered: !offscreen,
        ..Default::default()
    };
    eframe::run_native(
        "OmniGate · AI ROUTER",
        options,
        Box::new(move |cc| {
            let mut app = app;
            if fit.zoom != 1.0 {
                cc.egui_ctx.set_zoom_factor(fit.zoom);
            }
            schedule_start_minimized("OmniGate · AI ROUTER");
            if let Some(gl) = &cc.gl {
                // The driver strings are the only honest proof that an RDP
                // session ended up on Mesa/llvmpipe instead of GDI Generic.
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
                println!("panel: GL vendor={vendor} renderer={renderer} version={version}");
            }
            if let Ok(value) = std::env::var("RR_PANEL_EXIT_AFTER_MS") {
                if let Ok(ms) = value.parse::<u64>() {
                    let ctx = cc.egui_ctx.clone();
                    std::thread::spawn(move || {
                        std::thread::sleep(Duration::from_millis(ms));
                        ctx.send_viewport_cmd(egui::ViewportCommand::Close);
                    });
                }
            }
            // The style is applied on the first update; nothing here needs a
            // WebView or a backend binding.
            app.configure(&cc.egui_ctx);
            app.enable_gui_mode(&cc.egui_ctx);
            if std::env::var_os("RR_PANEL_NO_TRAY").is_none() {
                app.attach_tray(crate::tray::Tray::start_with(&cc.egui_ctx));
            }
            Ok(Box::new(app) as Box<dyn eframe::App>)
        }),
    )
}

#[derive(Clone, Debug)]
pub struct HeadlessReport {
    pub frames: u64,
    pub shapes_last: usize,
    /// First frame includes font atlas construction and style setup.
    pub first_frame_ms: f64,
    /// Mean of frames after the first (steady-state layout/tessellation).
    pub frame_avg_ms: f64,
    pub screen: (f32, f32),
    pub providers: usize,
    pub lanes: usize,
    pub keys: usize,
    pub logs: usize,
    /// Serialized snapshot size. This is a state estimate, not process memory.
    pub state_estimate_bytes: usize,
    /// Text drawn in the final frame (buttons, labels, table cells). The
    /// evidence tour uses this to prove what each screen actually rendered
    /// without opening a window or taking a screenshot.
    pub texts: Vec<String>,
}

const TEXT_EVIDENCE_LIMIT: usize = 400;
const TEXT_EVIDENCE_CHARS: usize = 200;

fn collect_labels(shape: &egui::Shape, out: &mut Vec<String>) {
    if out.len() >= TEXT_EVIDENCE_LIMIT {
        return;
    }
    match shape {
        egui::Shape::Vec(shapes) => {
            for shape in shapes {
                collect_labels(shape, out);
            }
        }
        egui::Shape::Text(text) => {
            let value = text.galley.text().trim();
            if !value.is_empty() {
                out.push(truncate_text(value, TEXT_EVIDENCE_CHARS));
            }
        }
        _ => {}
    }
}

/// Render the full shell into a raw egui context without creating a window.
/// Used by `panel --headless` and tests; no GPU and no focus stealing.
pub fn render_headless(app: &mut PanelApp, frames: usize) -> HeadlessReport {
    render_headless_sized(app, frames, egui::vec2(1280.0, 800.0))
}

/// Same render at an arbitrary viewport. The evidence tour uses a tall
/// viewport so sections below the normal fold (network logs/activity/
/// connections, provider model editor) are painted and can be audited as
/// text. The headless default stays at 1280x800 for QA; the shipped native
/// window is fixed at 1180x760 so every monitor gets the same layout.
pub fn render_headless_sized(
    app: &mut PanelApp,
    frames: usize,
    size: egui::Vec2,
) -> HeadlessReport {
    let ctx = egui::Context::default();
    let mut raw = egui::RawInput {
        screen_rect: Some(egui::Rect::from_min_size(egui::Pos2::ZERO, size)),
        ..Default::default()
    };
    let frames = frames.max(1);
    let mut shapes = 0;
    let mut texts = Vec::new();
    let mut first_frame_ms = 0.0;
    let mut steady_total = Duration::ZERO;
    let mut steady_frames = 0_u64;
    for i in 0..frames {
        raw.time = Some(i as f64 / 60.0);
        let started = Instant::now();
        let output = ctx.run_ui(raw.clone(), |ui| app.ui(ui));
        let elapsed = started.elapsed();
        if i == 0 {
            first_frame_ms = elapsed.as_secs_f64() * 1000.0;
        } else {
            steady_total += elapsed;
            steady_frames += 1;
        }
        shapes = output.shapes.len();
        texts.clear();
        for clipped in &output.shapes {
            collect_labels(&clipped.shape, &mut texts);
        }
        output.drop_without_applying_deltas();
    }
    let (providers, lanes, keys, logs) = app
        .snap
        .as_ref()
        .map(|s| {
            (
                s.providers.len(),
                s.pool.lanes.len(),
                s.keys.len(),
                s.logs.len(),
            )
        })
        .unwrap_or((0, 0, 0, 0));
    let steady_avg = if steady_frames == 0 {
        first_frame_ms
    } else {
        steady_total.as_secs_f64() * 1000.0 / steady_frames as f64
    };
    HeadlessReport {
        frames: frames as u64,
        shapes_last: shapes,
        first_frame_ms,
        frame_avg_ms: steady_avg,
        screen: (size.x, size.y),
        providers,
        lanes,
        keys,
        logs,
        state_estimate_bytes: app
            .snap
            .as_ref()
            .map(PanelSnapshot::state_estimate_bytes)
            .unwrap_or(0),
        texts,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn headless_shell_renders_mock_data() {
        let mut app = PanelApp::demo();
        let report = render_headless(&mut app, 3);
        assert!(report.shapes_last > 0, "shell should emit shapes");
        assert_eq!(report.providers, 5);
        assert_eq!(report.lanes, 12);
        assert_eq!(report.logs, DemoApi::demo_log_count());
        assert!(report.state_estimate_bytes > 100_000);
    }

    #[test]
    fn bypass_actions_surface_gateway_result_and_error_in_the_panel() {
        let mut app = PanelApp::demo();
        let action = UiAction::BypassRun {
            fresh: 4,
            model: "mock-text".to_owned(),
            all_params: false,
        };

        // A refused sweep keeps the gateway's honest error on the Bypass card,
        // not only in the window-wide status strip.
        app.finish_action(
            &action,
            ActionResult::err("no gate provider serves model mock-text"),
        );
        assert_eq!(
            app.bypass.error.as_deref(),
            Some("no gate provider serves model mock-text")
        );
        assert!(app.status.as_ref().is_some_and(|status| !status.ok));
        app.set_screen(Screen::Providers);
        app.set_bypass_open(true);
        let report = render_headless(&mut app, 2);
        assert!(report.shapes_last > 0, "error state should emit shapes");

        // A started run returns the flat gateway state; the panel adopts it.
        let mut running = app.snap.as_ref().unwrap().bypass.clone();
        running.running = true;
        running.phase = "starting".to_owned();
        app.finish_action(
            &action,
            ActionResult::ok("bypass sweep started")
                .with_data(serde_json::to_value(&running).unwrap()),
        );
        assert!(app.bypass.error.is_none());
        assert!(app
            .bypass
            .notice
            .as_deref()
            .is_some_and(|notice| notice.contains("started")));
        assert!(app.snap.as_ref().unwrap().bypass.running);
        assert_eq!(app.snap.as_ref().unwrap().bypass.phase, "starting");

        // Reset adopts the returned idle state and drops the winner selection.
        app.bypass.apply_id = "row-1".to_owned();
        let mut idle = app.snap.as_ref().unwrap().bypass.clone();
        idle.running = false;
        idle.rows.clear();
        app.finish_action(
            &UiAction::BypassReset,
            ActionResult::ok("bypass overrides reset")
                .with_data(serde_json::to_value(&idle).unwrap()),
        );
        assert!(!app.snap.as_ref().unwrap().bypass.running);
        assert!(app.bypass.apply_id.is_empty());
        assert!(app.bypass.error.is_none());
    }

    #[test]
    fn provider_add_validates_and_builds_upsert_with_keys_and_models() {
        let mut form = ProviderAdd::empty();
        assert!(form.validate().is_err(), "empty form is invalid");
        form.name = "my provider".into();
        assert!(form.validate().is_err(), "spaces in name are rejected");
        form.name = "my-provider".into();
        form.base_url = "api.example/v1".into();
        assert!(form.validate().is_err(), "base_url needs a scheme");
        form.base_url = "https://api.example/v1".into();
        form.models = "muse, deepseek, ".into();
        form.api_keys = "sk-a\nsk-b, sk-a".into();
        let action = form.action().unwrap();
        let value = serde_json::to_value(&action).unwrap();
        assert_eq!(value["action"], "upsert_provider");
        assert_eq!(value["name"], "my-provider");
        assert_eq!(value["base_url"], "https://api.example/v1");
        assert_eq!(value["models"], serde_json::json!(["muse", "deepseek"]));
        assert_eq!(value["api_keys"], serde_json::json!(["sk-a", "sk-b"]));
        assert_eq!(value["transport"], "direct");
        let restored: UiAction = serde_json::from_value(value).unwrap();
        assert_eq!(restored, action);
    }

    #[test]
    fn provider_editor_renders_with_a_snapshot_provider() {
        let mut app = PanelApp::demo();
        app.screen = Screen::ProviderDetail;
        app.selected_provider = Some("opencode".to_owned());
        app.provider_edit = Some(ProviderEdit {
            name: "opencode".to_owned(),
            base_url: "https://opencode.ai".to_owned(),
            models: "deepseek-v4.1-flash-free".to_owned(),
            transport: "cli".to_owned(),
            proxy: String::new(),
            timeout_s: 300,
            auth_mode: "public".to_owned(),
            user_agent: String::new(),
            responses_api: false,
            responses_models: String::new(),
            sync_prune: false,
            confirm_delete: false,
        });
        let report = render_headless(&mut app, 4);
        assert!(report.shapes_last > 0, "provider editor should render");
        assert_eq!(app.screen, Screen::ProviderDetail);
        assert!(app.provider_edit.is_some());
    }

    #[test]
    fn log_filter_respects_level_and_query() {
        let mut logs = LogsState::new();
        let entries = vec![
            LogEntry {
                level: LogLevel::Info,
                target: "gateway".into(),
                message: "ok".into(),
                ts_ms: 0,
            },
            LogEntry {
                level: LogLevel::Error,
                target: "pool".into(),
                message: "429 storm".into(),
                ts_ms: 1,
            },
        ];
        logs.level = LevelFilter::Warn;
        logs.refill(&entries);
        assert_eq!(logs.filtered, vec![1]);
        logs.level = LevelFilter::All;
        logs.query = "gate".into();
        logs.refill(&entries);
        assert_eq!(logs.filtered, vec![0]);
    }

    #[test]
    fn every_screen_renders_text_in_both_languages() {
        let mut app = PanelApp::demo();
        for (lang, home, combos, usage) in [
            (Lang::Ru, "Сводка", "Комбо", "Использование"),
            (Lang::En, "Summary", "Combos", "Usage"),
        ] {
            app.prefs.lang = lang;
            for screen in [
                Screen::Home,
                Screen::Providers,
                Screen::Keys,
                Screen::Settings,
                Screen::Usage,
                Screen::Combos,
                Screen::Playground,
                Screen::ConfigEditor,
            ] {
                app.set_screen(screen);
                let report = render_headless(&mut app, 2);
                assert!(
                    report.shapes_last > 0 && !report.texts.is_empty(),
                    "{:?}/{:?} must paint labels",
                    screen,
                    lang
                );
                let joined = report.texts.join("\n");
                let expected = match screen {
                    Screen::Home => home,
                    Screen::Combos => combos,
                    Screen::Usage => usage,
                    _ => continue,
                };
                if screen != Screen::Usage || lang == Lang::Ru {
                    assert!(
                        joined.contains(expected),
                        "{:?}/{:?} texts missing {expected:?}: {joined:.300}",
                        screen,
                        lang
                    );
                }
            }
            // Provider detail opens on the overview; keys live on their tab.
            app.open_provider("opencode");
            let report = render_headless(&mut app, 2);
            let joined = report.texts.join("\n");
            let joined_lower = joined.to_lowercase();
            assert!(
                joined.contains("https://opencode.ai"),
                "provider detail must render the base URL"
            );
            assert!(
                joined_lower.contains(if lang == Lang::Ru {
                    "проверка маршрутов"
                } else {
                    "healthcheck"
                }),
                "provider detail opens on its overview"
            );
            app.provider_tab = ProviderTab::Keys;
            let report = render_headless(&mut app, 2);
            let joined_lower = report.texts.join("\n").to_lowercase();
            assert!(
                joined_lower.contains(if lang == Lang::Ru {
                    "ключи провайдера"
                } else {
                    "provider keys"
                }),
                "provider keys tab must render its keys section"
            );
        }

        // Each journal branch paints its own table/headline.
        for branch in [
            crate::journal::LogsBranch::Daemon,
            crate::journal::LogsBranch::Request,
            crate::journal::LogsBranch::Egress,
        ] {
            app.show_logs_branch(branch);
            let report = render_headless(&mut app, 2);
            assert!(!report.texts.is_empty(), "{branch:?} must paint text");
        }

        // Both usage windows stay renderable; 365 may honestly say it waits
        // for analytics instead of reusing the 90-day snapshot.
        app.set_screen(Screen::Usage);
        app.select_usage_days(90);
        assert!(!render_headless(&mut app, 2).texts.is_empty());
        app.select_usage_days(365);
        let wide = render_headless(&mut app, 2).texts.join("\n");
        assert!(wide.contains("365"), "365-day selection is visible");
    }

    #[test]
    fn renderer_choice_and_software_plan_are_honest() {
        assert_eq!(RendererChoice::parse("auto"), Some(RendererChoice::Auto));
        assert_eq!(RendererChoice::parse("GL"), Some(RendererChoice::Glow));
        assert_eq!(
            RendererChoice::parse("llvmpipe"),
            Some(RendererChoice::Software)
        );
        assert_eq!(RendererChoice::parse("vulkan"), None);

        let hardware = plan_renderer(RendererChoice::Glow);
        assert_eq!(hardware.effective, "hardware");
        assert!(!hardware.note.is_empty());

        let software = plan_renderer(RendererChoice::Software);
        assert_eq!(software.effective, "software");
        #[cfg(windows)]
        if let Some(dir) = &software.software_dll_dir {
            assert!(dir.join("opengl32.dll").is_file(), "{}", dir.display());
        }
        #[cfg(not(windows))]
        assert!(software.software_dll_dir.is_none());
        #[cfg(windows)]
        assert!(
            software.note.contains("Mesa") || software.note.contains("mesa"),
            "software note must name the Mesa fallback: {}",
            software.note
        );
        #[cfg(not(windows))]
        assert!(software.note.contains("llvmpipe"));
    }

    #[test]
    fn journal_level_uses_ttfb_not_total_duration() {
        let thresholds = JournalThresholds {
            slow_ttfb_ms: Some(2_500),
        };
        let mut row = RequestRow {
            status: "ok".into(),
            http_status: 200,
            attempts: 1,
            duration_ms: 12_000,
            ttfb_ms: 800,
            ..Default::default()
        };
        assert_eq!(thresholds.level(&row), JournalLevel::Ok);
        row.ttfb_ms = 3_000;
        assert_eq!(thresholds.level(&row), JournalLevel::Warn);
        row.attempts = 2;
        assert_eq!(thresholds.level(&row), JournalLevel::Retry);
        row.http_status = 429;
        assert_eq!(thresholds.level(&row), JournalLevel::Err);
        // A legacy row has no TTFB; its long total duration must not be used
        // as a substitute and must stay neutral.
        let legacy = RequestRow {
            status: "ok".into(),
            http_status: 200,
            attempts: 1,
            duration_ms: 15_000,
            ttfb_ms: 0,
            ..Default::default()
        };
        assert_eq!(thresholds.level(&legacy), JournalLevel::Ok);
    }

    #[test]
    fn journal_slow_threshold_is_a_relative_ttfb_outlier() {
        let mut rows: Vec<RequestRow> = (0..9)
            .map(|i| RequestRow {
                status: "ok".into(),
                http_status: 200,
                attempts: 1,
                duration_ms: 1_000 + i as u64 * 1_000,
                ttfb_ms: 200 + i as i64 * 20,
                ..Default::default()
            })
            .collect();
        rows.push(RequestRow {
            status: "ok".into(),
            http_status: 200,
            attempts: 1,
            duration_ms: 6_000,
            ttfb_ms: 5_000,
            ..Default::default()
        });
        let thresholds = JournalThresholds::from_rows(&rows);
        assert!(thresholds.slow_ttfb_ms.is_some());
        assert_eq!(thresholds.level(&rows[0]), JournalLevel::Ok);
        assert_eq!(thresholds.level(&rows[9]), JournalLevel::Warn);
        assert_eq!(thresholds.level(&rows[8]), JournalLevel::Ok);
    }

    #[test]
    fn journal_tokens_per_second_uses_generation_window() {
        let row = RequestRow {
            completion: 100,
            duration_ms: 2_500,
            ttfb_ms: 500,
            ..Default::default()
        };
        let tps = journal_tokens_per_sec(&row).expect("tokens/sec");
        assert!(
            (tps - 50.0).abs() < 1e-6,
            "100 tok / 2.0 s = 50 tok/s, got {tps}"
        );
        let no_tokens = RequestRow {
            completion: 0,
            duration_ms: 1_000,
            ..Default::default()
        };
        assert!(journal_tokens_per_sec(&no_tokens).is_none());
        // Non-stream delivery: ttfb ≈ duration (handler overhead only) must
        // use the full duration, not a ~50 ms denominator.
        let non_stream = RequestRow {
            completion: 1_000,
            duration_ms: 15_000,
            ttfb_ms: 14_950,
            ..Default::default()
        };
        let tps = journal_tokens_per_sec(&non_stream).expect("tokens/sec");
        assert!(tps < 100.0, "must not explode on delivery-time TTFB: {tps}");
        assert!((tps - 1000.0 / 15.0).abs() < 1e-6, "got {tps}");
    }
}
