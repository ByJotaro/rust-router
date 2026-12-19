//! Panel application: tabbed shell, screens, and the UI API task plumbing.
//!
//! Rendering is pure egui: [`PanelApp::ui`] can run inside eframe, inside
//! `egui_kittest`, or headless (no window) for CI and memory measurements.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex, Once};
use std::thread;
use std::time::{Duration, Instant};

use eframe::egui::{
    self, Align, Button, Color32, CornerRadius, Frame, Label, Layout, Margin, RichText, ScrollArea,
    Sense, Stroke, StrokeKind, TextEdit, Ui, Vec2,
};
use rr_common::LaneState;

use crate::api::{ApiError, ApiMode, EventStream, UiApi};
use crate::autostart::{self, AutostartStatus};
use crate::bypass::{parse_catalog, parse_state, BypassUi};
use crate::combos::{CombosState, STEP_KINDS};
use crate::config_editor::ConfigState;
use crate::demo::{DemoApi, DemoPoolApi};
use crate::gateway_client::{probe_gateway, GatewayProbe};
use crate::i18n::{tr, Lang};
use crate::journal::{parse_detail, parse_export, JournalState};
use crate::model::{
    compact_int, format_age, format_clock_ms, money, ActionResult, HealthRow, KeyState, KeyView,
    LevelFilter, LogEntry, LogLevel, PanelSnapshot, PoolSectionError, PoolSnapshot, ProviderState,
    ProviderView, RequestRow, UiAction, UiEvent, UiStatus, UsageEvent,
};
use crate::pool_api::{PoolAction, PoolApi, PoolConnectionState, PoolMsg, PoolSession};
use crate::session::{ConnectionState, LiveMsg, RemoteSession};
use crate::theme::{self, Palette, CORNER, CORNER_SM, PALETTE};
use crate::usage::UsageState;
use crate::widgets::{badge, bar, caption, card, dot, hline, kpi, kv, section};
use crate::{EFRAME_VERSION, EGUI_VERSION, UI_VERSION};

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
    Pool,
    Logs,
    Settings,
    Network,
    Usage,
    Combos,
    Config,
    ProviderDetail,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum ProviderFilter {
    #[default]
    All,
    Online,
    Paused,
    Breaker,
}

// Warp-router still owns its own binary and window (`wpanel`). The AI panel
// keeps the gateway pool/network surfaces too: they are two navigation entries
// that were reachable only by internal routes, which read as missing pages.
const TABS: [(Screen, &str, &str, &str); 10] = [
    (Screen::Home, "01", "Главная", "Home"),
    (Screen::Providers, "02", "Провайдеры", "Providers"),
    (Screen::Combos, "03", "Комбо", "Combos"),
    (Screen::Usage, "04", "Использование", "Usage"),
    (Screen::Logs, "05", "Журналы", "Logs"),
    (Screen::Pool, "06", "Пул", "Pool"),
    (Screen::Network, "07", "Сеть", "Network"),
    (Screen::Settings, "08", "Настройки", "Settings"),
    (Screen::Keys, "09", "Ключи", "Keys"),
    (Screen::Config, "10", "Конфиг", "Config"),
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

enum PoolBackend {
    /// In-process deterministic double (`--demo`, tests).
    Local(Arc<dyn PoolApi>),
    /// Real wrouter v1 HTTP API on a background thread.
    Remote(PoolSession),
    /// No pool API attached yet; the screen explains the missing flag.
    None,
}

/// Network-tab state. All HTTP work happens in [`PoolSession`]; this struct
/// only holds the last snapshot, form fields and arm/confirm state.
struct PoolUi {
    backend: PoolBackend,
    snap: Option<PoolSnapshot>,
    conn: PoolConnectionState,
    conn_detail: String,
    error: Option<String>,
    action_status: Option<StatusMsg>,
    busy: Option<&'static str>,
    last_refresh: Instant,
    create_count: u32,
    create_delay_s: u32,
    rotate_mode: String,
    rotate_interval_s: u32,
    rotate_touched: bool,
    scan_timeout_ms: u32,
    scan_ipv4: bool,
    connect_server: String,
    armed_delete: Option<String>,
    armed_rotate: bool,
    armed_retunnel: bool,
    armed_redraw_pool: bool,
    warp_mode: String,
    warp_mode_touched: bool,
    pool_enabled: bool,
    pool_size: usize,
    pool_set_touched: bool,
}

impl Default for PoolUi {
    fn default() -> Self {
        Self {
            backend: PoolBackend::None,
            snap: None,
            conn: PoolConnectionState::Stopped,
            conn_detail: String::new(),
            error: None,
            action_status: None,
            busy: None,
            last_refresh: Instant::now(),
            create_count: 1,
            create_delay_s: 0,
            rotate_mode: "manual".to_owned(),
            rotate_interval_s: 300,
            rotate_touched: false,
            scan_timeout_ms: 3_000,
            scan_ipv4: true,
            connect_server: String::new(),
            armed_delete: None,
            armed_rotate: false,
            armed_retunnel: false,
            armed_redraw_pool: false,
            warp_mode: "proxy".to_owned(),
            warp_mode_touched: false,
            pool_enabled: true,
            pool_size: 0,
            pool_set_touched: false,
        }
    }
}

impl PoolUi {
    fn local(api: Arc<dyn PoolApi>) -> Self {
        let snapshot = api.snapshot();
        let mut ui = Self {
            backend: PoolBackend::Local(api),
            ..Self::default()
        };
        ui.apply_snapshot(snapshot);
        ui
    }

    fn remote(session: PoolSession) -> Self {
        Self {
            backend: PoolBackend::Remote(session),
            conn: PoolConnectionState::Connecting,
            busy: Some("pool snapshot"),
            ..Self::default()
        }
    }

    fn mode(&self) -> ApiMode {
        match &self.backend {
            PoolBackend::Local(api) => api.mode(),
            PoolBackend::Remote(_) => ApiMode::Live,
            PoolBackend::None => ApiMode::Live,
        }
    }

    fn endpoint(&self) -> String {
        match &self.backend {
            PoolBackend::Local(api) => api.endpoint(),
            PoolBackend::Remote(session) => session.endpoint(),
            PoolBackend::None => String::new(),
        }
    }

    fn token_configured(&self) -> bool {
        match &self.backend {
            PoolBackend::Local(api) => api.token_configured(),
            PoolBackend::Remote(session) => session.token_configured(),
            PoolBackend::None => false,
        }
    }

    fn apply_snapshot(&mut self, snapshot: PoolSnapshot) {
        self.conn = if snapshot.all_failed() {
            PoolConnectionState::Unavailable
        } else if snapshot.section_errors().is_empty() {
            PoolConnectionState::Connected
        } else {
            PoolConnectionState::Partial
        };
        self.conn_detail = snapshot
            .first_error()
            .map(PoolSectionError::render)
            .unwrap_or_default();
        if snapshot.all_failed() {
            self.error = snapshot.first_error().map(PoolSectionError::render);
        } else if self.conn.connected() {
            self.error = None;
        }
        if !self.rotate_touched {
            if let Some(status) = &snapshot.status {
                if !status.rotate_mode.is_empty() {
                    self.rotate_mode = status.rotate_mode.clone();
                }
                if status.rotate_interval_s > 0 {
                    self.rotate_interval_s = status.rotate_interval_s as u32;
                }
            }
        }
        if self.connect_server.is_empty() {
            if let Some(server) = snapshot
                .servers
                .iter()
                .find(|endpoint| endpoint.up())
                .or_else(|| snapshot.servers.first())
            {
                self.connect_server = server.addr.clone();
            }
        }
        if let Some(status) = &snapshot.status {
            if !self.warp_mode_touched && !status.mode.is_empty() {
                self.warp_mode = status.mode.clone();
            }
        }
        if !self.pool_set_touched {
            if let Some(pool) = &snapshot.pool {
                self.pool_enabled = pool.enabled;
                if pool.size > 0 {
                    self.pool_size = pool.size;
                }
            }
        }
        self.snap = Some(snapshot);
        self.last_refresh = Instant::now();
    }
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
    configured: bool,
    conn: Option<ConnectionState>,
    conn_attempt: u32,
    conn_retry_s: u64,
    conn_detail: String,
    last_snapshot_at: Option<Instant>,
    last_event_at: Option<Instant>,
    status_view: Option<UiStatus>,
    last_usage: Option<UsageEvent>,
    quota_edit: Option<QuotaEdit>,
    key_create: Option<KeyCreate>,
    provider_edit: Option<ProviderEdit>,
    provider_add: Option<ProviderAdd>,
    provider_q: String,
    provider_filter: ProviderFilter,
    provider_keys_form: Option<ProviderKeysForm>,
    model_test_provider: String,
    model_test_model: String,
    model_test_result: Option<ModelTestOutcome>,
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
    pool: PoolUi,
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
            configured: false,
            conn: None,
            conn_attempt: 0,
            conn_retry_s: 0,
            conn_detail: String::new(),
            last_snapshot_at: None,
            last_event_at: None,
            status_view: None,
            last_usage: None,
            quota_edit: None,
            key_create: None,
            provider_edit: None,
            provider_add: None,
            provider_q: String::new(),
            provider_filter: ProviderFilter::All,
            provider_keys_form: None,
            model_test_provider: String::new(),
            model_test_model: String::new(),
            model_test_result: None,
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
            pool: PoolUi::default(),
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
    /// The Network tab uses the deterministic wrouter double.
    pub fn demo() -> Self {
        let api = DemoApi::new(7);
        let egress = api.snapshot().map(|snap| snap.egress).unwrap_or_default();
        let mut app = Self::with_api(Arc::new(api));
        app.attach_pool_api(Arc::new(DemoPoolApi::new()));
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

    /// Attach an in-process pool API (demo/tests). Real use goes through
    /// [`Self::attach_live_pool`].
    pub fn attach_pool_api(&mut self, api: Arc<dyn PoolApi>) {
        self.pool = PoolUi::local(api);
    }

    /// Attach the real wrouter v1 API. All HTTP calls run on `rr-ui-pool`.
    pub fn attach_live_pool(&mut self, base: impl Into<String>, token: impl Into<String>) {
        let base = base.into();
        let token = token.into();
        match PoolSession::spawn(base.clone(), token) {
            Ok(session) => self.pool = PoolUi::remote(session),
            Err(err) => {
                self.pool = PoolUi {
                    conn: PoolConnectionState::Stopped,
                    conn_detail: err.clone(),
                    error: Some(format!("pool IO thread: {err} ({base})")),
                    ..PoolUi::default()
                };
            }
        }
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
        self.screen = Screen::ProviderDetail;
        self.screen_started = Instant::now();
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

    pub fn pool_connection(&self) -> PoolConnectionState {
        self.pool.conn
    }

    pub fn pool_mode(&self) -> ApiMode {
        self.pool.mode()
    }

    pub fn pool_endpoint(&self) -> String {
        self.pool.endpoint()
    }

    pub fn pool_token_configured(&self) -> bool {
        self.pool.token_configured()
    }

    pub fn pool_snapshot(&self) -> Option<&PoolSnapshot> {
        self.pool.snap.as_ref()
    }

    pub fn pool_error(&self) -> Option<&str> {
        self.pool.error.as_deref()
    }

    /// Drain background pool, snapshot/action tasks, SSE events and remote
    /// messages without drawing a frame. Used by the headless CLI and the
    /// acceptance pass so printed state reflects completed work.
    pub fn poll_background(&mut self) {
        self.poll_pool();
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

    /// Configure style once the egui context exists (eframe, kittest or headless).
    pub fn configure(&mut self, ctx: &egui::Context) {
        if !self.configured {
            theme::apply(ctx);
            self.configured = true;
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

    fn poll_pool(&mut self) {
        let mut pending = Vec::new();
        if let PoolBackend::Remote(session) = &self.pool.backend {
            while let Some(message) = session.try_recv() {
                pending.push(message);
            }
        }
        for message in pending {
            match message {
                PoolMsg::Snapshot(snapshot) => {
                    self.pool.busy = None;
                    self.pool.apply_snapshot(*snapshot);
                }
                PoolMsg::ActionDone(action, Ok(text)) => {
                    // The pool worker always refreshes right after an action;
                    // stay busy until that snapshot lands so the periodic timer
                    // cannot queue a duplicate full fetch.
                    self.pool.busy = Some("pool snapshot");
                    self.pool.last_refresh = Instant::now();
                    self.pool.action_status = Some(StatusMsg {
                        text: format!("{}: {text}", action.name()),
                        ok: true,
                    });
                    self.pool.error = None;
                }
                PoolMsg::ActionDone(action, Err(err)) => {
                    self.pool.busy = Some("pool snapshot");
                    self.pool.last_refresh = Instant::now();
                    self.pool.error = Some(err.to_string());
                    self.pool.action_status = Some(StatusMsg {
                        text: format!("{}: {err}", action.name()),
                        ok: false,
                    });
                }
                PoolMsg::Connection(state, detail) => {
                    self.pool.conn = state;
                    self.pool.conn_detail = detail;
                }
            }
        }
    }

    fn refresh_pool(&mut self) {
        if let PoolBackend::Local(api) = &self.pool.backend {
            let api = Arc::clone(api);
            let snapshot = api.snapshot();
            self.pool.apply_snapshot(snapshot);
            return;
        }
        if matches!(&self.pool.backend, PoolBackend::None) {
            self.pool.error =
                Some("pool API is not configured: use --pool-api/RR_POOL_URL".to_owned());
            return;
        }
        // Never queue a second refresh behind an in-flight snapshot or action;
        // the worker answers every action with a fresh snapshot of its own.
        if self.pool.busy.is_some() {
            return;
        }
        let requested = match &self.pool.backend {
            PoolBackend::Remote(session) => session.request_refresh(),
            _ => false,
        };
        if requested {
            self.pool.busy = Some("pool snapshot");
        } else {
            self.pool.error = Some("pool API session stopped".to_owned());
            self.pool.conn = PoolConnectionState::Stopped;
            self.pool.last_refresh = Instant::now();
        }
    }

    fn dispatch_pool(&mut self, action: PoolAction) {
        if let PoolBackend::Local(api) = &self.pool.backend {
            let api = Arc::clone(api);
            match api.action(&action) {
                Ok(text) => {
                    self.pool.action_status = Some(StatusMsg {
                        text: format!("{}: {text}", action.name()),
                        ok: true,
                    });
                    self.pool.error = None;
                }
                Err(err) => {
                    self.pool.error = Some(err.to_string());
                    self.pool.action_status = Some(StatusMsg {
                        text: format!("{}: {err}", action.name()),
                        ok: false,
                    });
                }
            }
            let snapshot = api.snapshot();
            self.pool.apply_snapshot(snapshot);
            return;
        }
        let dispatched = if let PoolBackend::Remote(session) = &self.pool.backend {
            session.dispatch(action.clone())
        } else {
            false
        };
        if dispatched {
            self.pool.busy = Some(action.name());
            self.pool.error = None;
            self.pool.action_status = None;
        } else {
            self.pool.error = Some(if matches!(&self.pool.backend, PoolBackend::None) {
                "pool API is not configured: use --pool-api/RR_POOL_URL".to_owned()
            } else {
                "pool API session stopped".to_owned()
            });
        }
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
            UiAction::UsageAnalytics { .. } => {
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
        let pool_footer = {
            let live = self
                .pool
                .snap
                .as_ref()
                .and_then(|snapshot| snapshot.pool.as_ref());
            match (live, self.snap.as_ref()) {
                (Some(pool), _) => Some((pool.up(), pool.size.max(pool.backends.len()))),
                (None, Some(snap)) => Some((snap.pool.up, snap.pool.total)),
                _ => None,
            }
        };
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
                                .rect_filled(logo, CornerRadius::same(8), p.accent);
                            ui.painter()
                                .rect_filled(logo.shrink(8.5), CornerRadius::same(5), p.bg);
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
                        ui.add_space(6.7);
                        egui::Panel::bottom("nav-footer")
                            .show_separator_line(false)
                            .exact_size(110.0)
                            .frame(Frame::new().fill(p.panel).inner_margin(Margin {
                                left: 8,
                                right: 0,
                                top: 0,
                                bottom: 0,
                            }))
                            .show(ui, |ui| {
                                ui.with_layout(Layout::bottom_up(Align::Min), |ui| {
                                    ui.add_space(20.0);
                                    let version = version_label(&app_version);
                                    ui.label(
                                        RichText::new(format!(
                                            "{} ({})",
                                            version,
                                            if matches!(self.mode(), ApiMode::Live) {
                                                "live"
                                            } else {
                                                "demo"
                                            }
                                        ))
                                        .size(12.0)
                                        .monospace()
                                        .color(p.dim),
                                    );
                                    ui.add_space(4.0);
                                    ui.horizontal(|ui| {
                                        ui.spacing_mut().item_spacing.x = 6.0;
                                        if let Some((up, total)) = pool_footer {
                                            let color = p.text;
                                            let (dot_rect, _) = ui.allocate_exact_size(
                                                Vec2::new(9.0, 9.0),
                                                Sense::hover(),
                                            );
                                            crate::home::pulse_dot(ui, dot_rect.center(), color);
                                            ui.label(
                                                RichText::new(format!(
                                                    "{} {}/{}",
                                                    tr(lang, "wpool", "wpool"),
                                                    up,
                                                    total
                                                ))
                                                .size(12.0)
                                                .monospace()
                                                .color(p.dim),
                                            );
                                        } else {
                                            ui.label(
                                                RichText::new(tr(lang, "пул n/a", "pool n/a"))
                                                    .size(11.0)
                                                    .monospace()
                                                    .color(p.faint),
                                            );
                                        }
                                    });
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
        let pool_footer = {
            let live = self
                .pool
                .snap
                .as_ref()
                .and_then(|snapshot| snapshot.pool.as_ref());
            match (live, self.snap.as_ref()) {
                (Some(pool), _) => Some((pool.up(), pool.size.max(pool.backends.len()))),
                (None, Some(snap)) => Some((snap.pool.up, snap.pool.total)),
                _ => None,
            }
        };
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
        self.poll_pool();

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
        let pool_view = matches!(self.screen, Screen::Pool | Screen::Network);
        if active
            && pool_view
            && !matches!(&self.pool.backend, PoolBackend::None)
            && self.pool.busy.is_none()
            && self.pool.last_refresh.elapsed() >= Duration::from_secs(3)
        {
            self.refresh_pool();
        }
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
            if matches!(self.pool.busy, Some("pool snapshot")) {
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
            if pool_view
                && !matches!(&self.pool.backend, PoolBackend::None)
                && self.pool.busy.is_none()
            {
                let wait = Duration::from_secs(3).saturating_sub(self.pool.last_refresh.elapsed());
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
                    .inner_margin(Margin::symmetric(16, 14)),
            )
            .show(ui, |ui| {
                graphite_backdrop(ui, &p);
                let reveal = self.screen_reveal();
                ui.scope(|ui| {
                    ui.set_opacity(reveal);
                    ui.add_space((1.0 - reveal) * 10.0);
                    if screen == Screen::Logs {
                        // The journal owns an inner table viewport, but its cards
                        // and footer still need a page scroller: ten request rows
                        // plus the pager used to clip at the fold. Reserve the
                        // same 24 px for the page scrollbar as every other screen.
                        ScrollArea::vertical()
                            .id_salt("logs-page")
                            .auto_shrink([false, false])
                            .scroll_bar_visibility(
                                egui::scroll_area::ScrollBarVisibility::AlwaysVisible,
                            )
                            .show(ui, |ui| {
                                let w = ui.available_width();
                                ui.set_max_width((w - 24.0).max(320.0));
                                self.logs(ui);
                            });
                    } else {
                        ScrollArea::vertical()
                            .id_salt(screen_key(screen))
                            .auto_shrink([false, false])
                            .scroll_bar_visibility(
                                egui::scroll_area::ScrollBarVisibility::AlwaysVisible,
                            )
                            .show(ui, |ui| {
                                // The vertical scrollbar consumes ~24 px. Reserve it
                                // here, otherwise a four-column KPI row measures the
                                // full viewport and its last card runs under the bar.
                                let w = ui.available_width();
                                ui.set_max_width((w - 24.0).max(320.0));
                                match screen {
                                    Screen::Home => self.home2(ui),
                                    Screen::Providers => self.providers(ui),
                                    Screen::Keys => self.keys(ui),
                                    Screen::Pool => self.pool(ui),
                                    Screen::Logs => {}
                                    Screen::Settings => self.settings(ui),
                                    Screen::Network => self.network(ui),
                                    Screen::Usage => self.usage(ui),
                                    Screen::Combos => self.combos(ui),
                                    Screen::Config => self.config_screen(ui),
                                    Screen::ProviderDetail => self.provider_detail(ui),
                                }
                            });
                    }
                });
            });
    }

    fn home2(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let lang = self.prefs.lang;
        let Some(snap) = self.snap.as_ref() else {
            let view = crate::home::HomeView {
                lang,
                days: &[],
                models: &[],
                providers_healthy: 0,
                providers_total: 0,
                open_breakers: 0,
                providers_down: 0,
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
        let providers_healthy = snap
            .providers
            .iter()
            .filter(|provider| {
                provider.keys_healthy > 0
                    && provider.breaker != "open"
                    && provider.state != ProviderState::Disabled
            })
            .count();
        let open_breakers = snap
            .providers
            .iter()
            .filter(|provider| provider.breaker == "open")
            .count();
        let providers_down = snap
            .providers
            .iter()
            .filter(|provider| provider.state == ProviderState::Down)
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
            providers_healthy,
            providers_total: snap.providers.len(),
            open_breakers,
            providers_down,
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

    fn home(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let lang = self.prefs.lang;
        let mut pending: Option<UiAction> = None;
        if self.snap.is_none() {
            self.empty_state(ui, lang);
            return;
        }
        {
            let snap = self.snap.as_ref().unwrap();
            let gate = &snap.gateway;
            let pool = &snap.pool;
            let cost_reason = snap.unavailable_for("cost");
            // The gateway's own pool may be absent in the split deployment:
            // wrouter is the pool daemon and the panel has its own connection.
            // Show that live snapshot instead of calling the pool unavailable.
            let live_pool = self
                .pool
                .snap
                .as_ref()
                .and_then(|snapshot| snapshot.pool.as_ref());
            let live_status = self
                .pool
                .snap
                .as_ref()
                .and_then(|snapshot| snapshot.status.as_ref());
            let pool_reason = snap.unavailable_for("pool").filter(|_| live_pool.is_none());
            let book_reason = snap.unavailable_for("book");
            let mode = self.mode();
            hero_header(
                ui,
                &p,
                &format!("AI-ROUTER · {}", tr(lang, "ГЛАВНАЯ", "OVERVIEW")),
                tr(lang, "Сводка", "Summary"),
                tr(lang, "за 30 дней", "last 30 days"),
                tr(
                    lang,
                    "снимок состояния роутера и пула",
                    "router and pool state at a glance",
                ),
                mode_badge(mode, lang),
                if mode == ApiMode::Mock { p.info } else { p.ok },
                Some((tr(lang, "30д", "30d"), p.accent)),
            );
            if !snap.unavailable.is_empty() {
                let mut unavailable = snap.unavailable.clone();
                if live_pool.is_some() {
                    unavailable.retain(|entry| !entry.starts_with("pool:"));
                }
                if !unavailable.is_empty() {
                    ui.add_space(6.0);
                    unavailable_banner(ui, &p, lang, &unavailable);
                }
            }
            ui.add_space(8.0);
            let spend_value = if cost_reason.is_some() {
                "n/a".to_owned()
            } else {
                money(gate.cost_cents)
            };
            let spend_sub = if let Some(reason) = cost_reason {
                truncate_text(reason, 74)
            } else {
                format!(
                    "{} err / 5m · p95 {} ms",
                    gate.errors_5m, gate.latency_p95_ms
                )
            };
            let (pool_up, pool_total, pool_sub, pool_ok) = if let Some(live) = live_pool {
                let up = live.up();
                let total = live.size.max(live.backends.len());
                let unique = live_status.map(|status| status.pool_unique).unwrap_or(0);
                (
                    up,
                    total,
                    format!("{} unique /64 · wrouter", unique),
                    up == total,
                )
            } else if pool_reason.is_some() && pool.total == 0 {
                (0, 0, truncate_text(pool_reason.unwrap_or(""), 74), false)
            } else {
                (
                    pool.up,
                    pool.total,
                    format!(
                        "{} unique /64 · rot {}",
                        pool.unique_groups, pool.rotate_total
                    ),
                    pool.up == pool.total,
                )
            };
            let pool_value = if pool_total == 0 {
                "n/a".to_owned()
            } else {
                format!("{pool_up}/{pool_total}")
            };
            let open_breakers = snap
                .providers
                .iter()
                .filter(|provider| provider.breaker == "open")
                .count();
            let providers_total = snap.providers.len();
            let providers_healthy = snap
                .providers
                .iter()
                .filter(|provider| {
                    provider.keys_healthy > 0
                        && provider.breaker != "open"
                        && provider.state != ProviderState::Disabled
                })
                .count();
            let providers_down = snap
                .providers
                .iter()
                .filter(|provider| provider.state == ProviderState::Down)
                .count();
            let error_logs = snap
                .logs
                .iter()
                .filter(|entry| entry.level.severity() >= LogLevel::Warn.severity())
                .count();
            let usage30 = if snap.usage_days.len() > 30 {
                &snap.usage_days[snap.usage_days.len() - 30..]
            } else {
                snap.usage_days.as_slice()
            };
            let tokens_in_30: i64 = usage30.iter().map(|day| day.prompt.max(0)).sum();
            let tokens_out_30: i64 = usage30.iter().map(|day| day.completion.max(0)).sum();
            let tokens_30 = tokens_in_30.saturating_add(tokens_out_30);
            let today = &snap.usage.today;
            let today_requests = if today.requests > 0 {
                today.requests as u64
            } else {
                usage30
                    .last()
                    .map(|day| day.requests.max(0) as u64)
                    .unwrap_or(gate.requests_total)
            };
            let today_errors = today.errors.max(0) as u64;
            ui.columns(4, |cols| {
                kpi(
                    &mut cols[0],
                    &p,
                    tr(lang, "Провайдеры живы", "Providers healthy"),
                    &format!("{providers_healthy}/{providers_total}"),
                    &format!("{} open · {} down", open_breakers, providers_down),
                    p.text,
                );
                kpi(
                    &mut cols[1],
                    &p,
                    tr(lang, "Запросы сегодня", "Requests today"),
                    &compact_int(today_requests),
                    &format!(
                        "{} err · {} / 5m",
                        compact_int(today_errors),
                        compact_int(gate.requests_5m)
                    ),
                    p.text,
                );
                kpi(
                    &mut cols[2],
                    &p,
                    tr(lang, "Токены · 30 дней", "Tokens · 30d"),
                    &compact_int(tokens_30.max(0) as u64),
                    &format!(
                        "in {} · out {}",
                        compact_int(tokens_in_30.max(0) as u64),
                        compact_int(tokens_out_30.max(0) as u64)
                    ),
                    p.text,
                );
                kpi(
                    &mut cols[3],
                    &p,
                    tr(lang, "Паузы / ошибки", "Breakers / errors"),
                    &format!("{open_breakers} / {error_logs}"),
                    tr(lang, "брейкеры и журнал", "breakers and journal"),
                    p.text,
                );
            });
            ui.add_space(8.0);
            ui.horizontal_wrapped(|ui| {
                dot(ui, if pool_ok { p.ok } else { p.warn }, 3.0);
                ui.label(
                    RichText::new(format!(
                        "{} {} · {}",
                        tr(lang, "wpool", "wpool"),
                        pool_value,
                        pool_sub
                    ))
                    .size(10.0)
                    .monospace()
                    .color(p.dim),
                );
                ui.label(RichText::new("·").size(10.0).color(p.faint));
                ui.label(
                    RichText::new(format!(
                        "{} {} · {}",
                        tr(lang, "расход", "spend"),
                        spend_value,
                        spend_sub
                    ))
                    .size(10.0)
                    .monospace()
                    .color(p.faint),
                );
                ui.label(RichText::new("·").size(10.0).color(p.faint));
                ui.label(
                    RichText::new(format!(
                        "{} {}",
                        tr(lang, "активных", "active"),
                        gate.active_requests
                    ))
                    .size(10.0)
                    .monospace()
                    .color(p.faint),
                );
            });
            ui.add_space(10.0);
            home_token_chart(ui, &p, lang, &snap.usage_days);
            ui.add_space(10.0);
            home_activity(ui, &p, lang, &snap.usage_days, &snap.usage_models);
            ui.add_space(10.0);
            card(ui, &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Последние запросы", "Recent requests"),
                    tr(
                        lang,
                        "строки из журнала запросов",
                        "rows from the request journal",
                    ),
                );
                if snap.requests.is_empty() {
                    let message = if snap.gateway.requests_total > 0 {
                        tr(
                            lang,
                            "строки запросов недоступны в этом снимке (только счётчики)",
                            "request rows unavailable in this snapshot (counters only)",
                        )
                    } else if let Some(reason) = snap.unavailable_for("requests") {
                        reason
                    } else {
                        tr(lang, "запросов пока нет", "no requests recorded yet")
                    };
                    ui.label(RichText::new(message).size(11.0).color(p.warn));
                } else {
                    request_table(ui, &p, lang, &snap.requests);
                }
            });
            ui.add_space(10.0);
            card(ui, &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Последние ошибки", "Recent errors"),
                    tr(lang, "журнал", "from the log"),
                );
                let mut shown = 0;
                for entry in snap.logs.iter().rev() {
                    if entry.level.severity() < LogLevel::Warn.severity() {
                        continue;
                    }
                    log_line(ui, &p, entry, lang);
                    shown += 1;
                    if shown >= 8 {
                        break;
                    }
                }
                if shown == 0 {
                    ui.label(
                        RichText::new(tr(lang, "ошибок нет", "no errors"))
                            .size(11.5)
                            .color(p.ok),
                    );
                }
            });
            ui.add_space(6.0);
            ui.horizontal(|ui| {
                let book_enabled = book_reason.is_none();
                let button = Button::new(tr(lang, "Перечитать книгу", "Reload book"));
                let response = ui.add_enabled(book_enabled, button);
                if response.clicked() {
                    pending = Some(UiAction::ReloadBook);
                }
                if let Some(reason) = book_reason {
                    response.on_hover_text(reason);
                    ui.label(
                        RichText::new(truncate_text(reason, 120))
                            .size(10.0)
                            .color(p.warn),
                    );
                }
                if ui
                    .button(tr(lang, "Открыть журналы", "Open logs"))
                    .clicked()
                {
                    self.screen = Screen::Logs;
                }
            });
        }
        if let Some(action) = pending {
            self.dispatch_action(action);
        }
    }

    fn providers(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let lang = self.prefs.lang;
        let mut open_provider: Option<String> = None;
        let mut pending: Option<UiAction> = None;
        let mut open_add = false;
        let mut healthcheck_all = false;
        if self.snap.is_none() {
            self.empty_state(ui, lang);
            return;
        }
        {
            let snap = self.snap.as_ref().unwrap();
            headline(
                ui,
                &p,
                tr(lang, "Провайдеры", "Providers"),
                tr(
                    lang,
                    "маршруты, ключи, брейкеры и проверки",
                    "routes, keys, breakers and healthchecks",
                ),
                self.mode(),
                lang,
            );
            let providers = snap.providers.clone();
            let total = providers.len();
            let healthy = providers
                .iter()
                .filter(|provider| {
                    provider.keys_healthy > 0
                        && provider.breaker != "open"
                        && provider.state != ProviderState::Disabled
                })
                .count();
            let open_breakers = providers
                .iter()
                .filter(|provider| provider.breaker == "open")
                .count();
            let disabled = providers
                .iter()
                .filter(|provider| provider.state == ProviderState::Disabled)
                .count();
            drop(snap);
            ui.horizontal_wrapped(|ui| {
                dot(ui, if healthy == total { p.ok } else { p.warn }, 3.0);
                ui.label(
                    RichText::new(format!(
                        "{} {}/{} · {}: {} · {}: {}",
                        tr(lang, "живы", "healthy"),
                        healthy,
                        total,
                        tr(lang, "брейкеры", "breakers"),
                        open_breakers,
                        tr(lang, "выкл", "off"),
                        disabled
                    ))
                    .size(10.0)
                    .monospace()
                    .color(p.faint),
                );
            });
            ui.add_space(8.0);
            card(ui, &p, |ui| {
                ui.horizontal(|ui| {
                    // Align the toolbar rail with the provider grid below.
                    ui.add_space(18.0);
                    ui.label(mono(tr(lang, "ПОИСК", "SEARCH"), 10.0, p.faint));
                    let search = TextEdit::singleline(&mut self.provider_q)
                        .hint_text(tr(lang, "имя, модель, хост", "name, model, host"))
                        .desired_width(240.0);
                    name_widget(
                        &ui.add(search),
                        egui::accesskit::Role::Search,
                        "provider search",
                    );
                    ui.add_space(4.0);
                    for (filter, ru, en) in [
                        (ProviderFilter::All, "Все", "All"),
                        (ProviderFilter::Online, "В сети", "Online"),
                        (ProviderFilter::Paused, "Пауза", "Paused"),
                        (ProviderFilter::Breaker, "Брейкер", "Breaker"),
                    ] {
                        let selected = self.provider_filter == filter;
                        if filter_chip(ui, &p, tr(lang, ru, en), selected, 64.0) {
                            self.provider_filter = filter;
                        }
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        ui.add_space(20.0);
                        if ui
                            .add(
                                egui::Button::new(
                                    RichText::new(tr(lang, "Проверить всё", "Healthcheck all"))
                                        .size(10.5)
                                        .color(p.text),
                                )
                                .fill(p.accent.gamma_multiply(0.10))
                                .stroke(Stroke::new(1.0, p.accent.gamma_multiply(0.45)))
                                .min_size(egui::vec2(0.0, 26.0)),
                            )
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
                let q = self.provider_q.trim().to_ascii_lowercase();
                let filtered: Vec<ProviderView> = providers
                    .iter()
                    .filter(|provider| {
                        let status_match = match self.provider_filter {
                            ProviderFilter::All => true,
                            ProviderFilter::Online => {
                                provider.keys_healthy > 0
                                    && provider.breaker != "open"
                                    && provider.state != ProviderState::Disabled
                            }
                            ProviderFilter::Paused => {
                                provider.keys_healthy == 0 && provider.breaker != "open"
                            }
                            ProviderFilter::Breaker => provider.breaker == "open",
                        };
                        let text_match = q.is_empty()
                            || provider.name.to_ascii_lowercase().contains(&q)
                            || provider.base_url.to_ascii_lowercase().contains(&q)
                            || provider
                                .models
                                .iter()
                                .any(|model| model.to_ascii_lowercase().contains(&q));
                        status_match && text_match
                    })
                    .cloned()
                    .collect();
                ui.add_space(7.0);
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(format!(
                            "{} {} / {}",
                            tr(lang, "показано", "showing"),
                            filtered.len(),
                            total
                        ))
                        .size(10.0)
                        .monospace()
                        .color(p.faint),
                    );
                    if !q.is_empty() || self.provider_filter != ProviderFilter::All {
                        if ui
                            .add(
                                Button::new(tr(lang, "Сбросить", "Reset"))
                                    .small()
                                    .fill(Color32::TRANSPARENT)
                                    .stroke(Stroke::NONE),
                            )
                            .clicked()
                        {
                            self.provider_q.clear();
                            self.provider_filter = ProviderFilter::All;
                        }
                    }
                });
                ui.add_space(8.0);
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
                        ui.add_space(6.0);
                        if ui.button(tr(lang, "+ Провайдер", "+ Provider")).clicked() {
                            open_add = true;
                        }
                    });
                    ui.add_space(18.0);
                } else {
                    let cols = filtered.len().min(if ui.available_width() >= 1200.0 {
                        3
                    } else if ui.available_width() >= 620.0 {
                        2
                    } else {
                        1
                    });
                    let gap = 8.0;
                    let width =
                        ((ui.available_width() - gap * (cols - 1) as f32) / cols as f32).max(240.0);
                    let old_spacing_y = ui.spacing().item_spacing.y;
                    ui.spacing_mut().item_spacing.y = 0.0;
                    for chunk in filtered.chunks(cols) {
                        // An incomplete last row used to hug the left edge and
                        // leave a dead third of the panel empty. Centre it, and
                        // when exactly one slot is free fill it with the same
                        // "add provider" affordance the header exposes.
                        let missing = cols.saturating_sub(chunk.len());
                        let fill_tile = missing == 1
                            && q.is_empty()
                            && self.provider_filter == ProviderFilter::All;
                        let pad = if missing > 0 && !fill_tile {
                            (missing as f32 * (width + gap)) * 0.5
                        } else {
                            0.0
                        };
                        ui.horizontal_top(|ui| {
                            ui.spacing_mut().item_spacing.x = gap;
                            if pad > 0.0 {
                                ui.add_space(pad);
                            }
                            for provider in chunk {
                                provider_card(ui, &p, lang, provider, width, &mut open_provider);
                            }
                            if fill_tile {
                                provider_add_tile(ui, &p, lang, width, &mut open_add);
                            }
                        });
                        ui.add_space(gap);
                    }
                    ui.spacing_mut().item_spacing.y = old_spacing_y;
                }
            });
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
            egui::Window::new(tr(lang, "Новый провайдер", "New provider"))
                .collapsible(false)
                .resizable(false)
                .show(ui.ctx(), |ui| {
                    egui::Grid::new("provider-add-grid")
                        .num_columns(2)
                        .spacing([12.0, 6.0])
                        .show(ui, |ui| {
                            ui.label(tr(lang, "Имя", "Name"));
                            ui.add(
                                egui::TextEdit::singleline(&mut form.name)
                                    .desired_width(340.0)
                                    .hint_text("my-provider"),
                            );
                            ui.end_row();
                            ui.label("base_url");
                            ui.add(
                                egui::TextEdit::singleline(&mut form.base_url)
                                    .desired_width(340.0)
                                    .font(egui::TextStyle::Monospace)
                                    .hint_text("https://api.example/v1"),
                            );
                            ui.end_row();
                            ui.label(tr(lang, "Модели", "Models"));
                            ui.add(
                                egui::TextEdit::multiline(&mut form.models)
                                    .desired_rows(2)
                                    .desired_width(340.0)
                                    .hint_text(tr(
                                        lang,
                                        "через запятую; пусто = wildcard",
                                        "comma separated; empty = wildcard",
                                    )),
                            );
                            ui.end_row();
                            ui.label(tr(lang, "API-ключи", "API keys"));
                            ui.add(
                                egui::TextEdit::multiline(&mut form.api_keys)
                                    .desired_rows(2)
                                    .desired_width(340.0)
                                    .font(egui::TextStyle::Monospace)
                                    .hint_text(tr(
                                        lang,
                                        "по одному в строке; пусто = без ключей",
                                        "one per line; empty = no keys",
                                    )),
                            );
                            ui.end_row();
                            ui.label(tr(lang, "Транспорт", "Transport"));
                            ui.horizontal(|ui| {
                                for mode in ["direct", "gate"] {
                                    ui.selectable_value(&mut form.transport, mode.to_owned(), mode);
                                }
                            });
                            ui.end_row();
                            ui.label(tr(lang, "Прокси", "Proxy"));
                            ui.add(
                                egui::TextEdit::singleline(&mut form.proxy)
                                    .desired_width(340.0)
                                    .font(egui::TextStyle::Monospace)
                                    .hint_text("http://127.0.0.1:port"),
                            );
                            ui.end_row();
                        });
                    if let Some(err) = &form.error {
                        ui.label(RichText::new(err).size(10.5).color(p.info));
                    }
                    ui.horizontal(|ui| {
                        if ui
                            .button(tr(lang, "Создать", "Create"))
                            .on_hover_text(tr(
                                lang,
                                "upsert_provider: ключи и модели применяются сразу",
                                "upsert_provider: models and keys apply immediately",
                            ))
                            .clicked()
                        {
                            save = true;
                        }
                        if ui.button(tr(lang, "Отмена", "Cancel")).clicked() {
                            keep = false;
                        }
                    });
                });
            if save {
                match form.action() {
                    Ok(action) => {
                        form.error = None;
                        pending = Some(action);
                        keep = true;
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
        let mut open_create = false;
        if self.snap.is_none() {
            self.empty_state(ui, lang);
            return;
        }
        {
            let snap = self.snap.as_ref().unwrap();
            let usage_reason = snap.unavailable_for("key_usage");
            let quota_reason = snap.unavailable_for("quota_enforcement");
            let usage_available = usage_reason.is_none();
            open_create = headline_action(
                ui,
                &p,
                tr(lang, "Ключи", "Keys"),
                tr(
                    lang,
                    "виртуальные ключи, квоты и расход",
                    "virtual keys, quotas and usage",
                ),
                self.mode(),
                lang,
                tr(lang, "Новый ключ", "New key"),
                tr(
                    lang,
                    "выдать виртуальный ключ с квотой",
                    "issue a virtual key with a quota",
                ),
            );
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
            card(ui, &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Виртуальные ключи", "Virtual keys"),
                    tr(lang, "суточные квоты ключа", "per-day key quotas"),
                );
                ScrollArea::horizontal()
                    .id_salt("keys-scroll")
                    .auto_shrink([false, true])
                    .show(ui, |ui| {
                        egui::Grid::new("keys-grid")
                            .num_columns(7)
                            .spacing([6.0, 6.0])
                            .striped(true)
                            .show(ui, |ui| {
                                keys_head(ui, &p, lang);
                                for key in &snap.keys {
                                    key_cell(ui, KEY_COL_NAME, |ui| {
                                        ui.add(
                                            Label::new(
                                                RichText::new(truncate_text(&key.name, 18))
                                                    .size(12.0)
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
                                                &truncate_text(&key.masked, 20),
                                                11.0,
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
                                                RichText::new(truncate_text(&models, 30))
                                                    .size(11.0)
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
                                                    .size(11.0)
                                                    .monospace()
                                                    .color(p.text),
                                                );
                                                if key.quota_tokens > 0 {
                                                    bar(ui, &p, key.token_frac(), p.accent, 126.0);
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
                                                    .size(11.0)
                                                    .monospace()
                                                    .color(p.text),
                                                );
                                                if key.quota_reqs > 0 {
                                                    bar(ui, &p, key.req_frac(), p.accent, 112.0);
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
                                            ui.label(RichText::new("—").size(11.0).color(p.faint));
                                        } else {
                                            if ui
                                                .button(
                                                    RichText::new(
                                                        if self.revoke_armed.as_deref()
                                                            == Some(key.name.as_str())
                                                        {
                                                            tr(lang, "Точно?", "Confirm?")
                                                        } else {
                                                            tr(lang, "Отозвать", "Revoke")
                                                        },
                                                    )
                                                    .size(11.0),
                                                )
                                                .clicked()
                                            {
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
                                            if ui
                                                .button(
                                                    RichText::new(tr(lang, "Квота", "Quota"))
                                                        .size(11.0),
                                                )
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
            egui::Window::new(tr(lang, "Квота ключа", "Key quota"))
                .collapsible(false)
                .resizable(false)
                .show(ui.ctx(), |ui| {
                    ui.label(mono(&edit.name, 12.0, p.text));
                    egui::Grid::new("quota-edit-grid")
                        .num_columns(2)
                        .spacing([12.0, 6.0])
                        .show(ui, |ui| {
                            ui.label(tr(lang, "Токены", "Tokens"));
                            ui.add(egui::DragValue::new(&mut edit.tokens).range(0..=i64::MAX));
                            ui.end_row();
                            ui.label(tr(lang, "Запросы", "Requests"));
                            ui.add(egui::DragValue::new(&mut edit.reqs).range(0..=i64::MAX));
                            ui.end_row();
                        });
                    if let Some(reason) = &quota_reason {
                        ui.label(
                            RichText::new(truncate_text(reason, 120))
                                .size(10.5)
                                .color(p.warn),
                        );
                    }
                    ui.horizontal(|ui| {
                        let can_apply = quota_reason.is_none();
                        if ui
                            .add_enabled(can_apply, Button::new(tr(lang, "Применить", "Apply")))
                            .clicked()
                        {
                            apply_quota = true;
                            keep_editor = false;
                        }
                        if ui.button(tr(lang, "Отмена", "Cancel")).clicked() {
                            keep_editor = false;
                        }
                    });
                });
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
        if open_create && self.key_create.is_none() {
            self.key_create = Some(KeyCreate {
                name: String::new(),
                models: String::new(),
                tokens_per_day: 0,
                requests_per_day: 0,
                no_log: false,
            });
        }
        let mut apply_create = false;
        let mut keep_create = true;
        if let Some(mut edit) = self.key_create.take() {
            egui::Window::new(tr(lang, "Новый виртуальный ключ", "New virtual key"))
                .collapsible(false)
                .resizable(false)
                .show(ui.ctx(), |ui| {
                    egui::Grid::new("key-create-grid")
                        .num_columns(2)
                        .spacing([12.0, 6.0])
                        .show(ui, |ui| {
                            ui.label(tr(lang, "Имя", "Name"));
                            ui.add(
                                egui::TextEdit::singleline(&mut edit.name)
                                    .desired_width(260.0)
                                    .hint_text("client-a"),
                            );
                            ui.end_row();
                            ui.label(tr(lang, "Модели", "Models"));
                            ui.add(
                                egui::TextEdit::singleline(&mut edit.models)
                                    .desired_width(260.0)
                                    .hint_text(tr(
                                        lang,
                                        "пусто = все, через запятую",
                                        "empty = all, comma separated",
                                    )),
                            );
                            ui.end_row();
                            ui.label(tr(lang, "Токены/день", "Tokens/day"));
                            ui.add(
                                egui::DragValue::new(&mut edit.tokens_per_day).range(0..=i64::MAX),
                            );
                            ui.end_row();
                            ui.label(tr(lang, "Запросы/день", "Requests/day"));
                            ui.add(
                                egui::DragValue::new(&mut edit.requests_per_day)
                                    .range(0..=i64::MAX),
                            );
                            ui.end_row();
                            ui.label(tr(lang, "Не логировать", "No log"));
                            ui.checkbox(&mut edit.no_log, "");
                            ui.end_row();
                        });
                    ui.horizontal(|ui| {
                        if ui
                            .add_enabled(
                                !edit.name.trim().is_empty(),
                                Button::new(tr(lang, "Создать", "Create")),
                            )
                            .clicked()
                        {
                            apply_create = true;
                            keep_create = false;
                        }
                        if ui.button(tr(lang, "Отмена", "Cancel")).clicked() {
                            keep_create = false;
                        }
                    });
                });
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
            egui::Window::new(tr(lang, "Секрет ключа", "Key secret"))
                .collapsible(false)
                .resizable(false)
                .open(&mut open)
                .show(ui.ctx(), |ui| {
                    ui.label(tr(
                        lang,
                        "Скопируйте сейчас — в базе хранится только хеш.",
                        "Copy it now — only the hash is stored.",
                    ));
                    let mut shown = secret.clone();
                    ui.add(
                        egui::TextEdit::singleline(&mut shown)
                            .desired_width(420.0)
                            .font(egui::TextStyle::Monospace),
                    );
                    ui.horizontal(|ui| {
                        if ui.button(tr(lang, "Копировать", "Copy")).clicked() {
                            ui.ctx().copy_text(secret.clone());
                        }
                        if !key_id.is_empty() {
                            ui.label(mono(&key_id, 11.0, p.faint));
                        }
                    });
                });
            if !open {
                self.created_secret = None;
            }
        }
        if let Some(action) = pending {
            self.dispatch_action(action);
        }
    }

    fn pool(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let lang = self.prefs.lang;
        let mut pending: Option<UiAction> = None;
        if self.snap.is_none() {
            self.empty_state(ui, lang);
            return;
        }
        {
            let snap = self.snap.as_ref().unwrap();
            let pool = &snap.pool;
            let pool_reason = snap.unavailable_for("pool");
            headline(
                ui,
                &p,
                tr(lang, "Пул / Egress", "Pool / Egress"),
                tr(
                    lang,
                    "линии, /64-группы и ротация",
                    "lanes, /64 groups and rotation",
                ),
                self.mode(),
                lang,
            );
            if let Some(reason) = pool_reason {
                ui.add_space(6.0);
                ui.label(
                    RichText::new(truncate_text(reason, 180))
                        .size(11.0)
                        .color(p.warn),
                );
                if self
                    .pool
                    .snap
                    .as_ref()
                    .and_then(|snapshot| snapshot.pool.as_ref())
                    .is_some()
                {
                    ui.label(
                        RichText::new(tr(
                            lang,
                            "Пул обслуживает wrouter: линии, ротация и redraw — на вкладке «Сеть».",
                            "wrouter serves the pool: lanes, rotation and redraw live in Network.",
                        ))
                        .size(10.5)
                        .color(p.faint),
                    );
                }
            }
            ui.add_space(8.0);
            let available = pool_reason.is_none();
            let up_value = if available {
                format!("{}/{}", pool.up, pool.total)
            } else {
                "n/a".to_owned()
            };
            let group_value = if available {
                pool.unique_groups.to_string()
            } else {
                "n/a".to_owned()
            };
            let rotate_value = if available {
                compact_int(pool.rotate_total)
            } else {
                "n/a".to_owned()
            };
            let fail_value = if available {
                compact_int(pool.acquire_fail)
            } else {
                "n/a".to_owned()
            };
            let fail_sub = if available {
                format!(
                    "{} {}",
                    compact_int(pool.acquire_ok),
                    tr(lang, "успешно", "ok")
                )
            } else {
                pool_reason
                    .map(|r| truncate_text(r, 62))
                    .unwrap_or_default()
            };
            ui.columns(4, |cols| {
                kpi(
                    &mut cols[0],
                    &p,
                    tr(lang, "Линии", "Lanes"),
                    &up_value,
                    tr(lang, "линий доступно в пуле", "lanes available in the pool"),
                    if !available {
                        p.faint
                    } else if pool.up == pool.total {
                        p.ok
                    } else {
                        p.warn
                    },
                );
                kpi(
                    &mut cols[1],
                    &p,
                    tr(lang, "Уникальные /64", "Unique /64"),
                    &group_value,
                    tr(lang, "группы egress", "egress groups"),
                    if available { p.text } else { p.faint },
                );
                kpi(
                    &mut cols[2],
                    &p,
                    tr(lang, "Ротации", "Rotations"),
                    &rotate_value,
                    tr(lang, "с запуска", "since start"),
                    if available { p.text } else { p.faint },
                );
                kpi(
                    &mut cols[3],
                    &p,
                    tr(lang, "Отказы acquire", "Acquire failures"),
                    &fail_value,
                    &fail_sub,
                    if !available {
                        p.faint
                    } else if pool.acquire_fail == 0 {
                        p.ok
                    } else {
                        p.err
                    },
                );
            });
            ui.add_space(8.0);
            card(ui, &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Доступность", "Availability"),
                    tr(
                        lang,
                        "90 минут · количество линий",
                        "last 90 minutes · lane count",
                    ),
                );
                if !available && pool.total == 0 {
                    ui.label(
                        RichText::new(truncate_text(pool_reason.unwrap_or(""), 180))
                            .size(11.0)
                            .color(p.warn),
                    );
                    ui.label(
                        RichText::new(tr(
                            lang,
                            "Счётчики пула не выдаются за реальные.",
                            "Pool counters are not presented as real.",
                        ))
                        .size(10.5)
                        .color(p.faint),
                    );
                } else {
                    let (left, right) = (tr(lang, "−90 мин", "−90 min"), tr(lang, "сейчас", "now"));
                    mini_chart(
                        ui,
                        &p,
                        &self.spark.pool_up,
                        p.ok,
                        64.0,
                        Some((left, right)),
                        // Scale lanes against the pool's own total: a
                        // per-max scale pinned 8/12 to the top and labelled
                        // the middle tick 4.5 as "4".
                        Some(pool.total.max(1) as f32),
                        true,
                    );
                }
            });
            ui.add_space(8.0);
            ui.horizontal(|ui| {
                let rotate = ui.add_enabled(
                    available,
                    Button::new(
                        RichText::new(tr(lang, "Ротировать пул", "Rotate pool")).color(p.bg),
                    )
                    .fill(p.accent)
                    .stroke(Stroke::NONE),
                );
                if rotate.clicked() {
                    pending = Some(UiAction::RotatePool);
                }
                let redraw = ui.add_enabled(
                    available,
                    Button::new(tr(lang, "Перерисовать egress", "Redraw egress")),
                );
                if redraw.clicked() {
                    pending = Some(UiAction::RedrawPool);
                }
                if let Some(reason) = pool_reason {
                    rotate.on_hover_text(reason);
                    redraw.on_hover_text(reason);
                }
                ui.label(
                    RichText::new(if available {
                        tr(
                            lang,
                            "действие выполняется на живом пуле",
                            "action is sent to the live pool",
                        )
                    } else {
                        tr(
                            lang,
                            "сервер сообщает, что пул недоступен",
                            "server reports the pool as unavailable",
                        )
                    })
                    .size(10.5)
                    .color(p.faint),
                );
            });
            ui.add_space(8.0);
            card(ui, &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Линии", "Lanes"),
                    &format!(
                        "{} {} · {} {} · {}",
                        pool.lanes.len(),
                        tr(lang, "записей", "records"),
                        pool.lanes.iter().filter(|lane| lane.up()).count(),
                        tr(lang, "ок", "up"),
                        tr(lang, "прокрутка", "scroll")
                    ),
                );
                if pool.lanes.is_empty() {
                    ui.label(
                        RichText::new(if let Some(reason) = pool_reason {
                            truncate_text(reason, 180)
                        } else {
                            tr(lang, "линии не сообщены", "no lanes were reported").to_owned()
                        })
                        .size(11.0)
                        .color(p.warn),
                    );
                } else {
                    let gap = 8.0;
                    let fixed = 58.0 + 108.0 + 160.0 + 158.0 + 78.0 + 54.0 + 92.0;
                    let err_w = (ui.available_width() - 12.0 - fixed - gap * 7.0).max(96.0);
                    let widths = [58.0, 108.0, 160.0, 158.0, 78.0, 54.0, 92.0, err_w];
                    ScrollArea::vertical()
                        .id_salt("pool-lanes-scroll")
                        .max_height(230.0)
                        .auto_shrink([false, false])
                        .scroll_bar_visibility(
                            egui::scroll_area::ScrollBarVisibility::AlwaysVisible,
                        )
                        .show(ui, |ui| {
                            egui::Grid::new("lanes-grid")
                                .num_columns(8)
                                .spacing([gap, 4.0])
                                .striped(true)
                                .show(ui, |ui| {
                                    let headers = [
                                        tr(lang, "Линия", "Lane"),
                                        tr(lang, "Прокси", "Proxy"),
                                        tr(lang, "Выход", "Exit IP"),
                                        "/64",
                                        tr(lang, "Статус", "State"),
                                        tr(lang, "Балл", "Score"),
                                        tr(lang, "Последний OK", "Last OK"),
                                        tr(lang, "Ошибка", "Error"),
                                    ];
                                    for (i, label) in headers.iter().enumerate() {
                                        table_cell_text(
                                            ui,
                                            widths[i],
                                            i == 5 || i == 6,
                                            label,
                                            10.0,
                                            p.faint,
                                        );
                                    }
                                    ui.end_row();
                                    for lane in &pool.lanes {
                                        table_cell_text(
                                            ui, widths[0], false, &lane.id, 11.0, p.text,
                                        );
                                        table_cell_text(
                                            ui,
                                            widths[1],
                                            false,
                                            &lane.proxy,
                                            10.5,
                                            p.dim,
                                        );
                                        let ip = if lane.public_ip.is_empty() {
                                            "—"
                                        } else {
                                            &lane.public_ip
                                        };
                                        table_cell_text(ui, widths[2], false, ip, 10.5, p.text);
                                        table_cell_text(
                                            ui,
                                            widths[3],
                                            false,
                                            &lane.group64,
                                            10.5,
                                            p.dim,
                                        );
                                        table_cell(ui, widths[4], false, |ui| {
                                            lane_state_chip(ui, &p, lang, lane.state);
                                        });
                                        table_cell_text(
                                            ui,
                                            widths[5],
                                            true,
                                            &format!("{:.2}", lane.score),
                                            11.0,
                                            if lane.score >= 0.8 { p.ok } else { p.warn },
                                        );
                                        let last = lane
                                            .last_ok_ms
                                            .map(|ts| {
                                                format_age_lang(snap.generated_at_ms, ts, lang)
                                            })
                                            .unwrap_or_else(|| "—".to_owned());
                                        table_cell_text(ui, widths[6], true, &last, 10.5, p.dim);
                                        let err = if lane.last_error.is_empty() {
                                            "—"
                                        } else {
                                            &lane.last_error
                                        };
                                        table_cell_text(
                                            ui,
                                            widths[7],
                                            false,
                                            err,
                                            10.5,
                                            if lane.last_error.is_empty() {
                                                p.faint
                                            } else {
                                                p.err
                                            },
                                        );
                                        ui.end_row();
                                    }
                                });
                        });
                }
            });
            ui.add_space(8.0);
            card(ui, &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Провайдерский egress", "Provider egress"),
                    tr(lang, "источник трафика", "traffic source"),
                );
                egui::Grid::new("provider-egress")
                    .num_columns(4)
                    .spacing([16.0, 6.0])
                    .striped(true)
                    .show(ui, |ui| {
                        table_head(
                            ui,
                            &p,
                            &[
                                tr(lang, "Провайдер", "Provider"),
                                tr(lang, "Egress", "Egress"),
                                tr(lang, "Состояние", "State"),
                                tr(lang, "Модели", "Models"),
                            ],
                        );
                        for provider in &snap.providers {
                            ui.label(
                                RichText::new(&provider.name)
                                    .size(11.5)
                                    .strong()
                                    .color(p.text),
                            );
                            ui.label(mono(&provider.egress, 10.5, p.dim));
                            provider_state_chip(ui, &p, lang, provider.state);
                            ui.label(
                                RichText::new(provider.models.len().to_string())
                                    .size(11.0)
                                    .monospace()
                                    .color(p.dim),
                            );
                            ui.end_row();
                        }
                    });
            });
        }
        if let Some(action) = pending {
            self.dispatch_action(action);
        }
    }

    /// Bypass panel: manual emergency enumeration. It never starts on its
    /// own; Run is disabled with a visible reason until catalog/model exist.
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
                tr(lang, "Bypass (proxy pool)", "Bypass (proxy pool)"),
                tr(
                    lang,
                    "ручной перебор идентичностей; ничего не запускается само",
                    "manual identity enumeration; never starts on its own",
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

    fn network(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let lang = self.prefs.lang;
        let mut pending: Option<PoolAction> = None;
        let mut refresh = false;
        let mut ui_actions: Vec<UiAction> = Vec::new();

        headline(
            ui,
            &p,
            tr(lang, "Сеть", "Network"),
            tr(
                lang,
                "wrouter напрямую: аккаунты, серверы и пул",
                "wrouter directly: accounts, servers and pool",
            ),
            self.mode(),
            lang,
        );
        let bypass_open = self.bypass.open;
        if bypass_open {
            self.bypass_panel(ui, &mut ui_actions);
        }
        let pool = &mut self.pool;
        ui.add_space(4.0);
        let mut bypass_clicked = false;
        let mode = pool.mode();
        let endpoint = pool.endpoint();
        let token_configured = pool.token_configured();
        ui.horizontal(|ui| {
            // The connection state lives in the status card below; repeating
            // its badge here made the page read as two headers.
            if !endpoint.is_empty() {
                ui.label(mono(&format!("wrouter {endpoint}"), 10.5, p.faint));
            }
            ui.label(
                RichText::new(format!(
                    "{} {} {}",
                    tr(lang, "обновлено", "updated"),
                    pool.last_refresh.elapsed().as_secs(),
                    tr(lang, "с", "s")
                ))
                .size(10.5)
                .color(p.faint),
            );
            if mode == ApiMode::Live {
                ui.label(
                    RichText::new(if token_configured {
                        tr(lang, "токен задан", "token configured")
                    } else {
                        tr(lang, "токен не задан", "token missing")
                    })
                    .size(10.5)
                    .color(if token_configured { p.dim } else { p.err }),
                );
            }
            if let Some(busy) = pool.busy {
                ui.spinner();
                ui.label(RichText::new(busy).size(10.5).color(p.dim));
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                if ui
                    .button(RichText::new(tr(lang, "Обход", "Bypass")).size(10.5))
                    .on_hover_text(tr(
                        lang,
                        "ручной перебор идентичностей, ничего не запускается само",
                        "manual identity sweep, nothing runs on its own",
                    ))
                    .clicked()
                {
                    bypass_clicked = true;
                }
                if ui
                    .button(RichText::new(tr(lang, "Обновить", "Refresh")).size(11.0))
                    .clicked()
                {
                    refresh = true;
                }
            });
        });
        if bypass_clicked {
            self.bypass.open = !bypass_open;
        }
        if let Some(status) = &pool.action_status {
            ui.add_space(2.0);
            ui.label(RichText::new(&status.text).size(10.5).color(if status.ok {
                p.ok
            } else {
                p.err
            }));
        }
        if let Some(err) = &pool.error {
            ui.add_space(4.0);
            card(ui, &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Ошибка wrouter", "wrouter error"),
                    tr(lang, "запрос не выполнен", "request failed"),
                );
                ui.label(
                    RichText::new(truncate_text(err, 320))
                        .size(11.0)
                        .monospace()
                        .color(p.err),
                );
                ui.add_space(6.0);
                if ui.button(tr(lang, "Повторить", "Retry")).clicked() {
                    refresh = true;
                }
            });
        }
        if pool.snap.is_none() {
            ui.add_space(8.0);
            card(ui, &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Нет ответа от wrouter", "No answer from wrouter"),
                    tr(lang, "честное состояние", "honest state"),
                );
                ui.label(
                    RichText::new(tr(
                        lang,
                        "Панель не подставляет нули: разделы появятся после первого успешного GET.",
                        "The panel does not substitute zeros: sections appear after the first successful GET.",
                    ))
                    .size(11.0)
                    .color(p.dim),
                );
                if !pool.conn_detail.is_empty() {
                    ui.add_space(4.0);
                    ui.label(
                        RichText::new(truncate_text(&pool.conn_detail, 320))
                            .size(10.5)
                            .monospace()
                            .color(p.err),
                    );
                }
                ui.add_space(6.0);
                if ui.button(tr(lang, "Повторить", "Retry")).clicked() {
                    refresh = true;
                }
            });
            if refresh {
                self.refresh_pool();
            }
            for action in ui_actions.drain(..) {
                self.dispatch_action(action);
            }
            return;
        }

        let snapshot = pool.snap.as_ref().unwrap();
        let errors = snapshot.section_errors();
        if !errors.is_empty() {
            ui.add_space(8.0);
            if pool_errors_banner(ui, &p, lang, &errors) {
                refresh = true;
            }
        }

        let accounts_value = if snapshot.accounts_error.is_some() {
            "n/a".to_owned()
        } else {
            snapshot.accounts.len().to_string()
        };
        let accounts_sub = match &snapshot.accounts_error {
            Some(err) => truncate_text(&err.render(), 58),
            None => format!(
                "{}: {}",
                tr(lang, "активный", "active"),
                if snapshot.active_account.is_empty() {
                    "—".to_owned()
                } else {
                    truncate_text(&snapshot.active_account, 28)
                }
            ),
        };
        let servers_value = if snapshot.servers_error.is_some() {
            "n/a".to_owned()
        } else {
            snapshot.servers.len().to_string()
        };
        let servers_sub = match &snapshot.servers_error {
            Some(err) => truncate_text(&err.render(), 58),
            None => {
                let count = snapshot.servers.iter().filter(|s| s.up()).count();
                match lang {
                    Lang::Ru => format!("{}: {}", tr(lang, "поднято", "up"), count),
                    Lang::En => format!("{} up", count),
                }
            }
        };
        let (pool_value, pool_sub) = match (&snapshot.pool_error, &snapshot.pool) {
            (Some(err), _) => ("n/a".to_owned(), truncate_text(&err.render(), 58)),
            (None, Some(pool_view)) => (
                format!("{}/{}", pool_view.up(), pool_view.size),
                if pool_view.state.is_empty() {
                    tr(lang, "состояние не сообщено", "state not reported").to_owned()
                } else {
                    match pool_view.state.as_str() {
                        "ready" => tr(lang, "готов", "ready").to_owned(),
                        "starting" => tr(lang, "запускается", "starting").to_owned(),
                        "stopped" => tr(lang, "остановлен", "stopped").to_owned(),
                        other => other.to_owned(),
                    }
                },
            ),
            (None, None) => (
                "n/a".to_owned(),
                tr(lang, "пул не сообщён", "pool not reported").to_owned(),
            ),
        };
        let epoch_value = match &snapshot.pool {
            Some(pool_view) => pool_view
                .epoch
                .map(|epoch| epoch.to_string())
                .unwrap_or_else(|| "—".to_owned()),
            None => "n/a".to_owned(),
        };
        let epoch_sub = snapshot
            .status
            .as_ref()
            .map(|status| {
                let mode = match status.rotate_mode.as_str() {
                    "manual" => tr(lang, "вручную", "manual"),
                    "auto" => tr(lang, "авто", "auto"),
                    "interval" => tr(lang, "по интервалу", "interval"),
                    "" => "?",
                    other => other,
                };
                format!("{} · шаг {} с", mode, status.rotate_interval_s)
            })
            .unwrap_or_else(|| {
                tr(lang, "режим ротации неизвестен", "rotate mode unknown").to_owned()
            });
        ui.add_space(8.0);
        ui.columns(4, |cols| {
            kpi(
                &mut cols[0],
                &p,
                tr(lang, "Аккаунты", "Accounts"),
                &accounts_value,
                &accounts_sub,
                if snapshot.accounts_error.is_some() {
                    p.faint
                } else {
                    p.text
                },
            );
            kpi(
                &mut cols[1],
                &p,
                tr(lang, "Серверы", "Servers"),
                &servers_value,
                &servers_sub,
                if snapshot.servers_error.is_some() {
                    p.faint
                } else {
                    p.text
                },
            );
            kpi(
                &mut cols[2],
                &p,
                tr(lang, "Пул", "Pool"),
                &pool_value,
                &pool_sub,
                // Four neutral numerals; health lives in the sub-caption and
                // the pool card below, never in a rainbow of KPI colours.
                if snapshot.pool_error.is_some() {
                    p.faint
                } else {
                    p.text
                },
            );
            kpi(
                &mut cols[3],
                &p,
                tr(lang, "Эпоха", "Epoch"),
                &epoch_value,
                &epoch_sub,
                if snapshot.pool.is_some() {
                    p.text
                } else {
                    p.faint
                },
            );
        });

        if let Some(status) = snapshot.status.as_ref() {
            ui.add_space(8.0);
            card(ui, &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Статус wrouter", "wrouter status"),
                    tr(lang, "GET /api/v1/status", "GET /api/v1/status"),
                );
                ui.horizontal_wrapped(|ui| {
                    badge(
                        ui,
                        &p,
                        if status.connected {
                            tr(lang, "ПОДКЛЮЧЁН", "CONNECTED")
                        } else {
                            tr(lang, "ОТКЛЮЧЁН", "DISCONNECTED")
                        },
                        if status.connected { p.ok } else { p.warn },
                    );
                    ui.label(
                        RichText::new(format!(
                            "{}: {}",
                            tr(lang, "публичный IP", "public IP"),
                            if status.public_ip.is_empty() {
                                "—"
                            } else {
                                &status.public_ip
                            }
                        ))
                        .size(11.0)
                        .monospace()
                        .color(p.text),
                    );
                    if !status.public_ip.is_empty()
                        && ui
                            .small_button(tr(lang, "Копировать", "Copy"))
                            .on_hover_text(tr(
                                lang,
                                "скопировать публичный IP в буфер",
                                "copy the public IP to the clipboard",
                            ))
                            .clicked()
                    {
                        self.pending_clipboard = Some(status.public_ip.clone());
                    }
                    if status.connecting {
                        badge(
                            ui,
                            &p,
                            &format!(
                                "{}: {}",
                                tr(lang, "ПОДКЛЮЧЕНИЕ", "CONNECTING"),
                                if status.connect_step.is_empty() {
                                    "…"
                                } else {
                                    &status.connect_step
                                }
                            ),
                            p.info,
                        );
                    }
                    ui.label(
                        RichText::new(format!(
                            "{}: {}",
                            tr(lang, "сервер", "server"),
                            if status.server.is_empty() {
                                "—"
                            } else {
                                &status.server
                            }
                        ))
                        .size(11.0)
                        .monospace()
                        .color(p.dim),
                    );
                    if !status.colo.is_empty() {
                        badge(ui, &p, &status.colo, p.info);
                    }
                    if status.tun_up {
                        badge(ui, &p, tr(lang, "TUN ВКЛ", "TUN UP"), p.ok);
                    } else if status.mode == "vpn" {
                        ui.label(
                            RichText::new(tr(lang, "TUN не поднят", "TUN is down"))
                                .size(10.5)
                                .color(p.warn),
                        );
                    }
                    ui.label(
                        RichText::new(if status.version.is_empty() {
                            "version ?".to_owned()
                        } else {
                            status.version.clone()
                        })
                        .size(10.5)
                        .color(p.faint),
                    );
                    if !status.last_error.is_empty() {
                        ui.label(
                            RichText::new(truncate_text(&status.last_error, 140))
                                .size(10.5)
                                .color(p.err),
                        );
                    }
                });
                ui.add_space(6.0);
                ui.horizontal_wrapped(|ui| {
                    ui.label(tr(lang, "Режим WARP", "WARP mode"));
                    let mut chosen_mode: Option<&'static str> = None;
                    egui::Frame::new()
                        .fill(p.bg)
                        .stroke(Stroke::new(1.0, p.stroke))
                        .corner_radius(CORNER_SM)
                        .inner_margin(Margin::same(2))
                        .show(ui, |ui| {
                            ui.spacing_mut().item_spacing.x = 2.0;
                            for (mode_name, mode_text) in
                                [("proxy", tr(lang, "прокси", "proxy")), ("vpn", "VPN")]
                            {
                                let selected = pool.warp_mode == mode_name;
                                let segment = Button::new(
                                    RichText::new(mode_text)
                                        .size(10.5)
                                        .monospace()
                                        .color(p.text),
                                )
                                .fill(if selected {
                                    p.accent.gamma_multiply(0.16)
                                } else {
                                    Color32::TRANSPARENT
                                })
                                .stroke(if selected {
                                    Stroke::new(1.0, p.accent.gamma_multiply(0.55))
                                } else {
                                    Stroke::NONE
                                })
                                .corner_radius(CORNER_SM)
                                .min_size(egui::vec2(68.0, 22.0));
                                if ui
                                    .add(segment)
                                    .on_hover_text(if mode_name == "vpn" {
                                        tr(
                                            lang,
                                            "VPN/TUN может вернуть 501, если демон собран без него",
                                            "VPN/TUN may return 501 when the daemon lacks it",
                                        )
                                    } else {
                                        tr(lang, "SOCKS/HTTP прокси", "SOCKS/HTTP proxy")
                                    })
                                    .clicked()
                                {
                                    chosen_mode = Some(mode_name);
                                }
                            }
                        });
                    if let Some(mode_name) = chosen_mode {
                        pool.warp_mode = mode_name.to_owned();
                        pool.warp_mode_touched = true;
                    }
                    if ui
                        .button(tr(lang, "Применить режим", "Apply mode"))
                        .clicked()
                    {
                        pending = Some(PoolAction::SetMode {
                            mode: pool.warp_mode.clone(),
                        });
                    }
                    ui.separator();
                    if ui
                        .button(tr(lang, "Сменить IP", "Swap IP"))
                        .on_hover_text(tr(
                            lang,
                            "swap_ip: переподключить WARP на новый выход",
                            "swap_ip: reconnect WARP to a new exit",
                        ))
                        .clicked()
                    {
                        pending = Some(PoolAction::SwapIp);
                    }
                    if ui
                        .button(tr(lang, "Глубокий скан", "Deep scan"))
                        .on_hover_text(tr(
                            lang,
                            "deep_scan_servers: расширенный перебор endpoint'ов",
                            "deep_scan_servers: wider endpoint scan",
                        ))
                        .clicked()
                    {
                        pending = Some(PoolAction::DeepScanServers {
                            timeout_ms: pool.scan_timeout_ms,
                            ipv4: pool.scan_ipv4,
                        });
                    }
                });
            });
        }

        ui.add_space(8.0);
        card(ui, &p, |ui| {
            section(
                ui,
                &p,
                tr(lang, "Аккаунты", "Accounts"),
                "GET /api/v1/accounts",
            );
            if let Some(err) = &snapshot.accounts_error {
                pool_error_line(ui, &p, lang, err);
            } else {
                ui.horizontal_wrapped(|ui| {
                    let create_label = ui.label(
                        RichText::new(tr(lang, "Создать", "Create"))
                            .size(11.0)
                            .color(p.dim),
                    );
                    ui.add(
                        egui::DragValue::new(&mut pool.create_count)
                            .range(1..=100)
                            .speed(1.0),
                    )
                    .labelled_by(create_label.id);
                    let delay_label = ui.label(
                        RichText::new(tr(lang, "задержка, с", "delay, s"))
                            .size(10.5)
                            .color(p.faint),
                    );
                    ui.add(
                        egui::DragValue::new(&mut pool.create_delay_s)
                            .range(0..=3_600)
                            .speed(1.0),
                    )
                    .labelled_by(delay_label.id);
                    if ui
                        .button(tr(lang, "Создать аккаунт", "Create account"))
                        .clicked()
                    {
                        pending = Some(PoolAction::CreateAccounts {
                            count: pool.create_count,
                            delay_s: pool.create_delay_s,
                        });
                    }
                });
                ui.add_space(4.0);
                ui.horizontal_wrapped(|ui| {
                    // Creation and rotation are independent operations; a
                    // divider inside one wrapped row read as a single dense
                    // form and hid which button belonged to which settings.
                    let rotation_label = ui.label(
                        RichText::new(tr(lang, "Ротация", "Rotation"))
                            .size(11.0)
                            .color(p.dim),
                    );
                    let mut rotate_changed = false;
                    let rotate_combo = egui::ComboBox::from_id_salt("pool-rotate-mode")
                        .selected_text(match pool.rotate_mode.as_str() {
                            "roundrobin" => tr(lang, "по кругу", "roundrobin"),
                            _ => tr(lang, "вручную", "manual"),
                        })
                        .show_ui(ui, |ui| {
                            rotate_changed |= ui
                                .selectable_value(
                                    &mut pool.rotate_mode,
                                    "manual".to_owned(),
                                    tr(lang, "вручную", "manual"),
                                )
                                .clicked();
                            rotate_changed |= ui
                                .selectable_value(
                                    &mut pool.rotate_mode,
                                    "roundrobin".to_owned(),
                                    tr(lang, "по кругу", "roundrobin"),
                                )
                                .clicked();
                        });
                    rotate_combo.response.labelled_by(rotation_label.id);
                    if rotate_changed {
                        pool.rotate_touched = true;
                    }
                    let interval_label = ui.label(
                        RichText::new(tr(lang, "интервал, с", "interval, s"))
                            .size(10.5)
                            .color(p.faint),
                    );
                    if ui
                        .add(
                            egui::DragValue::new(&mut pool.rotate_interval_s)
                                .range(0..=86_400)
                                .speed(1.0),
                        )
                        .labelled_by(interval_label.id)
                        .changed()
                    {
                        pool.rotate_touched = true;
                    }
                    if ui
                        .button(tr(lang, "Ротировать аккаунты", "Rotate accounts"))
                        .clicked()
                    {
                        pending = Some(PoolAction::RotateAccounts {
                            mode: pool.rotate_mode.clone(),
                            interval_s: pool.rotate_interval_s,
                        });
                    }
                });
                ui.add_space(6.0);
                if snapshot.accounts_error.is_some() {
                    // The error line above already says why the list is
                    // missing; never claim "no accounts" for an unknown list.
                } else if snapshot.accounts.is_empty() {
                    ui.label(
                        RichText::new(tr(lang, "аккаунтов нет", "no accounts"))
                            .size(11.0)
                            .color(p.warn),
                    );
                } else {
                    // `both()` forced a bright horizontal bar even though the
                    // six real columns fit at 1280; the bar also left 200 px
                    // of dead zebra-free space. A filler cell stretches the
                    // striping and the vertical-only bar appears only when the
                    // account list is actually taller than 120 px.
                    let fill_w = (ui.available_width() - 780.0).max(0.0);
                    ScrollArea::vertical()
                        .id_salt("pool-accounts-scroll")
                        .max_height(120.0)
                        .auto_shrink([false, true])
                        .show(ui, |ui| {
                            egui::Grid::new("pool-accounts-grid")
                                .num_columns(7)
                                .spacing([12.0, 6.0])
                                .striped(true)
                                .show(ui, |ui| {
                                    for label in [
                                        "ID",
                                        tr(lang, "Виртуальный IP", "Virtual IP"),
                                        tr(lang, "Здоровье", "Healthy"),
                                        tr(lang, "Активный", "Active"),
                                        tr(lang, "Создан", "Created"),
                                    ] {
                                        ui.label(
                                            RichText::new(label).size(10.0).color(p.faint).strong(),
                                        );
                                    }
                                    ui.allocate_exact_size(egui::vec2(fill_w, 1.0), Sense::hover());
                                    ui.label(
                                        RichText::new(tr(lang, "Действия", "Actions"))
                                            .size(10.0)
                                            .color(p.faint)
                                            .strong(),
                                    );
                                    ui.end_row();
                                    for account in &snapshot.accounts {
                                        ui.label(mono(&account.id, 10.5, p.text));
                                        ui.label(mono(
                                            if account.virtual_ip.is_empty() {
                                                "—"
                                            } else {
                                                &account.virtual_ip
                                            },
                                            10.5,
                                            p.dim,
                                        ));
                                        account_health_chip(ui, &p, lang, account.healthy);
                                        if account.active {
                                            badge(ui, &p, tr(lang, "АКТИВЕН", "ACTIVE"), p.ok);
                                        } else {
                                            ui.label(RichText::new("—").size(10.5).color(p.faint));
                                        }
                                        ui.label(mono(
                                            &short_timestamp(&account.created_at),
                                            10.0,
                                            p.faint,
                                        ));
                                        ui.allocate_exact_size(
                                            egui::vec2(fill_w, 1.0),
                                            Sense::hover(),
                                        );
                                        ui.with_layout(
                                            Layout::right_to_left(Align::Center),
                                            |ui| {
                                                let armed = pool.armed_delete.as_deref()
                                                    == Some(account.id.as_str());
                                                let label = if armed {
                                                    tr(
                                                        lang,
                                                        "Удалить? ещё раз",
                                                        "Delete? click again",
                                                    )
                                                } else {
                                                    tr(lang, "Удалить", "Delete")
                                                };
                                                let delete =
                                                    Button::new(RichText::new(label).color(p.err))
                                                        .fill(if armed {
                                                            p.err.gamma_multiply(0.22)
                                                        } else {
                                                            p.err.gamma_multiply(0.06)
                                                        })
                                                        .stroke(Stroke::new(
                                                            1.0,
                                                            p.err.gamma_multiply(if armed {
                                                                0.8
                                                            } else {
                                                                0.35
                                                            }),
                                                        ));
                                                if ui.add(delete).clicked() {
                                                    if armed {
                                                        pending = Some(PoolAction::DeleteAccount {
                                                            id: account.id.clone(),
                                                        });
                                                        pool.armed_delete = None;
                                                    } else {
                                                        pool.armed_delete =
                                                            Some(account.id.clone());
                                                    }
                                                }
                                                if armed && ui.small_button("×").clicked() {
                                                    pool.armed_delete = None;
                                                }
                                                let set_active = ui.add_enabled(
                                                    !account.active,
                                                    Button::new(tr(
                                                        lang,
                                                        "Активировать",
                                                        "Activate",
                                                    )),
                                                );
                                                if set_active.clicked() {
                                                    pending = Some(PoolAction::SetActive {
                                                        id: account.id.clone(),
                                                    });
                                                }
                                            },
                                        );
                                        ui.end_row();
                                    }
                                });
                        });
                }
            }
        });

        ui.add_space(8.0);
        card(ui, &p, |ui| {
            section(
                ui,
                &p,
                tr(lang, "Серверы", "Servers"),
                "GET /api/v1/servers",
            );
            if let Some(err) = &snapshot.servers_error {
                pool_error_line(ui, &p, lang, err);
            } else {
                ui.horizontal(|ui| {
                    let timeout_label = ui.label(
                        RichText::new(tr(lang, "таймаут, мс", "timeout, ms"))
                            .size(10.5)
                            .color(p.faint),
                    );
                    ui.add(
                        egui::DragValue::new(&mut pool.scan_timeout_ms)
                            .range(200..=120_000)
                            .speed(100.0),
                    )
                    .labelled_by(timeout_label.id);
                    ui.checkbox(&mut pool.scan_ipv4, "IPv4");
                    if ui.button(tr(lang, "Скан", "Scan")).clicked() {
                        pending = Some(PoolAction::ScanServers {
                            timeout_ms: pool.scan_timeout_ms,
                            ipv4: pool.scan_ipv4,
                        });
                    }
                    if let Some(job) = snapshot.job.as_ref() {
                        let job_label = match job.state.as_str() {
                            "running" => tr(lang, "ИДЁТ", "RUNNING").to_owned(),
                            "done" => tr(lang, "ГОТОВО", "DONE").to_owned(),
                            "failed" | "error" => tr(lang, "ОШИБКА", "FAILED").to_owned(),
                            other => other.to_ascii_uppercase(),
                        };
                        badge(ui, &p, &job_label, job_color(&p, &job.state));
                        ui.label(
                            RichText::new(format!(
                                "{}% · {}",
                                job.progress.clamp(0, 100),
                                truncate_text(&job_message_label(lang, &job.message), 52)
                            ))
                            .size(10.5)
                            .color(p.dim),
                        );
                    }
                });
                ui.add_space(4.0);
                ui.horizontal(|ui| {
                    let server_label = ui.label(
                        RichText::new(tr(lang, "Сервер", "Server"))
                            .size(11.0)
                            .color(p.dim),
                    );
                    let connect_combo = egui::ComboBox::from_id_salt("pool-connect-server")
                        .width(250.0)
                        .selected_text(if pool.connect_server.is_empty() {
                            tr(lang, "авто", "auto")
                        } else {
                            &pool.connect_server
                        })
                        .show_ui(ui, |ui| {
                            for server in &snapshot.servers {
                                ui.selectable_value(
                                    &mut pool.connect_server,
                                    server.addr.clone(),
                                    format!("{} · {}", server.label(), server.state_label()),
                                );
                            }
                        });
                    connect_combo.response.labelled_by(server_label.id);
                    if ui.button(tr(lang, "Подключить", "Connect")).clicked() {
                        pending = Some(PoolAction::Connect {
                            server: if pool.connect_server.is_empty() {
                                None
                            } else {
                                Some(pool.connect_server.clone())
                            },
                        });
                    }
                    if ui.button(tr(lang, "Отключить", "Disconnect")).clicked() {
                        pending = Some(PoolAction::Disconnect);
                    }
                    // Same data plane, but through arouter's admin bridge; this
                    // is the only path when the panel has no direct wrouter
                    // token. Server is optional: empty lets wrouter pick.
                    let gateway_server = pool.connect_server.clone();
                    if ui
                        .button(tr(lang, "Шлюз", "Gateway"))
                        .on_hover_text(tr(
                            lang,
                            "proxy_connect через arouter /admin/proxy/connect",
                            "proxy_connect through arouter /admin/proxy/connect",
                        ))
                        .clicked()
                    {
                        ui_actions.push(UiAction::ProxyConnect {
                            server: gateway_server,
                        });
                    }
                    if ui.button(tr(lang, "Стоп", "Stop")).clicked() {
                        ui_actions.push(UiAction::ProxyDisconnect);
                    }
                });
                ui.add_space(6.0);
                if snapshot.servers.is_empty() {
                    ui.label(
                        RichText::new(tr(lang, "серверов нет", "no servers"))
                            .size(11.0)
                            .color(p.warn),
                    );
                } else {
                    // Vertical-only: the seven columns fit the 1004 px card,
                    // and a horizontal bar painted a white strip under a table
                    // that had no real overflow.
                    ScrollArea::vertical()
                        .id_salt("pool-servers-scroll")
                        .max_height(360.0)
                        .auto_shrink([false, true])
                        .show(ui, |ui| {
                            let widths = [220.0, 88.0, 50.0, 58.0, 78.0, 48.0, 104.0];
                            let fill_w = (ui.available_width() - 716.0).max(0.0);
                            egui::Grid::new("pool-servers-grid")
                                .num_columns(8)
                                .spacing([10.0, 4.0])
                                .striped(true)
                                .show(ui, |ui| {
                                    for (index, (width, label)) in widths.iter().zip([
                                        tr(lang, "Сервер", "Server"),
                                        tr(lang, "Статус", "Status"),
                                        "Colo",
                                        tr(lang, "Страна", "Country"),
                                        tr(lang, "Задержка", "Latency"),
                                        tr(lang, "Отказы", "Fails"),
                                        tr(lang, "Действия", "Actions"),
                                    ]).enumerate() {
                                        if index == 6 {
                                            ui.allocate_exact_size(
                                                egui::vec2(fill_w, 1.0),
                                                Sense::hover(),
                                            );
                                        }
                                        table_cell(ui, *width, index == 4 || index == 5, |ui| {
                                            if index == 6 {
                                                ui.vertical_centered(|ui| {
                                                    ui.label(
                                                        mono(label, 9.5, p.faint).strong(),
                                                    );
                                                });
                                            } else {
                                                ui.label(
                                                    mono(label, 9.5, p.faint).strong(),
                                                );
                                            }
                                        });
                                    }
                                    ui.end_row();
                                    let current = snapshot
                                        .status
                                        .as_ref()
                                        .map(|status| status.server.as_str())
                                        .unwrap_or("");
                                    for server in &snapshot.servers {
                                        table_cell(ui, widths[0], false, |ui| {
                                            ui.horizontal(|ui| {
                                                ui.spacing_mut().item_spacing.x = 5.0;
                                                ui.label(mono(
                                                    &truncate_text(server.label(), 16),
                                                    10.5,
                                                    p.text,
                                                ));
                                                ui.label(mono(
                                                    &truncate_text(&server.addr, 20),
                                                    8.8,
                                                    p.faint,
                                                ));
                                            });
                                        });
                                        table_cell(ui, widths[1], false, |ui| {
                                            endpoint_state_chip(ui, &p, server.state_label());
                                        });
                                        table_cell(ui, widths[2], false, |ui| {
                                            ui.label(mono(
                                                if server.colo.is_empty() {
                                                    "—"
                                                } else {
                                                    &server.colo
                                                },
                                                10.5,
                                                p.dim,
                                            ));
                                        });
                                        table_cell(ui, widths[3], false, |ui| {
                                            ui.label(mono(
                                                if server.country.is_empty() {
                                                    "—"
                                                } else {
                                                    &server.country
                                                },
                                                10.5,
                                                p.dim,
                                            ));
                                        });
                                        table_cell(ui, widths[4], true, |ui| {
                                            ui.label(mono(
                                                &if server.rtt_ms > 0 {
                                                    format!("{} ms", server.rtt_ms)
                                                } else {
                                                    "—".to_owned()
                                                },
                                                10.5,
                                                p.dim,
                                            ));
                                        });
                                        table_cell(ui, widths[5], true, |ui| {
                                            ui.label(mono(
                                                &server.fail_count.to_string(),
                                                10.5,
                                                if server.fail_count > 0 {
                                                    p.warn
                                                } else {
                                                    p.faint
                                                },
                                            ));
                                        });
                                        ui.allocate_exact_size(
                                            egui::vec2(fill_w, 1.0),
                                            Sense::hover(),
                                        );
                                        table_cell(ui, widths[6], false, |ui| {
                                            ui.vertical_centered(|ui| {
                                                if !current.is_empty() && current == server.addr {
                                                    badge(
                                                        ui,
                                                        &p,
                                                        tr(lang, "ТЕКУЩИЙ", "CURRENT"),
                                                        p.ok,
                                                    );
                                                } else if ui
                                                    .add(Button::new(tr(lang, "Выбрать", "Select")))
                                                    .on_hover_text(tr(
                                                        lang,
                                                        "PUT /api/v1/server: сделать endpoint выбранным",
                                                        "PUT /api/v1/server: pin this endpoint",
                                                    ))
                                                    .clicked()
                                                {
                                                    pool.connect_server = server.addr.clone();
                                                    pending = Some(PoolAction::SelectServer {
                                                        addr: server.addr.clone(),
                                                    });
                                                }
                                            });
                                        });
                                        ui.end_row();
                                    }
                                });
                        });
                }
            }
        });

        ui.add_space(8.0);
        card(ui, &p, |ui| {
            section(ui, &p, tr(lang, "Пул", "Pool"), "GET /api/v1/pool");
            if let Some(err) = &snapshot.pool_error {
                pool_error_line(ui, &p, lang, err);
            } else if let Some(pool_view) = &snapshot.pool {
                ui.horizontal_wrapped(|ui| {
                    badge(
                        ui,
                        &p,
                        &if pool_view.state.is_empty() {
                            "?".to_owned()
                        } else {
                            pool_view.state.to_ascii_uppercase()
                        },
                        if pool_view.enabled && pool_view.up() > 0 {
                            p.ok
                        } else {
                            p.warn
                        },
                    );
                    badge(
                        ui,
                        &p,
                        &format!("{}/{} UP", pool_view.up(), pool_view.size),
                        if pool_view.up() == pool_view.size && pool_view.size > 0 {
                            p.ok
                        } else {
                            p.warn
                        },
                    );
                    badge(
                        ui,
                        &p,
                        &match pool_view.epoch {
                            Some(epoch) => format!("EPOCH {epoch}"),
                            None => "EPOCH —".to_owned(),
                        },
                        p.info,
                    );
                    if pool_view.enabled {
                        ui.label(
                            RichText::new(tr(lang, "включён", "enabled"))
                                .size(10.5)
                                .color(p.dim),
                        );
                    } else {
                        ui.label(
                            RichText::new(tr(lang, "выключен", "disabled"))
                                .size(10.5)
                                .color(p.warn),
                        );
                    }
                    let label = if pool.armed_rotate {
                        tr(lang, "Ротировать пул? ещё раз", "Rotate pool? click again")
                    } else {
                        tr(lang, "Ротировать пул", "Rotate pool")
                    };
                    if ui.add(Button::new(label)).clicked() {
                        if pool.armed_rotate {
                            pending = Some(PoolAction::RotatePool);
                            pool.armed_rotate = false;
                        } else {
                            pool.armed_rotate = true;
                        }
                    }
                    if pool.armed_rotate && ui.small_button("×").clicked() {
                        pool.armed_rotate = false;
                    }
                    if pool.armed_rotate {
                        ui.label(
                            RichText::new(tr(
                                lang,
                                "нажмите ещё раз для подтверждения",
                                "click again to confirm",
                            ))
                            .size(10.5)
                            .color(p.warn),
                        );
                    }
                    ui.separator();
                    let retunnel_label = if pool.armed_retunnel {
                        tr(lang, "Retunnel? ещё раз", "Retunnel? click again")
                    } else {
                        tr(lang, "Retunnel (новый /64)", "Retunnel (fresh /64)")
                    };
                    if ui
                        .add_enabled(pool_view.enabled, Button::new(retunnel_label))
                        .on_hover_text(tr(
                            lang,
                            "POST /api/v1/pool/retunnel: переспавнить все воркеры на текущих аккаунтах",
                            "POST /api/v1/pool/retunnel: respawn every worker on its current account",
                        ))
                        .clicked()
                    {
                        if pool.armed_retunnel {
                            pending = Some(PoolAction::RetunnelPool);
                            pool.armed_retunnel = false;
                        } else {
                            pool.armed_retunnel = true;
                        }
                    }
                    if pool.armed_retunnel && ui.small_button("×").clicked() {
                        pool.armed_retunnel = false;
                    }
                    let redraw_ids: Vec<String> = pool_view
                        .backends
                        .iter()
                        .map(|backend| backend.id.clone())
                        .filter(|id| !id.is_empty())
                        .collect();
                    let redraw_label = if pool.armed_redraw_pool {
                        tr(lang, "Перерисовать пул? ещё раз", "Redraw pool? click again")
                    } else {
                        tr(lang, "Перерисовать пул", "Redraw pool")
                    };
                    if ui
                        .add_enabled(!redraw_ids.is_empty(), Button::new(redraw_label))
                        .on_hover_text(tr(
                            lang,
                            "POST /api/v1/pool/redraw по каждому лайну: свежий handshake без смены аккаунта",
                            "POST /api/v1/pool/redraw per lane: fresh handshake without changing the account",
                        ))
                        .clicked()
                    {
                        if pool.armed_redraw_pool {
                            pending = Some(PoolAction::RedrawPool { ids: redraw_ids });
                            pool.armed_redraw_pool = false;
                        } else {
                            pool.armed_redraw_pool = true;
                        }
                    }
                    if pool.armed_redraw_pool && ui.small_button("×").clicked() {
                        pool.armed_redraw_pool = false;
                    }
                });
                ui.add_space(6.0);
                ui.horizontal_wrapped(|ui| {
                    ui.label(tr(lang, "Пул", "Pool"));
                    ui.checkbox(&mut pool.pool_enabled, tr(lang, "включён", "enabled"));
                    ui.label(tr(lang, "размер", "size"));
                    let size = ui.add(egui::DragValue::new(&mut pool.pool_size).range(0..=64));
                    name_widget(&size, egui::accesskit::Role::SpinButton, "pool size");
                    if ui
                        .button(tr(lang, "Применить набор", "Apply pool set"))
                        .on_hover_text(tr(
                            lang,
                            "set_pool: пересоздать набор линий; применяется демоном",
                            "set_pool: rebuild the lane set; applied by the daemon",
                        ))
                        .clicked()
                    {
                        pool.pool_set_touched = true;
                        pending = Some(PoolAction::SetPool {
                            enabled: pool.pool_enabled,
                            size: pool.pool_size,
                        });
                    }
                });
                ui.add_space(6.0);
                if pool_view.backends.is_empty() {
                    ui.label(
                        RichText::new(tr(lang, "линий нет", "no lanes"))
                            .size(11.0)
                            .color(p.warn),
                    );
                } else {
                    ScrollArea::horizontal()
                        .id_salt("pool-backends-scroll")
                        .auto_shrink([false, true])
                        .show(ui, |ui| {
                            egui::Grid::new("pool-backends-grid")
                                .num_columns(9)
                                .spacing([12.0, 6.0])
                                .striped(true)
                                .show(ui, |ui| {
                                    table_head(
                                        ui,
                                        &p,
                                        &[
                                            "Lane",
                                            tr(lang, "Статус", "State"),
                                            "Exit IP",
                                            "Colo",
                                            "Endpoint",
                                            "ms",
                                            "HTTP",
                                            tr(lang, "Ошибка", "Error"),
                                            tr(lang, "Действия", "Actions"),
                                        ],
                                    );
                                    for backend in &pool_view.backends {
                                        ui.label(mono(&backend.id, 10.5, p.text));
                                        endpoint_state_chip(ui, &p, &backend.state);
                                        ui.label(mono(
                                            if backend.public_ip.is_empty() {
                                                "—"
                                            } else {
                                                &backend.public_ip
                                            },
                                            10.5,
                                            p.dim,
                                        ));
                                        ui.label(mono(
                                            if backend.colo.is_empty() {
                                                "—"
                                            } else {
                                                &backend.colo
                                            },
                                            10.5,
                                            p.dim,
                                        ));
                                        ui.label(mono(&backend.endpoint, 10.0, p.faint));
                                        ui.label(mono(
                                            &if backend.latency_ms == 0 {
                                                "—".to_owned()
                                            } else {
                                                backend.latency_ms.to_string()
                                            },
                                            10.0,
                                            p.dim,
                                        ));
                                        ui.label(mono(&backend.http_addr, 10.0, p.faint));
                                        ui.label(
                                            RichText::new(if backend.err.is_empty() {
                                                "—"
                                            } else {
                                                &backend.err
                                            })
                                            .size(10.0)
                                            .color(
                                                if backend.err.is_empty() {
                                                    p.faint
                                                } else {
                                                    p.err
                                                },
                                            ),
                                        );
                                        if ui
                                            .add_enabled(
                                                !backend.id.is_empty(),
                                                Button::new(tr(lang, "Перерисовать", "Redraw")),
                                            )
                                            .on_hover_text(tr(
                                                lang,
                                                "POST /api/v1/pool/redraw: свежий handshake одной линии; static-линии демон отклонит",
                                                "POST /api/v1/pool/redraw: fresh handshake for one lane; the daemon refuses static lanes",
                                            ))
                                            .clicked()
                                        {
                                            pending = Some(PoolAction::RedrawLane {
                                                id: backend.id.clone(),
                                            });
                                        }
                                        ui.end_row();
                                    }
                                });
                        });
                }
            } else {
                ui.label(
                    RichText::new(tr(lang, "пул не сообщён", "pool was not reported"))
                        .size(11.0)
                        .color(p.warn),
                );
            }
        });

        ui.add_space(8.0);
        card(ui, &p, |ui| {
            section(
                ui,
                &p,
                tr(lang, "Логи wrouter", "wrouter logs"),
                "GET /api/v1/logs",
            );
            if let Some(err) = &snapshot.logs_error {
                pool_error_line(ui, &p, lang, err);
            } else if snapshot.logs.is_empty() {
                ui.label(
                    RichText::new(tr(lang, "строк нет", "no lines"))
                        .size(10.5)
                        .color(p.warn),
                );
            } else {
                ScrollArea::vertical()
                    .id_salt("pool-logs-scroll")
                    .max_height(160.0)
                    .auto_shrink([false, true])
                    .show(ui, |ui| {
                        for line in &snapshot.logs {
                            ui.label(mono(line, 10.0, p.dim));
                        }
                    });
            }
        });
        ui.add_space(8.0);
        card(ui, &p, |ui| {
            section(
                ui,
                &p,
                tr(lang, "Активность", "Activity"),
                "GET /api/v1/activity",
            );
            if let Some(err) = &snapshot.activity_error {
                pool_error_line(ui, &p, lang, err);
            } else if snapshot.activity.is_empty() {
                ui.label(
                    RichText::new(tr(lang, "событий нет", "no events"))
                        .size(10.5)
                        .color(p.warn),
                );
            } else {
                egui::Grid::new("pool-activity-grid")
                    .num_columns(5)
                    .spacing([12.0, 5.0])
                    .striped(true)
                    .show(ui, |ui| {
                        table_head(
                            ui,
                            &p,
                            &[
                                tr(lang, "Время", "Time"),
                                tr(lang, "Действие", "Action"),
                                tr(lang, "Детали", "Detail"),
                                "ok",
                                tr(lang, "Ошибка", "Error"),
                            ],
                        );
                        for event in &snapshot.activity {
                            ui.label(mono(&event.time, 10.0, p.dim));
                            ui.label(mono(&event.action, 10.0, p.text));
                            ui.label(
                                RichText::new(truncate_text(&event.detail, 90))
                                    .size(10.0)
                                    .color(p.faint),
                            );
                            ui.label(mono(
                                if event.ok { "ok" } else { "fail" },
                                10.0,
                                if event.ok { p.ok } else { p.err },
                            ));
                            ui.label(
                                RichText::new(truncate_text(&event.err, 60))
                                    .size(10.0)
                                    .color(p.err),
                            );
                            ui.end_row();
                        }
                    });
            }
        });
        ui.add_space(8.0);
        card(ui, &p, |ui| {
            section(
                ui,
                &p,
                tr(lang, "Соединения", "Connections"),
                &format!("GET /api/v1/connections · {}", snapshot.connections.count),
            );
            if let Some(err) = &snapshot.connections_error {
                pool_error_line(ui, &p, lang, err);
            } else if snapshot.connections.connections.is_empty() {
                ui.label(
                    RichText::new(tr(lang, "соединений нет", "no connections"))
                        .size(10.5)
                        .color(p.warn),
                );
            } else {
                egui::Grid::new("pool-connections-grid")
                    .num_columns(5)
                    .spacing([12.0, 5.0])
                    .striped(true)
                    .show(ui, |ui| {
                        table_head(ui, &p, &["proto", "local", "remote", "state", "pid"]);
                        for conn in &snapshot.connections.connections {
                            ui.label(mono(&conn.proto, 10.0, p.info));
                            ui.label(mono(&conn.local, 10.0, p.dim));
                            ui.label(mono(&conn.remote, 10.0, p.text));
                            ui.label(mono(&conn.state, 10.0, p.dim));
                            ui.label(mono(&conn.pid, 10.0, p.faint));
                            ui.end_row();
                        }
                    });
            }
        });

        if refresh {
            self.refresh_pool();
        }
        if let Some(action) = pending {
            self.dispatch_pool(action);
        }
        for action in ui_actions.drain(..) {
            self.dispatch_action(action);
        }
    }

    fn logs(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let lang = self.prefs.lang;
        if self.snap.is_none() {
            self.empty_state(ui, lang);
            return;
        }
        let mut pending: Vec<UiAction> = Vec::new();
        let mode = self.mode();
        let snap = self.snap.as_ref().unwrap();
        let branch = self.journal.branch;
        let (row_count, row_suffix) = match branch {
            crate::journal::LogsBranch::Daemon => {
                (snap.logs.len(), tr(lang, "в буфере", "in buffer"))
            }
            crate::journal::LogsBranch::Request => {
                (snap.requests.len(), tr(lang, "в снимке", "in snapshot"))
            }
            crate::journal::LogsBranch::Egress => {
                (self.journal.egress.len(), tr(lang, "журнала", "egress"))
            }
        };
        // The branch belongs in the accent half of the hero; the long
        // "демон · фильтры и поиск" line read as a second 25 px title.
        let (branch_title, subtitle) = match branch {
            crate::journal::LogsBranch::Daemon => {
                ("", tr(lang, "фильтры и поиск", "filters and search"))
            }
            crate::journal::LogsBranch::Request => (
                tr(lang, "запросов", "requests"),
                tr(lang, "журнал запросов и egress", "requests and egress"),
            ),
            crate::journal::LogsBranch::Egress => {
                ("egress", tr(lang, "маршруты и линии", "routes and lanes"))
            }
        };
        let sub = format!("{subtitle} · {} {row_suffix}", rows_label(lang, row_count));
        ui.horizontal(|ui| {
            ui.vertical(|ui| {
                ui.label(
                    mono(
                        &format!("AI-ROUTER · {}", tr(lang, "ЖУРНАЛЫ", "JOURNALS")),
                        9.5,
                        p.accent,
                    )
                    .strong(),
                );
                ui.add_space(5.0);
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(tr(lang, "Журнал", "Log"))
                            .size(24.0)
                            .strong()
                            .color(p.text),
                    );
                    ui.label(
                        RichText::new(format!(" {branch_title}"))
                            .size(24.0)
                            .strong()
                            .color(p.accent),
                    );
                });
                ui.label(RichText::new(&sub).size(11.0).color(p.faint));
            });
            ui.with_layout(Layout::right_to_left(Align::TOP), |ui| {
                outline_pill(
                    ui,
                    &p,
                    mode_badge(mode, lang),
                    if mode == ApiMode::Mock { p.info } else { p.ok },
                );
            });
        });
        ui.add_space(10.0);
        ui.add_space(2.0);
        Frame::new()
            .fill(p.bg)
            .stroke(Stroke::new(1.0, p.stroke))
            .corner_radius(CORNER_SM)
            .inner_margin(Margin::symmetric(3, 3))
            .show(ui, |ui| {
                ui.horizontal(|ui| {
                    for (branch, ru, en) in [
                        (crate::journal::LogsBranch::Daemon, "Демон", "Daemon"),
                        (crate::journal::LogsBranch::Request, "Запросы", "Requests"),
                        (crate::journal::LogsBranch::Egress, "Egress", "Egress"),
                    ] {
                        let selected = self.journal.branch == branch;
                        let response = ui.add(
                            Button::new(
                                RichText::new(tr(lang, ru, en))
                                    .size(10.5)
                                    .monospace()
                                    .color(if selected { p.text } else { p.dim }),
                            )
                            .selected(selected)
                            .fill(if selected {
                                p.raised
                            } else {
                                Color32::TRANSPARENT
                            })
                            .stroke(Stroke::NONE)
                            .min_size(egui::vec2(92.0, 25.0)),
                        );
                        if selected {
                            let rect = response.rect;
                            ui.painter().rect_filled(
                                egui::Rect::from_min_size(
                                    egui::pos2(rect.left() + 14.0, rect.bottom() - 2.0),
                                    egui::vec2(rect.width() - 28.0, 2.0),
                                ),
                                CornerRadius::same(1),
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
            });
        ui.add_space(6.0);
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
        ui.horizontal(|ui| {
            ui.label(
                RichText::new(tr(lang, "Поиск", "Search"))
                    .size(11.5)
                    .color(p.dim),
            );
            let search = TextEdit::singleline(&mut self.logs.query)
                .hint_text(tr(lang, "target или текст", "target or message"))
                .desired_width(260.0);
            if ui.add(search).changed() {
                self.logs.dirty = true;
            }
            ui.add_space(6.0);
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
        ui.horizontal_wrapped(|ui| {
            let search = TextEdit::singleline(&mut self.journal.local_q)
                .hint_text(tr(
                    lang,
                    "модель, провайдер, ошибка, ID",
                    "model, provider, error, id",
                ))
                .desired_width(246.0);
            name_widget(
                &ui.add(search),
                egui::accesskit::Role::Search,
                "journal search",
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
                if ui.button(RichText::new(clear_label).color(p.err)).clicked() {
                    if self.journal.confirm_clear {
                        self.journal.confirm_clear = false;
                        pending.push(self.journal.clear_action());
                    } else {
                        self.journal.confirm_clear = true;
                    }
                }
                if ui
                    .button(tr(lang, "Экспорт", "Export"))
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
        ui.add_space(3.0);
        if let Some(err) = &self.journal.error {
            ui.label(
                RichText::new(format!("query_requests: {}", truncate_text(err, 200)))
                    .size(10.5)
                    .color(p.err),
            );
        }
        if let Some(notice) = &self.journal.export_notice {
            ui.label(RichText::new(notice).size(10.5).color(p.info));
        }
        if let Some(notice) = &self.journal.notice {
            ui.label(RichText::new(notice).size(10.5).color(p.warn));
        }
        if self.journal.source == crate::journal::JournalSource::Snapshot {
            ui.label(
                RichText::new(tr(
                    lang,
                    "хвост из snapshot; серверные фильтры и пагинация ниже",
                    "snapshot tail; server filters and paging below",
                ))
                .size(10.0)
                .color(p.dim),
            );
        }
        // Keep the server filters on the surface. A collapsed CollapsingHeader
        // floated alone between the chips and the table and read as an empty
        // 112 px band; a caption row is denser and the fields stay optional.
        ui.add_space(2.0);
        ui.horizontal_wrapped(|ui| {
            ui.label(
                RichText::new(tr(lang, "СЕРВЕРНЫЕ ФИЛЬТРЫ", "SERVER FILTERS"))
                    .size(8.5)
                    .monospace()
                    .color(p.faint),
            );
        });
        ui.horizontal_wrapped(|ui| {
            let f = &mut self.journal.filters;
            ui.label(tr(lang, "Модель", "Model"));
            ui.add(
                TextEdit::singleline(&mut f.model)
                    .desired_width(140.0)
                    .hint_text("muse"),
            );
            ui.label(tr(lang, "Статус", "Status"));
            ui.add(
                TextEdit::singleline(&mut f.status)
                    .desired_width(90.0)
                    .hint_text("ok / error"),
            );
            ui.label(tr(lang, "С даты", "Since"));
            ui.add(
                TextEdit::singleline(&mut f.since)
                    .desired_width(120.0)
                    .hint_text("2026-12-11"),
            );
            ui.label(tr(lang, "Текст", "Text"));
            ui.add(
                TextEdit::singleline(&mut f.q)
                    .desired_width(150.0)
                    .hint_text("trace / error"),
            );
            ui.label("limit");
            ui.add(egui::DragValue::new(&mut self.journal.limit).range(1..=2_000));
        });
        ui.horizontal_wrapped(|ui| {
            if ui.button(tr(lang, "Найти", "Query")).clicked() {
                self.journal.offset = 0;
                self.journal.loading = true;
                pending.push(self.journal.query_action());
            }
            if ui
                .button(tr(lang, "Сбросить фильтры", "Reset filters"))
                .clicked()
            {
                self.journal.filters = crate::journal::JournalFilters::default();
            }
            if self.journal.source != crate::journal::JournalSource::Snapshot {
                if ui
                    .add_enabled(self.journal.can_prev(), Button::new("‹"))
                    .clicked()
                {
                    self.journal.prev_page();
                    self.journal.loading = true;
                    pending.push(self.journal.query_action());
                }
                ui.label(
                    RichText::new(format!(
                        "{}–{} / {}",
                        self.journal.offset + 1,
                        (self.journal.offset + self.journal.limit).min(self.journal.total as u32),
                        compact_int(self.journal.total)
                    ))
                    .size(9.5)
                    .monospace()
                    .color(p.dim),
                );
                if ui
                    .add_enabled(self.journal.can_next(), Button::new("›"))
                    .clicked()
                {
                    self.journal.next_page();
                    self.journal.loading = true;
                    pending.push(self.journal.query_action());
                }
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
            let fixed =
                62.0 + 74.0 + 132.0 + 82.0 + 148.0 + 60.0 + 68.0 + 66.0 + 44.0;
            let widths: [f32; 10] = [
                62.0,
                74.0,
                (table_w - fixed).max(220.0),
                132.0,
                82.0,
                148.0,
                60.0,
                68.0,
                66.0,
                44.0,
            ];
            let total_w: f32 = widths.iter().sum();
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
            let (line, _) = ui.allocate_exact_size(egui::vec2(total_w, 1.0), Sense::hover());
            ui.painter()
                .rect_filled(line, CornerRadius::same(0), p.stroke.gamma_multiply(0.5));
            ScrollArea::vertical()
                .id_salt("request-journal-scroll")
                .max_height((ui.available_height() - 38.0).max(100.0))
                .auto_shrink([false, false])
                .scroll_bar_visibility(egui::scroll_area::ScrollBarVisibility::AlwaysVisible)
                .show(ui, |ui| {
                    ui.spacing_mut().item_spacing.y = 2.0;
                    for row in rows.iter().copied() {
                        let level = thresholds.level(row);
                        ui.horizontal(|ui| {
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
                                        row.model, row.id, row.lane_id, row.public_ip, row.account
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
                                    .on_hover_text(format!("{}\n{}", row.public_ip, row.group64));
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
                                badge(ui, &p, &http, color).on_hover_text(
                                    if row.error.is_empty() {
                                        row.status.clone()
                                    } else {
                                        row.error.clone()
                                    },
                                );
                            });
                        });
                        let (line, _) =
                            ui.allocate_exact_size(egui::vec2(total_w, 1.0), Sense::hover());
                        ui.painter().rect_filled(
                            line,
                            CornerRadius::same(0),
                            p.stroke.gamma_multiply(0.35),
                        );
                    }
                });
        });
        let shown = rows.len() as u32;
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
                    tr(lang, "прокрутите список", "scroll the list")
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
                ui.label(
                    RichText::new(format!(
                        "{}–{} / {}",
                        first_shown, last_shown, self.journal.total
                    ))
                    .size(9.5)
                    .monospace()
                    .color(p.dim),
                );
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
        ui.horizontal(|ui| {
            ui.label(tr(lang, "С даты", "Since"));
            ui.add(
                TextEdit::singleline(&mut self.journal.filters.since)
                    .desired_width(140.0)
                    .hint_text("2026-12-11"),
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
        if let Some(err) = &self.journal.egress_error {
            ui.label(
                RichText::new(format!("query_egress: {}", truncate_text(err, 200)))
                    .size(10.5)
                    .color(p.err),
            );
        }
        if let Some(notice) = &self.journal.export_notice {
            ui.label(RichText::new(notice).size(10.5).color(p.info));
        }
        ui.add_space(4.0);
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
            let free = (ui.available_height() - 190.0).max(0.0);
            ui.add_space((free * 0.30).clamp(8.0, 140.0));
            card(ui, p, |ui| {
                ui.add_space(18.0);
                ui.vertical_centered(|ui| {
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
                    ui.add_space(6.0);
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
                        .size(16.0)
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
                                "Здесь видны переключения прокси, 429 и деградации каналов.",
                                "Proxy switches, 429s and lane degradations appear here.",
                            )
                        })
                        .size(11.0)
                        .color(p.faint),
                    );
                    if !self.journal.egress_loaded {
                        ui.add_space(8.0);
                        ui.label(
                            RichText::new(tr(
                                lang,
                                "Нажмите «Загрузить egress» в панели выше.",
                                "Use Load egress in the toolbar above.",
                            ))
                            .size(10.5)
                            .color(p.faint),
                        );
                    }
                });
                ui.add_space(18.0);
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
                let (line, _) = ui.allocate_exact_size(egui::vec2(table_w, 1.0), Sense::hover());
                ui.painter()
                    .rect_filled(line, CornerRadius::same(0), p.stroke.gamma_multiply(0.5));
                ScrollArea::vertical()
                    .id_salt("egress-journal-scroll")
                    // Let the journal grow with its rows; a viewport-height
                    // inner scrollbar nested inside the page scrollbar was the
                    // one visibly broken control on this page. Egress queries
                    // are bounded, and a long answer scrolls the page once.
                    .max_height(f32::INFINITY)
                    .auto_shrink([false, true])
                    .show(ui, |ui| {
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
                                    badge(ui, &p, &row.status.to_string(), status_color);
                                });
                                journal_cell(ui, widths[6], |ui| {
                                    ui.add(
                                        Label::new(
                                            RichText::new(&detail)
                                                .size(9.5)
                                                .monospace()
                                                .color(p.faint),
                                        )
                                        .truncate(),
                                    )
                                    .on_hover_text(detail);
                                });
                            });
                        }
                    });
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
        headline(
            ui,
            &p,
            tr(lang, "Использование", "Usage"),
            tr(
                lang,
                "окно, модели, провайдеры и дневной ряд",
                "window totals, per-model and per-provider rows, daily series",
            ),
            self.mode(),
            lang,
        );
        ui.add_space(8.0);
        ui.horizontal(|ui| {
            for days in [90_u32, 365] {
                let label = if matches!(lang, Lang::Ru) {
                    format!("{days} дн")
                } else {
                    format!("{days}d")
                };
                if filter_chip(ui, &p, &label, self.usage.selected_days == days, 60.0) {
                    self.usage.select_days(days);
                    self.usage.requested_once = false;
                    self.usage.error = None;
                }
            }
            if ui
                .button(tr(lang, "Обновить", "Refresh"))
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
            if let Some(err) = &self.usage.error {
                ui.label(
                    RichText::new(truncate_text(err, 180))
                        .size(10.5)
                        .color(p.err),
                );
            }
        });
        ui.add_space(8.0);
        let totals = &payload.totals;
        let total_tokens = totals.total_tokens();
        let window = if payload.window_days > 0 {
            payload.window_days
        } else {
            self.usage.selected_days
        };
        // A 365-day selection is only truthful when the daily endpoint really
        // returned a year. The demo backend answers 90 rows: label the charts
        // with the delivered span and say so instead of printing "365 days"
        // above a 90-point line.
        let daily_short =
            payload.days_loaded && !payload.days.is_empty() && payload.days.len() < window as usize;
        let series_days = if daily_short {
            payload.days.len() as u32
        } else {
            window
        };
        if daily_short {
            ui.label(
                RichText::new(format!(
                    "{}: {} / {} {} — {}",
                    tr(lang, "дневной ряд", "daily series"),
                    payload.days.len(),
                    window,
                    tr(lang, "дней", "days"),
                    tr(
                        lang,
                        "столько отдал сервер",
                        "that is what the server returned"
                    ),
                ))
                .size(10.5)
                .color(p.warn),
            );
            ui.add_space(6.0);
        }
        ui.columns(4, |cols| {
            kpi(
                &mut cols[0],
                &p,
                tr(lang, "Запросы", "Requests"),
                &compact_int(totals.requests.max(0) as u64),
                &format!("{window} {}", tr(lang, "дней", "days")),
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
        ui.add_space(10.0);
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
        ui.columns(2, |cols| {
            card(&mut cols[0], &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Дневные запросы", "Daily requests"),
                    &format!(
                        "{} {} · {} {}",
                        series_days,
                        tr(lang, "дней", "days"),
                        payload.days.len(),
                        tr(lang, "точек", "points")
                    ),
                );
                let series = UsageState::request_series(&payload);
                if series.is_empty() {
                    ui.label(
                        RichText::new(tr(
                            lang,
                            "дневной ряд не получен",
                            "daily series was not returned",
                        ))
                        .size(11.0)
                        .color(p.warn),
                    );
                } else {
                    mini_chart(
                        ui,
                        &p,
                        &series,
                        p.accent,
                        96.0,
                        Some((&first_day, &last_day)),
                        None,
                        false,
                    );
                    chart_footer(ui, &p, lang, &series);
                }
            });
            card(&mut cols[1], &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Токены ответа по дням", "Daily completion tokens"),
                    &format!(
                        "{} {} · {} {}",
                        series_days,
                        tr(lang, "дней", "days"),
                        payload.days.len(),
                        tr(lang, "точек", "points")
                    ),
                );
                let series = UsageState::completion_series(&payload);
                if series.is_empty() {
                    ui.label(
                        RichText::new(tr(lang, "нет данных", "no data"))
                            .size(11.0)
                            .color(p.faint),
                    );
                } else {
                    mini_chart(
                        ui,
                        &p,
                        &series,
                        p.accent,
                        96.0,
                        Some((&first_day, &last_day)),
                        None,
                        false,
                    );
                    chart_footer(ui, &p, lang, &series);
                }
            });
        });
        ui.add_space(10.0);
        card(ui, &p, |ui| {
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
                let fixed = 180.0 + 92.0 + 104.0 + 88.0 + 96.0;
                let model_w = (ui.available_width() - 12.0 - fixed - gap * 5.0).max(160.0);
                let widths = [model_w, 180.0, 92.0, 104.0, 88.0, 96.0];
                egui::Grid::new("usage-models-grid")
                    .num_columns(6)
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
        card(ui, &p, |ui| {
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
                let fixed = 180.0 + 92.0 + 104.0 + 88.0 + 96.0;
                let model_w = (ui.available_width() - 12.0 - fixed - gap * 5.0).max(160.0);
                let provider_w = model_w + 180.0 + gap;
                let widths = [provider_w, 92.0, 104.0, 88.0, 96.0];
                egui::Grid::new("usage-providers-grid")
                    .num_columns(5)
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
                            table_cell_text(
                                ui,
                                widths[4],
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
        card(ui, &p, |ui| {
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
        headline(
            ui,
            &p,
            tr(lang, "Комбо", "Combos"),
            tr(
                lang,
                "графовые пресеты: start / step / condition / finish",
                "graph presets: start / step / condition / finish",
            ),
            self.mode(),
            lang,
        );
        ui.add_space(8.0);
        ui.horizontal_wrapped(|ui| {
            if ui
                .add(
                    Button::new(
                        RichText::new(tr(lang, "Новый пресет", "New preset"))
                            .color(p.bg)
                            .strong(),
                    )
                    .fill(p.accent)
                    .stroke(Stroke::new(1.0, p.accent)),
                )
                .clicked()
            {
                self.combos.begin_new();
            }
            if ui
                .button(tr(lang, "Обновить список", "Refresh list"))
                .clicked()
            {
                self.combos.loading = true;
                pending.push(UiAction::ComboList);
            }
            if self.combos.loading {
                ui.spinner();
            }
            if let Some(err) = &self.combos.error {
                ui.label(
                    RichText::new(truncate_text(err, 180))
                        .size(10.5)
                        .color(p.err),
                );
            }
            if let Some(notice) = &self.combos.notice {
                ui.label(RichText::new(notice).size(10.5).color(p.info));
            }
        });
        ui.add_space(8.0);
        let items = self.combos.items.clone();
        card(ui, &p, |ui| {
            section(
                ui,
                &p,
                tr(lang, "Пресеты", "Presets"),
                &records_label(lang, items.len()),
            );
            if items.is_empty() {
                ui.label(
                    RichText::new(if self.combos.loaded {
                        tr(lang, "пресетов нет", "no presets")
                    } else {
                        tr(lang, "список не загружен", "list not loaded")
                    })
                    .size(11.0)
                    .color(p.warn),
                );
            } else {
                let gap = 12.0;
                let fixed = 150.0 + 190.0 + 56.0 + 132.0 + 190.0;
                let name_w = (ui.available_width() - 12.0 - fixed - gap * 5.0).max(150.0);
                let widths = [name_w, 150.0, 190.0, 56.0, 132.0, 190.0];
                egui::Grid::new("combos-grid")
                    .min_col_width(0.0)
                    .num_columns(6)
                    .spacing([gap, 4.0])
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
                                10.0,
                                p.faint,
                            );
                        }
                        ui.end_row();
                        for combo in &items {
                            table_cell(ui, widths[0], false, |ui| {
                                ui.add(
                                    egui::Label::new(
                                        RichText::new(&combo.name)
                                            .size(11.5)
                                            .strong()
                                            .color(p.text),
                                    )
                                    .truncate(),
                                );
                            });
                            table_cell_text(ui, widths[1], false, &combo.id, 10.0, p.faint);
                            table_cell_text(ui, widths[2], false, &combo.model, 10.5, p.dim);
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
        if self.combos.draft.is_none() {
            ui.add_space(10.0);
            // The route, parameters and test cards all read the same preset;
            // hoist the snapshot out of the first card so its scope survives
            // the card closure.
            let selected = self
                .combos
                .selected
                .as_deref()
                .and_then(|id| self.combos.items.iter().find(|c| c.id == id))
                .or_else(|| self.combos.items.first())
                .cloned();
            let selected = selected.as_ref();
            card(ui, &p, |ui| {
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
                    ui.label(mono(tr(lang, "Пресет", "Preset"), 10.0, p.dim));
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
                            .add_enabled(
                                enabled,
                                Button::new(tr(lang, "Тест выбранного", "Test selected")),
                            )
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
                            tr(
                                lang,
                                "первый провайдер получает запрос",
                                "the first provider receives the request",
                            )
                            .to_owned(),
                        ),
                        (
                            "02".to_owned(),
                            tr(lang, "Шаг", "Step").to_owned(),
                            tr(
                                lang,
                                "модель и провайдер шага",
                                "the step's model and provider",
                            )
                            .to_owned(),
                        ),
                        (
                            "03".to_owned(),
                            tr(lang, "Условие", "Condition").to_owned(),
                            tr(
                                lang,
                                "класс ошибки: quota, auth, network",
                                "error class: quota, auth, network",
                            )
                            .to_owned(),
                        ),
                        (
                            "04".to_owned(),
                            tr(lang, "Финиш", "Finish").to_owned(),
                            tr(lang, "stop или следующий id", "stop or the next id").to_owned(),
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
                            .corner_radius(CORNER_SM)
                            .inner_margin(Margin::symmetric(12, 10))
                            .show(ui, |ui| {
                                ui.set_min_width(card_w - 24.0);
                                ui.vertical(|ui| {
                                    ui.label(
                                        RichText::new(number).size(9.0).monospace().color(p.accent),
                                    );
                                    ui.label(RichText::new(name).size(12.0).strong().color(p.text));
                                    ui.label(RichText::new(detail).size(10.0).color(p.faint));
                                    ui.label(RichText::new(hint).size(9.5).color(p.dim));
                                });
                            });
                    }
                });
            });
            ui.add_space(10.0);
            if let Some(combo) = selected {
                let conditions = combo
                    .steps
                    .iter()
                    .filter(|step| step.kind == "condition")
                    .count();
                card(ui, &p, |ui| {
                    section(
                        ui,
                        &p,
                        tr(lang, "Параметры пресета", "Preset parameters"),
                        tr(lang, "выбранная схема", "selected chain"),
                    );
                    let values = [
                        (truncate_text(&combo.model, 22), tr(lang, "МОДЕЛЬ", "MODEL")),
                        (combo.steps.len().to_string(), tr(lang, "УЗЛЫ", "STEPS")),
                        (conditions.to_string(), tr(lang, "УСЛОВИЯ", "CONDITIONS")),
                        (
                            short_timestamp(&combo.updated_at),
                            tr(lang, "ОБНОВЛЁН", "UPDATED"),
                        ),
                    ];
                    ui.columns(4, |cols| {
                        for (index, (value, label)) in values.into_iter().enumerate() {
                            if index == 3 {
                                cols[index].with_layout(Layout::right_to_left(Align::Min), |ui| {
                                    ui.vertical(|ui| {
                                        ui.label(
                                            RichText::new(value)
                                                .size(17.0)
                                                .monospace()
                                                .color(p.text),
                                        );
                                        ui.label(
                                            RichText::new(label)
                                                .size(9.0)
                                                .monospace()
                                                .color(p.faint),
                                        );
                                    });
                                });
                            } else {
                                cols[index].label(
                                    RichText::new(value).size(17.0).monospace().color(p.text),
                                );
                                cols[index].label(
                                    RichText::new(label).size(9.0).monospace().color(p.faint),
                                );
                            }
                        }
                    });
                });
            }
            ui.add_space(10.0);
            ui.columns(2, |cols| {
                card(&mut cols[0], &p, |ui| {
                    section(
                        ui,
                        &p,
                        tr(lang, "Проверка перед запуском", "Pre-flight"),
                        tr(lang, "dry-run и предупреждения", "dry-run and warnings"),
                    );
                    // Two compact rows fit above the fixed footer; the
                    // right column gets a real 18 px gutter so its bullet
                    // does not touch the left label.
                    ui.columns(2, |cols| {
                        for (index, text) in [
                            tr(
                                lang,
                                "модели шагов есть у провайдера",
                                "step models exist at their provider",
                            ),
                            tr(
                                lang,
                                "циклы и пустые — до запуска",
                                "cycles and empty conditions are caught",
                            ),
                            tr(
                                lang,
                                "провайдеру ничего не отправляется",
                                "no provider request is sent",
                            ),
                            tr(lang, "stop завершает цепочку", "stop ends the chain"),
                        ]
                        .into_iter()
                        .enumerate()
                        {
                            cols[index / 2].horizontal(|ui| {
                                if index / 2 == 1 {
                                    ui.add_space(18.0);
                                }
                                dot(ui, p.faint, 2.4);
                                ui.label(RichText::new(text).size(10.0).color(p.dim));
                            });
                        }
                    });
                    ui.add_space(4.0);
                });
                card(&mut cols[1], &p, |ui| {
                    section(
                        ui,
                        &p,
                        tr(lang, "Результат теста", "Test result"),
                        tr(lang, "combo_test", "combo_test"),
                    );
                    if let Some(result) = &self.combos.test_result {
                        ui.label(
                            RichText::new(&result.message)
                                .size(11.5)
                                .color(if result.ok { p.ok } else { p.err }),
                        );
                        if !result.data.is_empty() {
                            ui.label(
                                RichText::new(truncate_text(&result.data, 360))
                                    .size(10.5)
                                    .monospace()
                                    .color(p.faint),
                            );
                        }
                    } else {
                        ui.label(
                            RichText::new(tr(
                                lang,
                                "тест не запускался · выберите пресет и отправьте пробный запрос",
                                "no test yet · pick a preset and send a probe request",
                            ))
                            .size(11.0)
                            .color(p.dim),
                        );
                    }
                    ui.label(
                        RichText::new(tr(
                            lang,
                            "запуск доступен на карточке маршрута слева",
                            "run it from the route card on the left",
                        ))
                        .size(10.0)
                        .color(p.faint),
                    );
                    ui.add_space(4.0);
                });
            });
        }
        if let Some(mut draft) = self.combos.draft.take() {
            let mut keep = true;
            let mut save = false;
            let mut test = false;
            ui.add_space(10.0);
            card(ui, &p, |ui| {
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

    fn config_screen(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let lang = self.prefs.lang;
        let mut pending: Option<UiAction> = None;
        if self.snap.is_none() {
            self.empty_state(ui, lang);
            return;
        }
        headline(
            ui,
            &p,
            tr(lang, "Конфигурация", "Configuration"),
            tr(
                lang,
                "redacted YAML: правка, проверка и применение",
                "redacted YAML: edit, validate and apply",
            ),
            self.mode(),
            lang,
        );
        ui.add_space(8.0);
        if self.config.notice.is_some() || self.config.error.is_some() {
            ui.horizontal_wrapped(|ui| {
                if let Some(notice) = &self.config.notice {
                    ui.label(RichText::new(notice).size(10.5).color(p.info));
                }
                if let Some(err) = &self.config.error {
                    ui.label(
                        RichText::new(truncate_text(err, 220))
                            .size(10.5)
                            .color(p.err),
                    );
                }
            });
            ui.add_space(6.0);
        }
        card(ui, &p, |ui| {
            let (state, state_color) = if self.config.dirty {
                (tr(lang, "не сохранено", "unsaved"), p.warn)
            } else if self.config.synced {
                (tr(lang, "синхронизировано", "in sync"), p.ok)
            } else {
                (tr(lang, "ожидает", "pending"), p.faint)
            };
            ui.horizontal(|ui| {
                ui.label(
                    RichText::new(tr(
                        lang,
                        "YAML (секреты вырезаны сервером)",
                        "YAML (secrets redacted by server)",
                    ))
                    .size(15.0)
                    .strong()
                    .color(p.text),
                );
                ui.label(
                    RichText::new(format!(
                        "{} {}",
                        self.config.text.lines().count(),
                        tr(lang, "строк", "lines")
                    ))
                    .size(11.0)
                    .color(p.faint),
                );
                badge(ui, &p, state, state_color);
            });
            ui.add_space(8.0);
            let mut text = self.config.text.clone();
            let rows = self.config.text.lines().count().clamp(14, 28);
            let mut response = None;
            let content_w = text
                .lines()
                .map(|line| line.chars().count())
                .max()
                .unwrap_or(0) as f32
                * 7.2
                + 24.0;
            let avail = ui.available_width();
            let editor_w = content_w.max(avail).max(320.0);
            Frame::new()
                .fill(p.panel_alt)
                .stroke(Stroke::new(1.0, p.stroke))
                .corner_radius(CORNER_SM)
                .inner_margin(Margin::symmetric(6, 4))
                .show(ui, |ui| {
                    egui::ScrollArea::horizontal()
                        .id_salt("config-editor-hscroll")
                        .max_width(ui.available_width())
                        .show(ui, |ui| {
                            let editor = egui::TextEdit::multiline(&mut text)
                                .desired_rows(rows)
                                .desired_width(editor_w)
                                .font(egui::TextStyle::Monospace)
                                .code_editor()
                                .frame(
                                    egui::Frame::new()
                                        .fill(p.panel_alt)
                                        .stroke(Stroke::NONE)
                                        .inner_margin(Margin::ZERO),
                                );
                            response = Some(ui.add(editor));
                        });
                });
            if response.is_some_and(|response| response.changed()) {
                self.config.edit(text);
            }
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
            if ui
                .button(load_label)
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
            if ui
                .button(tr(lang, "Проверить локально", "Validate locally"))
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
            if ui.button(reload_label).clicked() {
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
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                let can_save = !self.config.saving && (self.config.dirty || !self.config.synced);
                let save_label = if can_save {
                    tr(lang, "Сохранить и применить", "Save and apply")
                } else {
                    tr(lang, "Сохранено", "Saved")
                };
                let save = Button::new(
                    RichText::new(save_label)
                        .color(if can_save { p.bg } else { p.dim })
                        .strong(),
                )
                .fill(if can_save { p.accent } else { p.panel_alt })
                .stroke(Stroke::new(1.0, if can_save { p.accent } else { p.stroke }));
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
        ui.add_space(6.0);
        ui.label(
            RichText::new(tr(
                lang,
                "Панель никогда не показывает секреты сверх того, что прислал демон в config_yaml.",
                "The panel never displays secrets beyond what the daemon sends in config_yaml.",
            ))
            .size(10.5)
            .color(p.dim),
        );
        ui.add_space(10.0);
        let config_lines = self.config.text.lines().count();
        let config_chars = self.config.text.chars().count();
        let redacted = self.config.text.contains("**redacted**");
        ui.columns(2, |cols| {
            card(&mut cols[0], &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Сводка", "Summary"),
                    tr(lang, "локально, без запроса", "local, no request"),
                );
                kv_wide(
                    ui,
                    &p,
                    tr(lang, "Строк", "Lines"),
                    &config_lines.to_string(),
                );
                kv_wide(
                    ui,
                    &p,
                    tr(lang, "Символов", "Characters"),
                    &compact_int(config_chars as u64),
                );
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
                    tr(lang, "Несохранённых правок", "Unsaved edits"),
                    if self.config.dirty {
                        tr(lang, "есть", "yes")
                    } else {
                        tr(lang, "нет", "no")
                    },
                );
            });
            card(&mut cols[1], &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Применение", "Apply"),
                    "config_get / config_set",
                );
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
                ] {
                    ui.horizontal(|ui| {
                        dot(ui, p.faint, 3.0);
                        ui.label(RichText::new(text).size(10.5).color(p.dim));
                    });
                }
            });
        });
        if let Some(action) = pending {
            self.dispatch_action(action);
        }
    }

    fn settings(&mut self, ui: &mut Ui) {
        let p = self.palette;
        let mut refresh = false;
        let lang_before = self.prefs.lang;
        headline(
            ui,
            &p,
            tr(self.prefs.lang, "Настройки", "Settings"),
            tr(
                self.prefs.lang,
                "интерфейс, API и сведения о сборке",
                "interface, API and build information",
            ),
            self.mode(),
            self.prefs.lang,
        );
        ui.add_space(8.0);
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
        let mut prefs_lang = lang;
        let autostart_state = self.autostart_status();
        let autostart_error = self.autostart_error.clone();
        let mut autostart_toggle = None;
        ui.columns(2, |cols| {
            card(&mut cols[0], &p, |ui| {
                ui.set_min_width(ui.available_width());
                ui.set_min_height(292.0);
                section(
                    ui,
                    &p,
                    tr(lang, "Интерфейс", "Interface"),
                    tr(lang, "локальные настройки", "local preferences"),
                );
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(tr(lang, "Язык", "Language"))
                            .size(11.5)
                            .color(p.dim),
                    );
                    ui.selectable_value(&mut prefs_lang, Lang::Ru, "RU");
                    ui.selectable_value(&mut prefs_lang, Lang::En, "EN");
                });
                ui.add_space(4.0);
                ui.checkbox(
                    &mut self.auto_refresh,
                    tr(lang, "Автообновление снимка", "Auto-refresh snapshot"),
                );
                ui.add_space(4.0);
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(tr(lang, "Интервал", "Interval"))
                            .size(11.5)
                            .color(p.dim),
                    );
                    for seconds in [1_u64, 3, 5, 10, 30, 60] {
                        let label = format!("{seconds} {}", tr(lang, "с", "s"));
                        if ui
                            .add_enabled(
                                self.auto_refresh,
                                egui::Button::selectable(
                                    self.prefs.refresh_s == seconds,
                                    label,
                                ),
                            )
                            .clicked()
                        {
                            self.prefs.refresh_s = seconds;
                        }
                    }
                    ui.add_space(6.0);
                    if ui
                        .small_button(tr(lang, "Обновить", "Refresh"))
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
                ui.add_space(4.0);
                ui.checkbox(
                    &mut self.logs.follow,
                    tr(lang, "Прокручивать журнал к хвосту", "Follow log tail"),
                );
                ui.add_space(8.0);
                ui.separator();
                ui.add_space(4.0);
                ui.label(
                    RichText::new(tr(lang, "Автозапуск", "Autostart"))
                        .size(11.5)
                        .color(p.dim),
                );
                if autostart_state.supported {
                    let mut enabled = autostart_state.enabled;
                    if ui
                        .checkbox(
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
                } else {
                    let mut unavailable = false;
                    ui.add_enabled(
                        false,
                        egui::Checkbox::new(
                            &mut unavailable,
                            tr(
                                lang,
                                "Запускать rust-router при входе",
                                "Start rust-router at login",
                            ),
                        ),
                    )
                    .on_hover_text(tr(
                        lang,
                        "нужен --stack-script; автозапуск не настроен",
                        "requires --stack-script; autostart is not configured",
                    ));
                    ui.label(
                        RichText::new(tr(
                            lang,
                            "лаунчер не настроен; запустите панель с --stack-script",
                            "launcher not configured; start the panel with --stack-script",
                        ))
                        .size(10.0)
                        .color(p.faint),
                    );
                }
                if autostart_state.supported {
                    ui.label(
                        RichText::new(&autostart_state.detail)
                            .size(10.0)
                            .color(p.faint),
                    );
                }
                if let Some(err) = &autostart_error {
                    ui.label(RichText::new(err).size(10.0).color(p.err));
                }
            });
            card(&mut cols[1], &p, |ui| {
                ui.set_min_width(ui.available_width());
                ui.set_min_height(292.0);
                section(
                    ui,
                    &p,
                    tr(lang, "API", "API"),
                    tr(lang, "источник данных панели", "panel data source"),
                );
                kv_wide(ui, &p, tr(lang, "Режим", "Mode"), mode_label);
                kv_wide(ui, &p, tr(lang, "Адрес API", "Endpoint"), &endpoint);
                kv_wide(
                    ui,
                    &p,
                    tr(lang, "Токен", "Bearer token"),
                    if token_configured {
                        tr(lang, "задан (не показывается)", "configured (not displayed)")
                    } else {
                        tr(lang, "не задан", "missing")
                    },
                );
                kv_wide(ui, &p, tr(lang, "SSE", "SSE"), &events_label);
                if is_live {
                    kv_wide(
                        ui,
                        &p,
                        tr(lang, "Попытка", "Attempt"),
                        &format!(
                            "{} · retry {}s",
                            conn_attempt, conn_retry_s
                        ),
                    );
                }
                kv_wide(ui, &p, tr(lang, "Возраст снимка", "Snapshot age"), &snapshot_age);
                if !conn_detail.is_empty() {
                    kv_wide(ui, &p, tr(lang, "Ошибка SSE", "SSE error"), &truncate_text(&conn_detail, 160));
                }
                if !last_error.is_empty() {
                    kv_wide(ui, &p, tr(lang, "Последняя ошибка", "Last error"), &truncate_text(&last_error, 160));
                }
                if let Some(snap) = &self.snap {
                    kv_wide(
                        ui,
                        &p,
                        tr(lang, "Снимок", "Snapshot"),
                        &format!(
                            "{} ({} {})",
                            format_clock_ms(snap.generated_at_ms),
                            snap.providers.len(),
                            tr(lang, "провайдеров", "providers")
                        ),
                    );
                    kv_wide(ui, &p, tr(lang, "Версия", "Version"), &snap.app_version);
                }
                ui.add_space(6.0);
                ui.label(
                    RichText::new(tr(
                        lang,
                            "HTTP: snapshot · SSE · POST actions; сеть в tokio-потоке.",
                            "HTTP: snapshot · SSE · POST actions; network on a tokio thread.",
                    ))
                    .size(11.5)
                    .color(p.dim),
                );
                ui.add_space(2.0);
                ui.label(
                    RichText::new(tr(
                        lang,
                        "URL/токен: --ui-url/--ui-token или RR_UI_URL/RR_UI_TOKEN; токен никогда не печатается.",
                        "URL/token: --ui-url/--ui-token or RR_UI_URL/RR_UI_TOKEN; the token is never printed.",
                    ))
                    .size(11.0)
                    .color(p.dim),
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
        ui.add_space(10.0);
        ui.columns(3, |cols| {
            card(&mut cols[0], &p, |ui| {
                ui.set_min_width(ui.available_width());
                ui.set_min_height(192.0);
                section(
                    ui,
                    &p,
                    tr(lang, "Папка конфигурации", "Config folder"),
                    tr(lang, "wrouter data root", "wrouter data root"),
                );
                let data_root = self
                    .snap
                    .as_ref()
                    .map(|snap| snap.settings.data_root.clone())
                    .unwrap_or_else(|| "—".to_owned());
                kv(ui, &p, "data-root", &data_root);
                kv(
                    ui,
                    &p,
                    tr(lang, "Конфиг", "Config"),
                    "config.yaml",
                );
                kv(
                    ui,
                    &p,
                    tr(lang, "Состояние", "State"),
                    "state.db · logs",
                );
                ui.add_space(4.0);
                if ui
                    .add_sized(
                        [300.0, 26.0],
                        Button::new(tr(
                            lang,
                            "Открыть папку конфигурации",
                            "Open config folder",
                        )),
                    )
                    .clicked()
                {
                    self.dispatch_pool(PoolAction::OpenConfigDir);
                }
                if let Some(status) = &self.pool.action_status {
                    ui.label(RichText::new(&status.text).size(10.5).color(if status.ok {
                        p.dim
                    } else {
                        p.err
                    }));
                } else {
                    ui.label(
                        RichText::new(tr(
                            lang,
                            "откроет папку, с которой запущен wrouter",
                            "opens the folder the wrouter daemon was started with",
                        ))
                        .size(10.5)
                        .color(p.faint),
                    );
                }
            });
            card(&mut cols[1], &p, |ui| {
                ui.set_min_width(ui.available_width());
                ui.set_min_height(192.0);
                section(
                    ui,
                    &p,
                    tr(lang, "Сервер", "Server"),
                    tr(lang, "снимок настроек rust-router", "rust-router settings snapshot"),
                );
                if let Some(snap) = &self.snap {
                    let s = &snap.settings;
                    kv(ui, &p, "data-root", &s.data_root);
                    kv(ui, &p, "gateway", &s.gateway_addr);
                    kv(ui, &p, "admin/UI", &s.admin_addr);
                    kv(ui, &p, "pool", &s.pool_addr);
                    kv(
                        ui,
                        &p,
                        tr(lang, "Хранение логов", "Log retention"),
                        &format!("{} {}", s.log_retention_days, tr(lang, "дней", "days")),
                    );
                    kv(ui, &p, "build", &s.build);
                } else {
                    ui.label(tr(lang, "нет снимка", "no snapshot"));
                }
            });
            card(&mut cols[2], &p, |ui| {
                ui.set_min_width(ui.available_width());
                ui.set_min_height(192.0);
                section(
                    ui,
                    &p,
                    tr(lang, "О программе", "About"),
                    tr(lang, "нативная оболочка", "native shell"),
                );
                kv(ui, &p, "rr-ui", UI_VERSION);
                kv(ui, &p, "eframe", EFRAME_VERSION);
                kv(ui, &p, "egui", EGUI_VERSION);
                kv(ui, &p, "wry/webview", tr(lang, "не используется", "not used"));
                ui.add_space(6.0);
                ui.label(
                    RichText::new(tr(
                        lang,
                        "Панель рисуется egui; Wails-биндингов нет. Один процесс сможет поднять оба демона.",
                        "The panel is drawn by egui; no Wails bindings. One process can later host both daemons.",
                    ))
                    .size(10.5)
                    .color(p.faint),
                );
                // Destructive maintenance belongs on the Logs tab, which has
                // its own armed clear action. A second clear button in About
                // made the card look like a danger zone by accident.
            });
        });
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
        let mut edit_saved = false;
        let mut edit_cancelled = false;
        let mut begin_edit = false;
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
        ui.label(
            mono(
                &format!("AI-ROUTER · {}", tr(lang, "ПРОВАЙДЕР", "PROVIDER")),
                9.5,
                p.accent,
            )
            .strong(),
        );
        ui.add_space(4.0);
        if keys_form
            .as_ref()
            .is_none_or(|form| form.provider != provider.name)
        {
            keys_form = Some(ProviderKeysForm {
                provider: provider.name.clone(),
                add_text: String::new(),
            });
        }
        let book_reason = snap.unavailable_for("book");
        let mut test_model =
            if self.model_test_provider == provider.name && !self.model_test_model.is_empty() {
                self.model_test_model.clone()
            } else {
                provider.model_ids().first().cloned().unwrap_or_default()
            };
        ui.horizontal(|ui| {
            if ui
                .button(
                    RichText::new(format!("‹ {}", tr(lang, "Провайдеры", "Providers"))).size(12.0),
                )
                .clicked()
            {
                back = true;
            }
            ui.add_space(8.0);
            ui.label(
                RichText::new(&provider.name)
                    .size(20.0)
                    .strong()
                    .color(p.text),
            );
            provider_state_chip(ui, &p, lang, provider.state);
            badge(ui, &p, &provider.kind, p.info);
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                let mode = self.mode();
                outline_pill(
                    ui,
                    &p,
                    mode_badge(mode, lang),
                    if mode == ApiMode::Mock { p.info } else { p.ok },
                );
                ui.add_space(8.0);
                if ui
                    .button(tr(lang, "Изменить провайдера", "Edit provider"))
                    .clicked()
                {
                    begin_edit = true;
                }
            });
        });
        ui.add_space(2.0);
        ui.label(
            RichText::new(&provider.base_url)
                .size(11.0)
                .monospace()
                .color(p.faint),
        );
        if begin_edit {
            edit = Some(ProviderEdit {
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
            });
        }
        if let Some(form) = edit.as_mut().filter(|form| form.name == provider.name) {
            card(ui, &p, |ui| {
                section(
                    ui,
                    &p,
                    tr(lang, "Конфигурация", "Configuration"),
                    tr(
                        lang,
                        "ключи не меняются этой формой",
                        "keys are preserved by this form",
                    ),
                );
                egui::Grid::new("provider-edit")
                    .num_columns(4)
                    .spacing([12.0, 6.0])
                    .show(ui, |ui| {
                        ui.label(tr(lang, "base_url", "base_url"));
                        ui.add(
                            egui::TextEdit::singleline(&mut form.base_url)
                                .desired_width(360.0)
                                .font(egui::TextStyle::Monospace),
                        );
                        ui.label(tr(lang, "Транспорт", "Transport"));
                        ui.horizontal(|ui| {
                            for mode in ["direct", "gate"] {
                                ui.selectable_value(&mut form.transport, mode.to_owned(), mode);
                            }
                        });
                        ui.end_row();
                        ui.label(tr(lang, "Модели", "Models"));
                        ui.add(
                            egui::TextEdit::singleline(&mut form.models)
                                .desired_width(360.0)
                                .hint_text(tr(
                                    lang,
                                    "через запятую; пусто = wildcard",
                                    "comma separated; empty = wildcard",
                                )),
                        );
                        ui.label(tr(lang, "Прокси", "Proxy"));
                        ui.add(
                            egui::TextEdit::singleline(&mut form.proxy)
                                .desired_width(240.0)
                                .hint_text("http://127.0.0.1:port")
                                .font(egui::TextStyle::Monospace),
                        );
                        ui.end_row();
                        ui.label("timeout_s");
                        let timeout =
                            ui.add(egui::DragValue::new(&mut form.timeout_s).range(1..=3600));
                        name_widget(&timeout, egui::accesskit::Role::SpinButton, "timeout_s");
                        ui.label("auth_mode");
                        let auth = egui::ComboBox::from_id_salt("provider-auth-mode")
                            .selected_text(&form.auth_mode)
                            .show_ui(ui, |ui| {
                                for mode in ["bearer", "header", "none", "public"] {
                                    ui.selectable_value(&mut form.auth_mode, mode.to_owned(), mode);
                                }
                            });
                        name_widget(&auth.response, egui::accesskit::Role::ComboBox, "auth_mode");
                        ui.end_row();
                        ui.label("user_agent");
                        ui.add(
                            egui::TextEdit::singleline(&mut form.user_agent)
                                .desired_width(360.0)
                                .font(egui::TextStyle::Monospace)
                                .hint_text(tr(lang, "пусто = по умолчанию", "empty = default")),
                        );
                        ui.label(tr(lang, "Ответы / Responses", "Responses API"));
                        ui.add(egui::Checkbox::without_text(&mut form.responses_api));
                        ui.end_row();
                        ui.label("responses_models");
                        ui.add(
                            egui::TextEdit::singleline(&mut form.responses_models)
                                .desired_width(360.0)
                                .hint_text("muse-spark, …"),
                        );
                        ui.end_row();
                        ui.label(tr(lang, "Синхронизация", "Sync"));
                        ui.checkbox(
                            &mut form.sync_prune,
                            tr(lang, "удалить исчезнувшие", "prune missing"),
                        );
                        ui.label("");
                        ui.label("");
                        ui.end_row();
                    });
                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    if ui
                        .button(tr(lang, "Сохранить", "Save"))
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
                    if ui.button(tr(lang, "Отмена", "Cancel")).clicked() {
                        edit_cancelled = true;
                    }
                    let label = if form.confirm_delete {
                        tr(lang, "Точно удалить?", "Confirm delete")
                    } else {
                        tr(lang, "Удалить", "Delete")
                    };
                    if ui.button(RichText::new(label).color(p.err)).clicked() {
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
        }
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
                p.accent,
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
        card(ui, &p, |ui| {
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
            let rows: Vec<&crate::model::HealthRow> = snap
                .health
                .iter()
                .filter(|row| row.name.is_empty() || row.name == provider.name)
                .collect();
            if rows.is_empty() {
                ui.label(
                    RichText::new(tr(
                        lang,
                        "проб ещё не было — нажмите «Проверить сейчас»",
                        "no probes yet — run a healthcheck",
                    ))
                    .size(10.5)
                    .color(p.warn),
                );
            } else {
                ScrollArea::horizontal()
                    .id_salt("provider-healthcheck-scroll")
                    .auto_shrink([false, true])
                    .show(ui, |ui| {
                        egui::Grid::new("provider-healthcheck-grid")
                            .num_columns(6)
                            .spacing([12.0, 5.0])
                            .striped(true)
                            .show(ui, |ui| {
                                table_head(
                                    ui,
                                    &p,
                                    &[
                                        tr(lang, "Провайдер", "Provider"),
                                        tr(lang, "Маршрут", "Route"),
                                        tr(lang, "Итог", "Status"),
                                        "HTTP",
                                        "ms",
                                        tr(lang, "Ошибка", "Error"),
                                    ],
                                );
                                for row in rows {
                                    ui.label(mono(&row.name, 10.0, p.text));
                                    ui.label(mono(
                                        &if row.route.is_empty() {
                                            row.channel_type.clone()
                                        } else {
                                            row.route.clone()
                                        },
                                        10.0,
                                        p.dim,
                                    ));
                                    ui.label(
                                        RichText::new(if row.ok {
                                            tr(lang, "ok", "ok")
                                        } else {
                                            tr(lang, "fail", "fail")
                                        })
                                        .size(10.0)
                                        .color(if row.ok { p.ok } else { p.err }),
                                    );
                                    ui.label(mono(&row.http.to_string(), 10.0, p.dim));
                                    ui.label(mono(&row.latency_ms.to_string(), 10.0, p.dim));
                                    ui.label(
                                        RichText::new(truncate_text(&row.last_err, 90))
                                            .size(10.0)
                                            .color(if row.last_err.is_empty() {
                                                p.faint
                                            } else {
                                                p.err
                                            }),
                                    )
                                    .on_hover_text(&row.last_err);
                                    ui.end_row();
                                }
                            });
                    });
            }
        });
        ui.add_space(10.0);
        card(ui, &p, |ui| {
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
            egui::Grid::new("provider-health")
                .num_columns(2)
                .spacing([14.0, 6.0])
                .striped(true)
                .show(ui, |ui| {
                    ui.label(tr(lang, "Breaker", "Breaker"));
                    let (color, label) = match provider.breaker.as_str() {
                        "closed" => (p.ok, "closed"),
                        "half_open" => (p.warn, "half-open"),
                        "open" => (p.err, "open"),
                        other => (p.faint, other),
                    };
                    ui.horizontal(|ui| {
                        badge(ui, &p, label, color);
                        ui.label(
                            RichText::new(format!(
                                "{} {}",
                                provider.breaker_failures,
                                tr(lang, "подряд ошибок", "consecutive failures")
                            ))
                            .size(10.5)
                            .color(p.dim),
                        );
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
                    });
                    ui.end_row();
                    ui.label(tr(lang, "Последняя ошибка", "Last error"));
                    ui.label(
                        RichText::new(if provider.last_err.is_empty() {
                            "—".to_owned()
                        } else {
                            truncate_text(&provider.last_err, 160)
                        })
                        .size(10.5)
                        .color(if provider.last_err.is_empty() {
                            p.faint
                        } else {
                            p.err
                        }),
                    )
                    .on_hover_text(&provider.last_err);
                    ui.end_row();
                    ui.label(tr(lang, "Выключенные модели", "Disabled models"));
                    ui.horizontal_wrapped(|ui| {
                        for model in &provider.disabled_models {
                            badge(ui, &p, model, p.err);
                        }
                        if provider.disabled_models.is_empty() {
                            ui.label(RichText::new("—").size(10.5).color(p.faint));
                        }
                    });
                    ui.end_row();
                });
        });
        ui.add_space(10.0);
        card(ui, &p, |ui| {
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
            });
            ScrollArea::horizontal()
                .id_salt("provider-keys-scroll")
                .auto_shrink([false, true])
                .show(ui, |ui| {
                    ui.set_min_width(920.0);
                    egui::Grid::new("provider-keys")
                        .num_columns(10)
                        .spacing([10.0, 6.0])
                        .striped(true)
                        .show(ui, |ui| {
                            table_head(
                                ui,
                                &p,
                                &[
                                    tr(lang, "Ключ", "Key"),
                                    "ID",
                                    tr(lang, "Вкл", "On"),
                                    tr(lang, "Дефолт", "Default"),
                                    tr(lang, "Здоровье", "Health"),
                                    tr(lang, "Пауза", "Backoff"),
                                    tr(lang, "Прокси", "Proxy"),
                                    tr(lang, "Запросы / ошибки", "Requests / errors"),
                                    tr(lang, "Последний", "Last used"),
                                    tr(lang, "Тест", "Test"),
                                ],
                            );
                            for key in &provider.keys {
                                ui.label(mono(&key.masked, 10.5, p.dim));
                                let id = truncate_text(&key.id, 12);
                                ui.label(mono(&id, 10.0, p.faint)).on_hover_text(&key.id);
                                let mut enabled = key.enabled;
                                if ui
                                    .add(egui::Checkbox::without_text(&mut enabled))
                                    .on_hover_text(tr(
                                        lang,
                                        "включён в ротацию ключей",
                                        "included in key rotation",
                                    ))
                                    .changed()
                                {
                                    pending = Some(UiAction::SetProviderKeyEnabled {
                                        provider: provider.name.clone(),
                                        key_id: key.id.clone(),
                                        enabled,
                                    });
                                }
                                let star = egui::Button::new(
                                    RichText::new(tr(lang, "дефолт", "default"))
                                        .size(10.0)
                                        .color(if key.default { p.warn } else { p.faint }),
                                )
                                .frame(false);
                                if ui
                                    .add_enabled(key.enabled, star)
                                    .on_hover_text(tr(
                                        lang,
                                        "сделать ключом по умолчанию (пробуется первым)",
                                        "make this the default key (tried first)",
                                    ))
                                    .clicked()
                                {
                                    pending = Some(UiAction::SetProviderKeyDefault {
                                        provider: provider.name.clone(),
                                        key_id: key.id.clone(),
                                    });
                                }
                                let health = if !key.health_available {
                                    (p.faint, "unknown")
                                } else if key.healthy {
                                    (p.ok, "healthy")
                                } else {
                                    (p.err, "unhealthy")
                                };
                                ui.label(RichText::new(health.1).size(10.0).color(health.0));
                                let backoff = if key.backoff_secs > 0 {
                                    format!("{}s", key.backoff_secs)
                                } else if key.backoff_until_ms > 0 {
                                    format!(
                                        "{}s",
                                        (key.backoff_until_ms - snap.generated_at_ms).max(0) / 1000
                                    )
                                } else {
                                    "—".to_owned()
                                };
                                ui.label(mono(&backoff, 10.0, p.dim))
                                    .on_hover_text(format!("failures: {}", key.failures));
                                // A disabled text field here looked editable and
                                // swallowed 120 px of the row; this build never
                                // applies a per-key proxy, so print its value and
                                // leave the control in the provider form.
                                ui.label(
                            RichText::new(if key.proxy.is_empty() {
                                "—".to_owned()
                            } else {
                                truncate_text(&key.proxy, 22)
                            })
                            .size(10.0)
                            .monospace()
                            .color(if key.proxy.is_empty() { p.faint } else { p.dim }),
                        )
                        .on_hover_text(tr(
                            lang,
                            "прокси на ключ не применяется этой сборкой; задайте прокси провайдера",
                            "per-key proxy is not applied by this build; set the provider proxy",
                        ));
                                ui.label(
                                    RichText::new(format!(
                                        "{} / {}",
                                        compact_int(key.requests),
                                        compact_int(key.errors)
                                    ))
                                    .size(10.5)
                                    .monospace()
                                    .color(if key.errors > 0 { p.err } else { p.dim }),
                                );
                                let last = key
                                    .last_used_ms
                                    .map(|ts| format_age(snap.generated_at_ms, ts))
                                    .unwrap_or_else(|| "—".to_owned());
                                ui.label(mono(&last, 10.5, p.dim));
                                if ui
                                    .small_button(tr(lang, "Тест", "Test"))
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
                                ui.end_row();
                            }
                            if provider.keys.is_empty() {
                                ui.label(tr(
                                    lang,
                                    "у провайдера нет API-ключей",
                                    "provider has no API keys",
                                ));
                                ui.end_row();
                            }
                        });
                });
            ui.add_space(8.0);
            ui.label(
                RichText::new(tr(lang, "Добавить ключи", "Add keys"))
                    .size(11.0)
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
                    .add_enabled(
                        !parsed.is_empty(),
                        egui::Button::new(tr(lang, "Добавить ключи", "Add keys")),
                    )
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
                    .size(10.0)
                    .color(p.faint),
                );
            });
        });
        ui.add_space(10.0);
        card(ui, &p, |ui| {
            let enabled_count = provider
                .models_all
                .iter()
                .filter(|model| model.enabled)
                .count();
            section(
                ui,
                &p,
                tr(lang, "Модели", "Models"),
                &if provider.models_all.is_empty() {
                    format!(
                        "{} {}",
                        provider.models.len(),
                        tr(lang, "доступно", "available")
                    )
                } else {
                    format!(
                        "{enabled_count}/{} {}",
                        provider.models_all.len(),
                        tr(lang, "включено", "enabled")
                    )
                },
            );
            if provider.models_all.is_empty() {
                ui.horizontal_wrapped(|ui| {
                    for model in &provider.models {
                        badge(ui, &p, model, p.accent);
                    }
                    if provider.models.is_empty() {
                        ui.label(RichText::new(tr(lang, "wildcard", "wildcard")).color(p.dim));
                    }
                });
                ui.label(
                    RichText::new(tr(
                        lang,
                        "models_all не пришёл от демона: доступен только список моделей; переключение — после sync_provider_models",
                        "models_all was not returned: only the model list is available; toggles need sync_provider_models",
                    ))
                    .size(10.0)
                    .color(p.warn),
                );
            } else {
                ScrollArea::vertical()
                    .id_salt("provider-models-scroll")
                    .max_height(280.0)
                    .auto_shrink([false, true])
                    .show(ui, |ui| {
                        egui::Grid::new("provider-models-grid")
                            .num_columns(3)
                            .spacing([14.0, 5.0])
                            .striped(true)
                            .show(ui, |ui| {
                                table_head(
                                    ui,
                                    &p,
                                    &[
                                        tr(lang, "Модель", "Model"),
                                        tr(lang, "Включена", "Enabled"),
                                        tr(lang, "Reasoning", "Reasoning"),
                                    ],
                                );
                                for entry in &provider.models_all {
                                    let mut enabled = entry.enabled;
                                    ui.label(mono(&entry.id, 10.5, p.text));
                                    if ui
                                        .add(egui::Checkbox::without_text(&mut enabled))
                                        .on_hover_text(tr(
                                            lang,
                                            "set_model_enabled",
                                            "set_model_enabled",
                                        ))
                                        .changed()
                                    {
                                        pending = Some(UiAction::SetModelEnabled {
                                            provider: provider.name.clone(),
                                            model: entry.id.clone(),
                                            enabled,
                                        });
                                    }
                                    let current = provider
                                        .model_reasoning
                                        .get(&entry.id)
                                        .map(String::as_str)
                                        .unwrap_or("");
                                    let mut selected = current.to_owned();
                                    let reasoning = egui::ComboBox::from_id_salt((
                                        "model-reasoning",
                                        provider.name.as_str(),
                                        entry.id.as_str(),
                                    ))
                                    .width(110.0)
                                    .selected_text(if selected.is_empty() {
                                        "default"
                                    } else {
                                        selected.as_str()
                                    })
                                    .show_ui(ui, |ui| {
                                        for effort in
                                            ["", "off", "low", "medium", "high", "max", "xhigh"]
                                        {
                                            ui.selectable_value(
                                                &mut selected,
                                                effort.to_owned(),
                                                if effort.is_empty() { "default" } else { effort },
                                            );
                                        }
                                    });
                                    name_widget(
                                        &reasoning.response,
                                        egui::accesskit::Role::ComboBox,
                                        format!("reasoning {}", entry.id),
                                    );
                                    if selected != current {
                                        pending = Some(UiAction::SetModelReasoning {
                                            provider: provider.name.clone(),
                                            model: entry.id.clone(),
                                            effort: selected,
                                        });
                                    }
                                    ui.end_row();
                                }
                            });
                    });
            }
            ui.add_space(6.0);
            ui.horizontal(|ui| {
                let prune_id =
                    ui.make_persistent_id(("provider-model-prune", provider.name.as_str()));
                let mut prune = ui.data(|data| data.get_temp::<bool>(prune_id).unwrap_or(false));
                if ui
                    .checkbox(&mut prune, tr(lang, "удалить исчезнувшие", "prune missing"))
                    .changed()
                {
                    ui.data_mut(|data| data.insert_temp(prune_id, prune));
                }
                if ui
                    .button(tr(lang, "Синхронизировать модели", "Sync models"))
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
                        ui.label(RichText::new(&result.1).size(10.0).color(if result.2 {
                            p.ok
                        } else {
                            p.err
                        }));
                    }
                }
            });
            ui.add_space(10.0);
            ui.label(RichText::new("EGRESS").size(9.5).color(p.faint));
            ui.label(mono(&provider.egress, 12.0, p.text));
            ui.add_space(10.0);
            ui.horizontal(|ui| {
                if ui
                    .button(tr(lang, "Проверить провайдера", "Test provider"))
                    .clicked()
                {
                    pending = Some(UiAction::TestProvider {
                        name: provider.name.clone(),
                    });
                }
                let reload = ui.add_enabled(
                    book_reason.is_none(),
                    Button::new(tr(lang, "Перечитать книгу", "Reload book")),
                );
                if reload.clicked() {
                    pending = Some(UiAction::ReloadBook);
                }
                if let Some(reason) = book_reason {
                    reload.on_hover_text(reason);
                }
            });
            if let Some(reason) = book_reason {
                ui.label(
                    RichText::new(truncate_text(reason, 120))
                        .size(10.0)
                        .color(p.warn),
                );
            }
        });
        ui.add_space(10.0);
        card(ui, &p, |ui| {
            section(
                ui,
                &p,
                tr(lang, "Живой тест модели", "Live model test"),
                tr(
                    lang,
                    "реальный chat-completion через роутер",
                    "a real chat completion through the router",
                ),
            );
            ui.horizontal(|ui| {
                let models = provider.model_ids();
                if models.is_empty() {
                    ui.label(
                        RichText::new(tr(lang, "нет включённых моделей", "no enabled models"))
                            .size(10.5)
                            .color(p.warn),
                    );
                } else {
                    let combo = egui::ComboBox::from_id_salt("provider-model-test")
                        .selected_text(if test_model.is_empty() {
                            models[0].as_str()
                        } else {
                            test_model.as_str()
                        })
                        .show_ui(ui, |ui| {
                            for model in &models {
                                ui.selectable_value(&mut test_model, model.clone(), model);
                            }
                        });
                    name_widget(
                        &combo.response,
                        egui::accesskit::Role::ComboBox,
                        "test_model",
                    );
                }
                let test = ui.add_enabled(
                    !test_model.is_empty(),
                    Button::new(tr(lang, "Тест модели", "Test model")),
                );
                if test.clicked() {
                    pending = Some(UiAction::ModelTest {
                        provider: provider.name.clone(),
                        model: test_model.clone(),
                        prompt: "ping".to_owned(),
                        max_tokens: 32,
                    });
                }
                if provider.name == "deepai-code"
                    && ui
                        .button(tr(lang, "Войти в DeepAI", "DeepAI sign-in"))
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
            if let Some(outcome) = self
                .model_test_result
                .as_ref()
                .filter(|outcome| outcome.provider == provider.name)
            {
                let color = if outcome.ok { p.ok } else { p.err };
                ui.label(
                    RichText::new(format!(
                        "{} · HTTP {} · {} ms",
                        outcome.model, outcome.status, outcome.ms
                    ))
                    .size(10.5)
                    .monospace()
                    .color(color),
                );
                if !outcome.preview.is_empty() {
                    ui.label(
                        RichText::new(truncate_text(&outcome.preview, 240))
                            .size(10.5)
                            .color(p.dim),
                    );
                }
                if !outcome.error.is_empty() {
                    ui.label(
                        RichText::new(truncate_text(&outcome.error, 240))
                            .size(10.0)
                            .monospace()
                            .color(p.err),
                    );
                }
            }
        });
        ui.add_space(10.0);
        card(ui, &p, |ui| {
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
                if shown >= 10 {
                    break;
                }
            }
            if shown == 0 {
                ui.label(RichText::new(tr(lang, "нет записей", "no entries")).color(p.faint));
            }
        });
        if back {
            self.screen = Screen::Providers;
        }
        self.provider_edit = if edit_saved || edit_cancelled {
            None
        } else {
            edit
        };
        self.provider_keys_form = keys_form;
        self.model_test_provider = provider.name.clone();
        self.model_test_model = test_model;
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
        Screen::Pool => "screen-pool",
        Screen::Logs => "screen-logs",
        Screen::Settings => "screen-settings",
        Screen::Network => "screen-network",
        Screen::Usage => "screen-usage",
        Screen::Combos => "screen-combos",
        Screen::Config => "screen-config",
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
        let fill = color.gamma_multiply(0.12);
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

fn mini_stat(ui: &mut Ui, p: &Palette, label: &str, value: &str) {
    ui.vertical(|ui| {
        ui.label(RichText::new(label).size(8.5).monospace().color(p.faint));
        ui.label(RichText::new(value).size(12.0).monospace().color(p.text));
    });
}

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
        card(&mut cols[0], &p, |ui| {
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
        card(&mut cols[1], &p, |ui| {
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
        if base == JournalLevel::Ok && row.ttfb_ms > 0 {
            if self
                .slow_ttfb_ms
                .is_some_and(|threshold| row.ttfb_ms as u64 > threshold)
            {
                return JournalLevel::Warn;
            }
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
                    let present = ordered
                        .iter()
                        .any(|row| thresholds.level(row) == level);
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
            painter.rect_filled(
                egui::Rect::from_min_max(
                    egui::pos2(x + 1.0, plot.bottom() - height),
                    egui::pos2(x + bar_width - 1.0, plot.bottom()),
                ),
                CornerRadius::same(1),
                journal_color(thresholds.level(row), p).gamma_multiply(0.78),
            );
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
    Proxies,
    Journal,
    Settings,
    Network,
    Usage,
    Combos,
    Config,
}

fn nav_icon(screen: Screen) -> NavIcon {
    match screen {
        Screen::Home => NavIcon::Home,
        Screen::Providers | Screen::ProviderDetail => NavIcon::Providers,
        Screen::Keys => NavIcon::Key,
        Screen::Pool => NavIcon::Proxies,
        Screen::Logs => NavIcon::Journal,
        Screen::Settings => NavIcon::Settings,
        Screen::Network => NavIcon::Network,
        Screen::Usage => NavIcon::Usage,
        Screen::Combos => NavIcon::Combos,
        Screen::Config => NavIcon::Config,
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
        egui::Id::new(("nav-hover", label)),
        response.hovered() && !selected,
        0.15,
    );
    let rail = ui.ctx().animate_bool_with_time(
        egui::Id::new(("nav-rail", label)),
        selected || response.hovered(),
        0.18,
    );
    let shift = egui::vec2(4.0 * hover, -1.0 * hover);
    let painter = ui.painter();
    if selected {
        painter.rect_filled(
            rect,
            CornerRadius::same(12),
            Color32::from_rgb(0x33, 0x0d, 0x10),
        );
        painter.rect_stroke(
            rect,
            CornerRadius::same(12),
            Stroke::new(1.0, Color32::from_rgb(0x43, 0x43, 0x4b)),
            StrokeKind::Inside,
        );
    } else if hover > 0.0 {
        painter.rect_filled(
            rect,
            CornerRadius::same(12),
            p.panel_alt.gamma_multiply(hover),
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
        NavIcon::Network => {
            painter.circle_stroke(egui::pos2(l + 4.0, t + 4.0), 2.0, s);
            painter.circle_stroke(egui::pos2(r - 4.0, t + 4.0), 2.0, s);
            painter.circle_stroke(egui::pos2(c.x, b - 3.0), 2.0, s);
            painter.line_segment(
                [egui::pos2(l + 5.0, t + 5.0), egui::pos2(c.x - 1.0, b - 4.0)],
                Stroke::new(1.0, color),
            );
            painter.line_segment(
                [egui::pos2(r - 5.0, t + 5.0), egui::pos2(c.x + 1.0, b - 4.0)],
                Stroke::new(1.0, color),
            );
            painter.line_segment(
                [egui::pos2(l + 6.0, t + 4.0), egui::pos2(r - 6.0, t + 4.0)],
                Stroke::new(1.0, color),
            );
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
        NavIcon::Proxies => {
            let top = c.y - 3.0;
            painter.line_segment([egui::pos2(r - 2.0, top), egui::pos2(l + 2.0, top)], s);
            painter.line_segment(
                [egui::pos2(l + 2.0, top), egui::pos2(l + 5.0, top - 2.6)],
                s,
            );
            painter.line_segment(
                [egui::pos2(l + 2.0, top), egui::pos2(l + 5.0, top + 2.6)],
                s,
            );
            let bottom = c.y + 3.0;
            painter.line_segment(
                [egui::pos2(l + 2.0, bottom), egui::pos2(r - 2.0, bottom)],
                s,
            );
            painter.line_segment(
                [
                    egui::pos2(r - 2.0, bottom),
                    egui::pos2(r - 5.0, bottom - 2.6),
                ],
                s,
            );
            painter.line_segment(
                [
                    egui::pos2(r - 2.0, bottom),
                    egui::pos2(r - 5.0, bottom + 2.6),
                ],
                s,
            );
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

/// Graphite instrument backdrop shared by every non-home screen: a vertical
/// gradient, a very sparse diagonal grain and a restrained red bloom at the
/// top right. It is painted before the page content, so cards stay opaque.
fn graphite_backdrop(ui: &mut Ui, p: &Palette) {
    let rect = ui.max_rect();
    let mut mesh = egui::Mesh::default();
    let top = p.paper;
    let bottom = p.bg;
    mesh.colored_vertex(rect.left_top(), top);
    mesh.colored_vertex(rect.right_top(), top);
    mesh.colored_vertex(rect.left_bottom(), bottom);
    mesh.colored_vertex(rect.right_bottom(), bottom);
    mesh.add_triangle(0, 1, 2);
    mesh.add_triangle(1, 3, 2);
    ui.painter().add(egui::Shape::mesh(mesh));
    let glow = egui::pos2(rect.right() - 160.0, rect.top() + 10.0);
    for step in (1..=18).rev() {
        let radius = step as f32 * 14.0;
        let alpha = (2.0 + (18 - step) as f32 * 0.35) as u8;
        ui.painter().circle_filled(
            glow,
            radius,
            Color32::from_rgba_unmultiplied(p.accent.r(), p.accent.g(), p.accent.b(), alpha),
        );
    }
    let grain = Color32::from_rgba_unmultiplied(255, 255, 255, 4);
    let mut x = rect.left() - rect.height();
    let mut i = 0;
    while x < rect.right() {
        let offset = (i * 37 % 23) as f32;
        ui.painter().line_segment(
            [
                egui::pos2(x + offset, rect.bottom()),
                egui::pos2(x + offset + rect.height(), rect.top()),
            ],
            Stroke::new(0.5, grain),
        );
        x += 44.0;
        i += 1;
    }
}

pub(crate) fn headline(
    ui: &mut Ui,
    p: &Palette,
    title: &str,
    sub: &str,
    mode: ApiMode,
    lang: Lang,
) {
    // Every non-overview page carries the same instrument header: mono
    // eyebrow, one large title, a muted description and the same mode badge
    // as Home and Logs. The badge used to appear only on those two pages,
    // which made a demo session look live everywhere else.
    ui.label(
        mono(
            &format!("AI-ROUTER · {}", title.to_uppercase()),
            9.5,
            p.accent,
        )
        .strong(),
    );
    ui.add_space(5.0);
    ui.horizontal(|ui| {
        ui.vertical(|ui| {
            ui.label(RichText::new(title).size(24.0).strong().color(p.text));
            if !sub.is_empty() {
                ui.label(RichText::new(sub).size(11.0).color(p.faint));
            }
        });
        ui.with_layout(Layout::right_to_left(Align::TOP), |ui| {
            outline_pill(
                ui,
                p,
                mode_badge(mode, lang),
                if mode == ApiMode::Mock { p.info } else { p.ok },
            );
        });
    });
    ui.add_space(10.0);
}

/// Headline with one primary action pinned to the title row. The standalone
/// toolbar band that this replaces left a full-width dead strip between the
/// title and the KPI cards.
pub(crate) fn headline_action(
    ui: &mut Ui,
    p: &Palette,
    title: &str,
    sub: &str,
    mode: ApiMode,
    lang: Lang,
    action: &str,
    hint: &str,
) -> bool {
    ui.label(
        mono(
            &format!("AI-ROUTER · {}", title.to_uppercase()),
            9.5,
            p.accent,
        )
        .strong(),
    );
    ui.add_space(5.0);
    let mut clicked = false;
    ui.horizontal(|ui| {
        ui.vertical(|ui| {
            ui.label(RichText::new(title).size(24.0).strong().color(p.text));
            if !sub.is_empty() {
                ui.label(RichText::new(sub).size(11.0).color(p.faint));
            }
        });
        ui.with_layout(Layout::right_to_left(Align::TOP), |ui| {
            outline_pill(
                ui,
                p,
                mode_badge(mode, lang),
                if mode == ApiMode::Mock { p.info } else { p.ok },
            );
            ui.add_space(8.0);
            if ui
                .add(
                    Button::new(RichText::new(action).color(p.bg))
                        .fill(p.accent)
                        .stroke(Stroke::NONE)
                        .min_size(egui::vec2(0.0, 24.0)),
                )
                .on_hover_text(hint)
                .clicked()
            {
                clicked = true;
            }
        });
    });
    ui.add_space(10.0);
    clicked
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

const KEY_COL_NAME: f32 = 104.0;
const KEY_COL_KEY: f32 = 124.0;
const KEY_COL_MODELS: f32 = 176.0;
const KEY_COL_TOKENS: f32 = 140.0;
const KEY_COL_REQS: f32 = 120.0;
const KEY_COL_STATUS: f32 = 76.0;
const KEY_COL_ACTIONS: f32 = 160.0;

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
        ui.label(RichText::new(key).size(11.0).color(p.dim));
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            ui.label(RichText::new(value).size(11.5).monospace().color(p.text));
        });
    });
    ui.add_space(6.0);
}

fn table_head(ui: &mut Ui, p: &Palette, cols: &[&str]) {
    for col in cols {
        ui.label(RichText::new(*col).size(10.0).color(p.faint).strong());
    }
    ui.end_row();
}

/// Header row plus an empty filler column. Keeps zebra stripes reaching the
/// card edge when the real columns already fit and no scrollbar is needed.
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
    let hover_t = ui.ctx().animate_bool_with_time(
        egui::Id::new(("provider-card-hover", provider.name.as_str())),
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
    ui.painter().text(
        egui::pos2(text_left, inner.top() + 1.0),
        egui::Align2::LEFT_TOP,
        &provider.name,
        crate::theme::semibold(13.0),
        p.text,
    );
    let tier = if provider.tier.trim().is_empty() {
        provider.egress.as_str()
    } else {
        provider.tier.as_str()
    };
    ui.painter().text(
        egui::pos2(text_left, inner.top() + 18.0),
        egui::Align2::LEFT_TOP,
        format!("{} · {}", provider.kind, tier),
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
    child.set_clip_rect(rect);
    child.horizontal(|ui| {
        if provider.models.is_empty() {
            provider_pill(ui, p, tr(lang, "wildcard", "wildcard"), p.faint);
        } else {
            // A wide card has room for three pills; the 3-column grid has
            // room for two. Always keep the +N overflow pill visible: the old
            // unconditional take(3) pushed it past the card edge at 1280.
            let limit = if width >= 560.0 { 3 } else { 2 };
            for model in provider.models.iter().take(limit) {
                let disabled = provider.disabled_models.contains(model);
                provider_pill(ui, p, model, if disabled { p.faint } else { p.dim });
            }
            if provider.models.len() > limit {
                provider_pill(
                    ui,
                    p,
                    &format!("+{}", provider.models.len() - limit),
                    p.faint,
                );
            }
        }
    });
    child.horizontal(|ui| {
        let keys_word = match lang {
            Lang::Ru => ru_plural(provider.keys_total as usize, "ключ", "ключа", "ключей"),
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
            Lang::Ru => ru_plural(provider.keys_healthy as usize, "живой", "живых", "живых"),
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
        Lang::Ru => ru_plural(
            provider.errors.max(0) as usize,
            "ошибка",
            "ошибки",
            "ошибок",
        ),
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
    ui.painter().text(
        egui::pos2(inner.left(), inner.bottom()),
        egui::Align2::LEFT_BOTTOM,
        truncate_text(&footer, 46),
        egui::FontId::new(9.5, egui::FontFamily::Monospace),
        p.faint,
    );
    ui.painter().text(
        egui::pos2(inner.right(), inner.bottom()),
        egui::Align2::RIGHT_BOTTOM,
        pct,
        egui::FontId::new(9.5, egui::FontFamily::Monospace),
        if disabled || provider.keys_total == 0 {
            p.faint
        } else if frac >= 0.7 {
            p.ok
        } else if frac > 0.0 {
            p.warn
        } else {
            p.err
        },
    );
}

fn provider_add_tile(ui: &mut Ui, p: &Palette, lang: Lang, width: f32, open_add: &mut bool) {
    let (rect, response) = ui.allocate_exact_size(egui::vec2(width, 140.0), Sense::click());
    let hover = ui.ctx().animate_bool_with_time(
        egui::Id::new("provider-add-hover"),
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
    ui.allocate_ui_with_layout(
        egui::vec2(76.0, 18.0),
        egui::Layout::left_to_right(egui::Align::Center),
        |ui| {
            Frame::new()
                .fill(Color32::TRANSPARENT)
                .stroke(Stroke::new(1.0, p.stroke))
                .corner_radius(CornerRadius::same(9))
                .inner_margin(Margin::symmetric(5, 1))
                .show(ui, |ui| {
                    ui.horizontal(|ui| {
                        dot(ui, color, 2.0);
                        ui.label(RichText::new(text).size(10.0).monospace().color(p.dim));
                    });
                });
        },
    );
}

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

fn job_kind_label(lang: Lang, kind: &str) -> String {
    if lang != Lang::Ru {
        return kind.to_owned();
    }
    match kind.trim().to_ascii_lowercase().as_str() {
        "scan" => "скан".to_owned(),
        "deep_scan" => "глубокий скан".to_owned(),
        "swap_ip" => "смена IP".to_owned(),
        "connect" => "подключение".to_owned(),
        other => other.to_owned(),
    }
}

fn job_message_label(lang: Lang, message: &str) -> String {
    if lang != Lang::Ru {
        return message.to_owned();
    }
    let message = message.trim();
    if let Some(rest) = message.strip_prefix("deep probing ") {
        return format!("глубокая проверка {}", rest.replace("endpoints", "точек"));
    }
    if let Some(rest) = message.strip_prefix("probing ") {
        return format!("проверка {}", rest.replace("endpoints", "точек"));
    }
    message.to_owned()
}

fn pool_errors_banner(
    ui: &mut Ui,
    p: &Palette,
    lang: Lang,
    errors: &[(&'static str, &PoolSectionError)],
) -> bool {
    card(ui, p, |ui| {
        section(
            ui,
            p,
            tr(
                lang,
                "wrouter: разделы недоступны",
                "wrouter: sections unavailable",
            ),
            tr(lang, "честные ошибки, без нулей", "honest errors, no zeros"),
        );
        for (name, err) in errors.iter().take(8) {
            ui.horizontal(|ui| {
                dot(ui, if err.unavailable() { p.warn } else { p.err }, 3.0);
                ui.label(mono(name, 10.5, p.dim));
                ui.label(
                    RichText::new(truncate_text(&err.render(), 220))
                        .size(10.5)
                        .monospace()
                        .color(if err.unavailable() { p.warn } else { p.err }),
                );
            });
        }
        ui.add_space(6.0);
        ui.button(tr(lang, "Повторить", "Retry")).clicked()
    })
    .inner
}

fn pool_error_line(ui: &mut Ui, p: &Palette, lang: Lang, err: &PoolSectionError) {
    ui.label(
        RichText::new(format!(
            "{}: {}",
            tr(lang, "недоступно", "unavailable"),
            truncate_text(&err.render(), 240)
        ))
        .size(11.0)
        .color(if err.unavailable() { p.warn } else { p.err }),
    );
}

fn account_health_chip(ui: &mut Ui, p: &Palette, lang: Lang, healthy: Option<bool>) {
    match healthy {
        Some(true) => {
            badge(ui, p, tr(lang, "OK", "OK"), p.ok);
        }
        Some(false) => {
            badge(ui, p, tr(lang, "СБОЙ", "FAIL"), p.err);
        }
        None => {
            ui.label(RichText::new("—").size(10.5).color(p.faint))
                .on_hover_text(tr(
                    lang,
                    "daemon не сообщает health для аккаунта",
                    "the daemon does not report account health",
                ));
        }
    }
}

fn endpoint_state_chip(ui: &mut Ui, p: &Palette, state: &str) {
    let normalized = state.trim().to_ascii_lowercase();
    let (label, color) = match normalized.as_str() {
        "up" | "ok" | "ready" => ("UP", p.ok),
        "starting" => ("STARTING", p.info),
        "scanning" => ("SCANNING", p.info),
        "cooldown" => ("COOLDOWN", p.warn),
        "down" | "dead" | "failed" | "error" => ("DOWN", p.err),
        "" => ("?", p.faint),
        other => (other, p.faint),
    };
    let text = if normalized.as_str() == "up" {
        "UP".to_owned()
    } else if matches!(
        normalized.as_str(),
        "starting" | "scanning" | "cooldown" | "down"
    ) {
        label.to_owned()
    } else {
        label.to_ascii_uppercase()
    };
    badge(ui, p, &text, color);
}

fn job_color(p: &Palette, state: &str) -> Color32 {
    match state.trim().to_ascii_lowercase().as_str() {
        "done" => p.ok,
        "failed" => p.err,
        "running" => p.info,
        _ => p.faint,
    }
}

fn lane_state_chip(ui: &mut Ui, p: &Palette, lang: Lang, state: LaneState) {
    let (text, color) = match state {
        LaneState::Up => (tr(lang, "ОК", "UP"), p.ok),
        LaneState::Cooldown => (tr(lang, "ПАУЗА", "COOLDOWN"), p.warn),
        LaneState::Starting => (tr(lang, "СТАРТ", "STARTING"), p.info),
        LaneState::Dead => (tr(lang, "МЁРТВ", "DEAD"), p.err),
    };
    badge(ui, p, text, color);
}

fn key_state_chip(ui: &mut Ui, p: &Palette, lang: Lang, key: &KeyView) {
    let (text, color) = match key.state() {
        KeyState::Active => (tr(lang, "АКТИВЕН", "ACTIVE"), p.ok),
        KeyState::Tight => (tr(lang, "ЛИМИТ", "TIGHT"), p.warn),
        KeyState::Exhausted => (tr(lang, "ИСЧЕРПАН", "EXHAUSTED"), p.err),
        KeyState::Revoked => (tr(lang, "ОТОЗВАН", "REVOKED"), p.faint),
    };
    // Fixed height: the old Frame grew to the grid row height and produced a
    // 52 px vertical stripe instead of a compact state badge.
    let (rect, response) = ui.allocate_exact_size(egui::vec2(84.0, 22.0), Sense::hover());
    ui.painter()
        .rect_filled(rect, CornerRadius::same(9), color.gamma_multiply(0.13));
    ui.painter()
        .circle_filled(egui::pos2(rect.left() + 9.0, rect.center().y), 2.0, color);
    ui.painter().text(
        egui::pos2(rect.left() + 16.0, rect.center().y),
        egui::Align2::LEFT_CENTER,
        text,
        egui::FontId::new(9.5, egui::FontFamily::Monospace),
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

fn name_widget(response: &egui::Response, role: egui::accesskit::Role, label: impl Into<String>) {
    let label = label.into();
    response.widget_info(|| egui::WidgetInfo::labeled(role, response.enabled(), &label));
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
        for _ in 0..pad {
            out.push(0);
        }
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

pub fn run_native(app: PanelApp) -> eframe::Result<()> {
    run_native_with(app, RendererChoice::Auto)
}

pub fn run_native_with(app: PanelApp, requested: RendererChoice) -> eframe::Result<()> {
    let plan = plan_renderer(requested);
    print_renderer_plan(&plan);
    prepare_renderer(&plan);
    let size = std::env::var("RR_PANEL_SIZE")
        .ok()
        .and_then(|raw| {
            let (width, height) = raw.split_once('x')?;
            Some([width.trim().parse().ok()?, height.trim().parse().ok()?])
        })
        .unwrap_or([1280.0, 800.0]);
    let mut viewport = egui::ViewportBuilder::default()
        .with_inner_size(size)
        .with_min_inner_size([960.0, 600.0])
        .with_title("OmniGate · AI ROUTER");
    if std::env::var_os("RR_PANEL_OFFSCREEN").is_some() {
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
        ..Default::default()
    };
    eframe::run_native(
        "OmniGate · AI ROUTER",
        options,
        Box::new(move |cc| {
            let mut app = app;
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
/// text; the 60 fps gate stays at the real 1280x800 window.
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
        app.set_screen(Screen::Network);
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
    fn network_tab_renders_all_pool_sections() {
        let mut app = PanelApp::demo();
        app.set_screen(Screen::Network);
        let report = render_headless(&mut app, 4);
        assert!(report.shapes_last > 0, "network tab should emit shapes");
        assert_eq!(app.pool_connection(), PoolConnectionState::Connected);
        let snapshot = app.pool_snapshot().expect("demo pool snapshot");
        assert_eq!(snapshot.accounts.len(), 2);
        assert_eq!(snapshot.servers.len(), 3);
        assert_eq!(
            snapshot.servers.iter().filter(|s| s.up()).count(),
            1,
            "one server up"
        );
        assert_eq!(snapshot.pool.as_ref().expect("pool").backends.len(), 4);
        assert!(snapshot.section_errors().is_empty());
    }

    #[test]
    fn pool_rotate_controls_adopt_status_until_the_user_edits_them() {
        let mut app = PanelApp::demo();
        let mut snapshot = app.pool.snap.clone().expect("demo pool snapshot");
        snapshot.status = Some(crate::model::WrouterStatus {
            rotate_mode: "roundrobin".to_owned(),
            rotate_interval_s: 120,
            ..Default::default()
        });
        app.pool.rotate_touched = false;
        app.pool.apply_snapshot(snapshot.clone());
        assert_eq!(app.pool.rotate_mode, "roundrobin");
        assert_eq!(app.pool.rotate_interval_s, 120);

        app.pool.rotate_touched = true;
        snapshot.status = Some(crate::model::WrouterStatus {
            rotate_mode: "manual".to_owned(),
            rotate_interval_s: 300,
            ..Default::default()
        });
        app.pool.apply_snapshot(snapshot);
        assert_eq!(app.pool.rotate_mode, "roundrobin");
        assert_eq!(app.pool.rotate_interval_s, 120);
    }

    #[test]
    fn network_live_failure_shows_error_and_no_demo_rows() {
        // Claim a local port, then release it: the daemon is guaranteed
        // absent, so this exercises the real HTTP client without a live server.
        let port = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("probe bind");
            listener.local_addr().expect("probe addr").port()
        };
        let mut app = PanelApp::demo();
        assert!(
            app.pool_snapshot().is_some(),
            "demo starts with deterministic rows"
        );

        app.attach_live_pool(format!("http://127.0.0.1:{port}"), String::new());
        assert!(
            app.pool_snapshot().is_none(),
            "live attach must drop the previous mock snapshot"
        );
        assert_eq!(app.pool_mode(), ApiMode::Live);
        assert_eq!(
            app.pool_endpoint(),
            format!("http://127.0.0.1:{port}"),
            "the configured endpoint stays visible"
        );

        // The suite runs many tests in parallel; a refused connect can take
        // several seconds of retry backoff under that load.
        let deadline = Instant::now() + Duration::from_secs(30);
        while app.pool_snapshot().is_none() && Instant::now() < deadline {
            app.poll_background();
            std::thread::sleep(Duration::from_millis(10));
        }
        let snapshot = app
            .pool_snapshot()
            .expect("a failed live refresh still delivers a snapshot");
        assert_eq!(app.pool_connection(), PoolConnectionState::Unavailable);
        assert!(snapshot.accounts.is_empty(), "no mock accounts on error");
        assert!(snapshot.servers.is_empty(), "no mock servers on error");
        assert!(snapshot.pool.is_none(), "no mock pool on error");
        assert!(
            !snapshot
                .accounts
                .iter()
                .any(|a| a.id.starts_with("acct-demo")),
            "demo rows must never survive a live attach"
        );
        let error = app.pool_error().expect("live failure is surfaced");
        assert!(!error.is_empty(), "error text is rendered, not swallowed");

        app.set_screen(Screen::Network);
        let report = render_headless(&mut app, 2);
        assert!(report.shapes_last > 0, "error state should emit shapes");
        assert_eq!(app.pool_connection(), PoolConnectionState::Unavailable);
    }

    #[test]
    fn network_tab_renders_unavailable_sections_without_panic() {
        let mut app = PanelApp::demo();
        let mut snapshot = app.pool.snap.clone().expect("demo pool snapshot");
        snapshot.status = None;
        snapshot.status_error = Some(PoolSectionError {
            message: "not implemented".to_owned(),
            status: Some(501),
        });
        snapshot.accounts.clear();
        snapshot.accounts_error = Some(PoolSectionError {
            message: "pool manager not ready".to_owned(),
            status: Some(503),
        });
        snapshot.servers_error = Some(PoolSectionError {
            message: "connection refused".to_owned(),
            status: None,
        });
        snapshot.pool = None;
        snapshot.pool_error = Some(PoolSectionError {
            message: "pool manager not ready".to_owned(),
            status: Some(503),
        });
        app.pool.snap = Some(snapshot);
        app.pool.conn = PoolConnectionState::Unavailable;
        app.pool.last_refresh = Instant::now();
        app.set_screen(Screen::Network);
        let report = render_headless(&mut app, 3);
        assert!(report.shapes_last > 0, "error banner should emit shapes");
        assert_eq!(app.pool_connection(), PoolConnectionState::Unavailable);
        assert!(app
            .pool
            .snap
            .as_ref()
            .expect("snapshot")
            .accounts_error
            .as_ref()
            .expect("accounts error")
            .unavailable());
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
        for (lang, home, bypass, combos, usage) in [
            (Lang::Ru, "Сводка", "Обход", "Комбо", "Использование"),
            (Lang::En, "Summary", "Bypass", "Combos", "Usage"),
        ] {
            app.prefs.lang = lang;
            for screen in [
                Screen::Home,
                Screen::Providers,
                Screen::Keys,
                Screen::Pool,
                Screen::Settings,
                Screen::Network,
                Screen::Usage,
                Screen::Combos,
                Screen::Config,
            ] {
                app.set_screen(screen);
                let report = render_headless(&mut app, 2);
                assert!(
                    report.shapes_last > 0 && !report.texts.is_empty(),
                    "{:?} in {:?} must paint labels",
                    screen,
                    lang
                );
                let joined = report.texts.join("\n");
                let expected = match screen {
                    Screen::Home => home,
                    Screen::Network => bypass,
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
            // Provider detail carries the live editor fields.
            app.open_provider("opencode");
            let report = render_headless(&mut app, 2);
            let joined = report.texts.join("\n");
            assert!(
                joined.contains("https://opencode.ai"),
                "provider detail must render the base URL"
            );
            assert!(
                joined.contains(if lang == Lang::Ru {
                    "Ключи провайдера"
                } else {
                    "Provider keys"
                }),
                "provider detail must render its keys section"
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
        assert!((tps - 50.0).abs() < 1e-6, "100 tok / 2.0 s = 50 tok/s, got {tps}");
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
