//! Pool tab fallback tests: the live wrouter snapshot renders real counts and
//! lanes, an empty pair of sources keeps the honest unavailable screen, and
//! every rendered control produces a `PoolAction` that reaches a pool API.

use std::sync::{Arc, Mutex};

use egui_kittest::{kittest::Queryable, Harness};
use rr_ui::api::{ApiError, ApiMode, ApiResult, EventStream, UiApi};
use rr_ui::app::PanelApp;
use rr_ui::egui;
use rr_ui::i18n::Lang;
use rr_ui::model::{
    ActionResult, PanelSnapshot, PoolAccounts, PoolBackend, PoolJob, PoolSectionError, PoolServers,
    PoolSnapshot, PoolStatusView, UiAction, WrouterStatus,
};
use rr_ui::pool::{has_live_data, live_pool_tab, LivePoolTab};
use rr_ui::pool_api::{
    ActiveResult, ConnectResult, ConnectionsBody, DeletedResult, DisconnectResult, JobAccepted,
    ModeResult, PoolAction, PoolApi, PoolConnectionState, PoolError, PoolRotateResult,
    RotateResult, ScanResult, SwapIpResult,
};
use rr_ui::theme::PALETTE;

struct PoolTabApp {
    snapshot: PoolSnapshot,
    actions: Vec<PoolAction>,
}

impl PoolTabApp {
    fn new(snapshot: PoolSnapshot) -> Self {
        Self {
            snapshot,
            actions: Vec::new(),
        }
    }
}

impl eframe::App for PoolTabApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        egui::ScrollArea::vertical()
            .auto_shrink([false, false])
            .show(ui, |ui| {
                let tab = LivePoolTab {
                    snapshot: &self.snapshot,
                    conn: PoolConnectionState::Connected,
                    endpoint: "http://127.0.0.1:18787",
                    gateway_reason: "pool: rr-pool backend is not wired in this build",
                    action_status: None,
                    error: None,
                };
                live_pool_tab(ui, &PALETTE, Lang::Ru, tab, &mut self.actions);
            });
    }
}

fn pool_harness(app: PoolTabApp) -> Harness<'static, PoolTabApp> {
    Harness::builder()
        .with_size(egui::vec2(1280.0, 900.0))
        .with_max_steps(16)
        .build_eframe(|_cc| app)
}

fn live_snapshot() -> PoolSnapshot {
    PoolSnapshot {
        status: Some(WrouterStatus {
            connected: true,
            active_account_id: "acct-1".to_owned(),
            public_ip: "203.0.113.9".to_owned(),
            mode: "proxy".to_owned(),
            version: "0.2.1".to_owned(),
            pool_enabled: true,
            pool_active: 2,
            pool_size: 4,
            pool_unique: 2,
            rotate_mode: "manual".to_owned(),
            rotate_interval_s: 300,
            ..Default::default()
        }),
        pool: Some(PoolStatusView {
            enabled: true,
            state: "running".to_owned(),
            size: 4,
            epoch: Some(17),
            backends: vec![
                PoolBackend {
                    id: "lane-01".to_owned(),
                    http_addr: "127.0.0.1:19001".to_owned(),
                    public_ip: "2a01:4f8:1:2::10".to_owned(),
                    state: "up".to_owned(),
                    latency_ms: 42,
                    colo: "AMS".to_owned(),
                    ..Default::default()
                },
                PoolBackend {
                    id: "lane-02".to_owned(),
                    socks_addr: "127.0.0.1:19002".to_owned(),
                    public_ip: "2a01:4f8:3:4::20".to_owned(),
                    state: "cooldown".to_owned(),
                    err: "429 throttled".to_owned(),
                    ..Default::default()
                },
                PoolBackend {
                    id: "lane-03".to_owned(),
                    http_addr: "127.0.0.1:19003".to_owned(),
                    public_ip: "198.51.100.7".to_owned(),
                    state: "up".to_owned(),
                    latency_ms: 88,
                    ..Default::default()
                },
                PoolBackend {
                    id: "lane-04".to_owned(),
                    http_addr: "127.0.0.1:19004".to_owned(),
                    state: "down".to_owned(),
                    err: "bind failed".to_owned(),
                    ..Default::default()
                },
            ],
        }),
        ..Default::default()
    }
}

#[test]
fn live_wrouter_snapshot_renders_counts_and_lanes_without_na() {
    let h = pool_harness(PoolTabApp::new(live_snapshot()));

    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Label, "Пул / Egress")
            .is_some(),
        "heading"
    );
    assert!(h.query_by_label("2/4").is_some(), "up/total from lanes");
    assert!(h.query_by_label("17").is_some(), "pool epoch");
    assert!(h.query_by_label("running").is_some(), "pool state");
    assert!(h.query_by_label("lane-01").is_some(), "lane id");
    assert!(
        h.query_by_label("127.0.0.1:19001").is_some(),
        "lane proxy (http_addr)"
    );
    assert!(
        h.query_by_label("127.0.0.1:19002").is_some(),
        "lane proxy falls back to socks_addr"
    );
    assert!(
        h.query_by_label("2a01:4f8:1:2::/64").is_some(),
        "derived /64 of the IPv6 exit"
    );
    assert!(
        h.query_by_label("2a01:4f8:3:4::/64").is_some(),
        "second lane /64"
    );
    assert!(h.query_by_label("42 ms").is_some(), "lane latency");
    assert!(h.query_by_label("429 throttled").is_some(), "lane error");
    assert!(
        h.query_by_label("COOLDOWN").is_some(),
        "lane state chip from the daemon"
    );
    assert!(
        h.query_by_label("Retunnel (новый /64)").is_some(),
        "retunnel control"
    );
    assert!(
        h.query_by_label("Перерисовать пул").is_some(),
        "pool redraw control"
    );
    assert_eq!(
        h.query_all_by_label_contains("n/a").count(),
        0,
        "a live snapshot must not render n/a counters"
    );
}

#[test]
fn empty_pair_of_sources_keeps_the_unavailable_screen() {
    assert!(!has_live_data(&PoolSnapshot::default()));
    assert!(!has_live_data(&PoolSnapshot {
        pool_error: Some(PoolSectionError {
            message: "not implemented".to_owned(),
            status: Some(501),
        }),
        ..Default::default()
    }));

    let snap = PanelSnapshot {
        unavailable: vec!["pool: rr-pool backend is not wired in this build".to_owned()],
        ..Default::default()
    };
    let mut h = Harness::builder()
        .with_size(egui::vec2(1280.0, 800.0))
        .with_max_steps(16)
        .build_eframe(move |_cc| PanelApp::with_api(Arc::new(StaticUiApi { snap })));
    h.get_by_label_contains("Пул / Egress").click();
    h.run();

    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Label, "Пул / Egress")
            .is_some(),
        "heading"
    );
    assert!(
        h.query_all_by_label("n/a").count() >= 2,
        "no pool source still shows unavailable counters"
    );
    assert!(
        h.query_all_by_label_contains("rr-pool backend is not wired")
            .next()
            .is_some(),
        "the gateway's own reason stays visible"
    );
}

#[test]
fn unavailable_pool_section_keeps_the_structured_501_message() {
    let mut snapshot = live_snapshot();
    snapshot.pool = None;
    snapshot.pool_error = Some(PoolSectionError {
        message: "pool redraw is not supported by this daemon".to_owned(),
        status: Some(501),
    });
    let h = pool_harness(PoolTabApp::new(snapshot));

    assert!(
        h.query_by_label("2/4").is_some(),
        "counts still come from the live status section"
    );
    assert!(
        h.query_all_by_label_contains("HTTP 501").count() >= 1,
        "the daemon's structured 501 stays visible"
    );
    assert!(
        h.query_all_by_label_contains("pool redraw is not supported")
            .count()
            >= 1,
        "the daemon message stays visible"
    );
    assert!(
        h.query_by_label("пул не сообщён").is_none(),
        "a reported 501 is not mislabelled as 'not reported'"
    );
}

#[test]
fn pool_tab_controls_dispatch_actions_to_the_pool_api() {
    let mut h = pool_harness(PoolTabApp::new(live_snapshot()));

    h.get_by_label("Ротировать пул").click();
    h.run();
    assert!(
        h.query_by_label("Ротировать пул? ещё раз").is_some(),
        "destructive rotate arms before dispatch"
    );
    h.get_by_label("Ротировать пул? ещё раз").click();
    h.run();
    h.get_by_label("Сменить IP").click();
    h.run();
    h.get_by_label("Глубокий скан").click();
    h.run();
    h.get_by_label("Retunnel (новый /64)").click();
    h.run();
    h.get_by_label("Retunnel? ещё раз").click();
    h.run();
    h.get_by_label("Перерисовать пул").click();
    h.run();
    h.get_by_label("Перерисовать пул? ещё раз").click();
    h.run();

    let actions = h.state().actions.clone();
    assert_eq!(
        actions,
        vec![
            PoolAction::RotatePool,
            PoolAction::SwapIp,
            PoolAction::DeepScanServers {
                timeout_ms: 3_000,
                ipv4: true,
            },
            PoolAction::RetunnelPool,
            PoolAction::RedrawPool {
                ids: vec![
                    "lane-01".to_owned(),
                    "lane-02".to_owned(),
                    "lane-03".to_owned(),
                    "lane-04".to_owned(),
                ],
            },
        ]
    );

    let api = RecordingPoolApi::default();
    for action in actions {
        api.action(&action).expect("mock pool api accepts");
    }
    assert_eq!(
        *api.actions.lock().unwrap(),
        vec![
            PoolAction::RotatePool,
            PoolAction::SwapIp,
            PoolAction::DeepScanServers {
                timeout_ms: 3_000,
                ipv4: true,
            },
            PoolAction::RetunnelPool,
            PoolAction::RedrawPool {
                ids: vec![
                    "lane-01".to_owned(),
                    "lane-02".to_owned(),
                    "lane-03".to_owned(),
                    "lane-04".to_owned(),
                ],
            },
        ],
        "the panel-side action list reaches the PoolApi path unchanged"
    );
}

/// Gateway double whose snapshot reports the pool subsystem as unavailable.
struct StaticUiApi {
    snap: PanelSnapshot,
}

impl UiApi for StaticUiApi {
    fn mode(&self) -> ApiMode {
        ApiMode::Mock
    }

    fn endpoint(&self) -> String {
        "test://static".to_owned()
    }

    fn snapshot(&self) -> ApiResult<PanelSnapshot> {
        Ok(self.snap.clone())
    }

    fn events(&self, _cursor: Option<&str>) -> ApiResult<EventStream> {
        Err(ApiError::new("no event stream in this test"))
    }

    fn action(&self, _action: &UiAction) -> ApiResult<ActionResult> {
        Err(ApiError::new("no actions in this test"))
    }
}

#[derive(Default)]
struct RecordingPoolApi {
    actions: Mutex<Vec<PoolAction>>,
}

impl PoolApi for RecordingPoolApi {
    fn mode(&self) -> ApiMode {
        ApiMode::Mock
    }

    fn endpoint(&self) -> String {
        "mock://pool".to_owned()
    }

    fn status(&self) -> Result<WrouterStatus, PoolError> {
        Ok(WrouterStatus::default())
    }

    fn accounts(&self) -> Result<PoolAccounts, PoolError> {
        Ok(PoolAccounts::default())
    }

    fn create_accounts(&self, _count: u32, _delay_s: u32) -> Result<JobAccepted, PoolError> {
        Ok(JobAccepted::default())
    }

    fn set_active_account(&self, _id: &str) -> Result<ActiveResult, PoolError> {
        Ok(ActiveResult::default())
    }

    fn delete_account(&self, _id: &str) -> Result<DeletedResult, PoolError> {
        Ok(DeletedResult::default())
    }

    fn rotate_accounts(&self, _mode: &str, _interval_s: u32) -> Result<RotateResult, PoolError> {
        Ok(RotateResult::default())
    }

    fn servers(&self) -> Result<PoolServers, PoolError> {
        Ok(PoolServers::default())
    }

    fn scan_servers(&self, _timeout_ms: u32, _ipv4: bool) -> Result<ScanResult, PoolError> {
        Ok(ScanResult::default())
    }

    fn job(&self, _id: &str) -> Result<PoolJob, PoolError> {
        Ok(PoolJob::default())
    }

    fn pool(&self) -> Result<PoolStatusView, PoolError> {
        Ok(PoolStatusView::default())
    }

    fn rotate_pool(&self) -> Result<PoolRotateResult, PoolError> {
        Ok(PoolRotateResult::default())
    }

    fn connect(&self, _server: Option<&str>) -> Result<ConnectResult, PoolError> {
        Ok(ConnectResult::default())
    }

    fn disconnect(&self) -> Result<DisconnectResult, PoolError> {
        Ok(DisconnectResult::default())
    }

    fn swap_ip(&self) -> Result<SwapIpResult, PoolError> {
        Ok(SwapIpResult::default())
    }

    fn set_mode(&self, _mode: &str) -> Result<ModeResult, PoolError> {
        Ok(ModeResult::default())
    }

    fn set_pool(&self, _enabled: bool, _size: usize) -> Result<PoolStatusView, PoolError> {
        Ok(PoolStatusView::default())
    }

    fn scan_servers_deep(&self, _timeout_ms: u32, _ipv4: bool) -> Result<ScanResult, PoolError> {
        Ok(ScanResult::default())
    }

    fn connections(&self) -> Result<ConnectionsBody, PoolError> {
        Ok(ConnectionsBody::default())
    }

    fn action(&self, action: &PoolAction) -> Result<String, PoolError> {
        self.actions.lock().unwrap().push(action.clone());
        Ok("mock action ok".to_owned())
    }
}
