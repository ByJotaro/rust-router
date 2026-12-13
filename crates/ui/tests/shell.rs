//! Headless render tests for the egui shell. `egui_kittest` drives the app
//! through a real egui context without opening a window.

use egui_kittest::{kittest::Queryable, Harness};
use rr_ui::app::PanelApp;
use rr_ui::egui;

fn harness() -> Harness<'static, PanelApp> {
    Harness::builder()
        .with_size(egui::vec2(1280.0, 800.0))
        .with_max_steps(16)
        .build_eframe(|_cc| PanelApp::demo())
}

#[test]
fn shell_renders_tabs_and_mock_data() {
    let mut h = harness();

    // Home is the default screen and carries the mock snapshot.
    assert!(
        h.query_by_label_contains("Сводка за").is_some(),
        "home heading"
    );

    // Providers live on their own page, mirroring the Go panel's nav.
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Провайдеры")
        .click();
    h.run();
    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Label, "Провайдеры")
            .is_some(),
        "providers heading"
    );
    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Link, "opencode")
            .is_some(),
        "provider row"
    );
    assert!(
        h.query_by_label("Все провайдеры").is_some(),
        "provider table"
    );
    assert!(
        h.query_by_label_contains("184.2k").is_some(),
        "provider request counter"
    );

    // Keys tab and its rows.
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Ключи")
        .click();
    h.run();
    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Label, "Ключи").is_some(),
        "keys heading"
    );
    assert!(h.query_by_label("omp-main").is_some(), "virtual key row");
    assert!(h.query_by_label("frontend").is_some(), "second key row");

    // Pool tab.
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Прокси")
        .click();
    h.run();
    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Label, "Пул / Egress")
            .is_some(),
        "pool heading"
    );
    assert!(h.query_by_label("lane-01").is_some(), "lane row");
    assert!(
        h.query_all_by_label_contains("2a01:4f8").count() >= 2,
        "lane /64 groups rendered"
    );

    // Logs tab: 10k virtualized rows, first row rendered.
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Журналы")
        .click();
    h.run();
    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Label, "Журналы").is_some(),
        "logs heading"
    );
    assert!(
        h.query_by_label_contains("#00000").is_some(),
        "first log row rendered"
    );

    // Settings tab.
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Настройки")
        .click();
    h.run();
    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Label, "Настройки")
            .is_some(),
        "settings heading"
    );
    assert!(h.query_all_by_label("eframe").count() >= 1, "about row");
    assert!(h.query_all_by_label("egui").count() >= 1, "about egui row");
    assert!(h.query_by_label("Автозапуск").is_some(), "autostart card");
    assert!(
        h.query_by_label_contains("launcher not configured")
            .is_some(),
        "demo explains the missing --stack-script"
    );
}

#[test]
fn provider_detail_opens_from_providers() {
    let mut h = harness();
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Провайдеры")
        .click();
    h.run();
    h.get_by_role_and_label(egui::accesskit::Role::Link, "opencode")
        .click();
    h.run();
    // The detail screen renders the provider heading and the back button.
    assert!(h.query_by_label_contains("https://opencode.ai").is_some());
    assert!(h.query_by_label("‹ Провайдеры").is_some());
    assert!(h.query_by_label("Ключи провайдера").is_some());
    assert!(h.query_by_label("oc-k01").is_some());
    // Back returns to the provider list, not the overview.
    h.get_by_label("‹ Провайдеры").click();
    h.run();
    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Label, "Провайдеры").is_some()
    );
}

#[test]
fn language_toggle_switches_both_ways() {
    let mut h = harness();
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Настройки")
        .click();
    h.run();
    h.get_by_label("EN").click();
    h.run();
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Home")
        .click();
    h.run();
    assert!(
        h.query_by_label_contains("Home").is_some(),
        "EN nav label"
    );
    assert!(
        h.query_by_label_contains("Summary last").is_some(),
        "EN heading"
    );

    h.get_by_role_and_label(egui::accesskit::Role::Button, "Settings")
        .click();
    h.run();
    h.get_by_label("RU").click();
    h.run();
    assert!(
        h.query_by_label_contains("Главная").is_some(),
        "RU nav label restored"
    );
}

#[test]
fn network_tab_renders_accounts_servers_and_pool() {
    let mut h = harness();
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Сеть")
        .click();
    h.run();
    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Label, "Сеть").is_some(),
        "network heading"
    );
    assert!(h.query_by_label("acct-demo-1").is_some(), "account row");
    assert!(h.query_by_label("us-1").is_some(), "server row");
    assert!(h.query_by_label("b0").is_some(), "pool lane row");
    let snap = h.state().pool_snapshot().expect("demo pool snapshot");
    assert_eq!(snap.accounts.len(), 2);
    assert_eq!(snap.servers.len(), 3);
    assert_eq!(snap.pool.as_ref().expect("pool").backends.len(), 4);
}

#[test]
fn rotate_action_updates_demo_snapshot() {
    let mut h = harness();
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Прокси")
        .click();
    h.run();
    let before = h
        .state()
        .snapshot()
        .expect("demo snapshot")
        .pool
        .rotate_total;
    h.get_by_label("Ротировать пул").click();
    h.run();
    let after = h
        .state()
        .snapshot()
        .expect("demo snapshot")
        .pool
        .rotate_total;
    assert_eq!(after, before + 1);
}
