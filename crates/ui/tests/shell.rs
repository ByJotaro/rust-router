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
        h.query_by_label_contains("Главная").is_some(),
        "home heading"
    );

    // Providers live on their own page, mirroring the Go panel's nav.
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Провайдеры")
        .click();
    h.run_steps(30);
    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Label, "Провайдеры")
            .is_some(),
        "providers heading"
    );
    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Button, "провайдер opencode",)
            .is_some(),
        "provider card"
    );
    assert!(
        h.query_by_label_contains("Все ").is_some(),
        "provider filter"
    );
    assert!(
        h.query_by_label_contains("184.2k").is_some(),
        "provider request counter"
    );

    // Keys tab and its rows.
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Ключи")
        .click();
    h.run_steps(30);
    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Label, "Ключи")
            .is_some(),
        "keys heading"
    );
    assert!(h.query_by_label("omp-main").is_some(), "virtual key row");
    assert!(h.query_by_label("frontend").is_some(), "second key row");

    // Logs tab opens on Requests (the most used branch); the daemon branch
    // still carries the 10k virtualized buffer.
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Журналы")
        .click();
    h.run_steps(30);
    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Label, "Журнал")
            .is_some(),
        "logs heading"
    );
    h.get_by_label_contains("Демон").click();
    h.run_steps(30);
    assert!(
        h.query_by_label_contains("показано 10.0k").is_some(),
        "log counter rendered"
    );

    // Settings tab.
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Настройки")
        .click();
    h.run_steps(30);
    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Label, "Настройки")
            .is_some(),
        "settings heading"
    );
    assert!(h.query_all_by_label("eframe").count() >= 1, "about row");
    assert!(h.query_all_by_label("egui").count() >= 1, "about egui row");
    assert!(h.query_by_label("АВТОЗАПУСК").is_some(), "autostart card");
}

#[test]
fn provider_category_collapses_and_reopens() {
    let mut h = harness();
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Провайдеры")
        .click();
    // The shell keeps an ambient repaint timer alive while focused, so a
    // settle-based run never converges; fixed steps cover the collapse
    // animation and the category body layout.
    h.run_steps(30);
    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Button, "провайдер deepai")
            .is_some(),
        "connected provider card before collapse"
    );

    h.get_by_label("категория ПОДКЛЮЧЕНО · развёрнуто").click();
    h.run_steps(30);
    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Button, "провайдер deepai")
            .is_none(),
        "collapsed category hides every card in it"
    );
    h.get_by_label("категория ПОДКЛЮЧЕНО · свёрнуто").click();
    h.run_steps(30);
    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Button, "провайдер deepai")
            .is_some(),
        "reopened category restores its cards"
    );
}

#[test]
fn provider_detail_opens_from_providers() {
    let mut h = harness();
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Провайдеры")
        .click();
    h.run_steps(30);
    h.get_by_role_and_label(egui::accesskit::Role::Button, "провайдер opencode")
        .click();
    h.run_steps(30);
    // The detail screen opens on the provider overview with the base URL and
    // the back button; keys live on their own tab, not a 1200 px scroll.
    assert!(h.query_by_label_contains("https://opencode.ai").is_some());
    assert!(h.query_by_label("‹ Провайдеры").is_some());
    assert!(h.query_by_label("ПРОВЕРКА МАРШРУТОВ").is_some());
    assert!(h.query_by_label("КЛЮЧИ ПРОВАЙДЕРА").is_none());
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Ключи · 8/10")
        .click();
    h.run_steps(30);
    assert!(h.query_by_label("КЛЮЧИ ПРОВАЙДЕРА").is_some());
    assert!(h.query_by_label("oc-k01").is_some());
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Модели · 4")
        .click();
    h.run_steps(30);
    assert!(h.query_by_label("Сначала включённые").is_some());
    // The probe lives on each model row; there is no detached test card.
    assert!(h.query_by_label("Живой тест модели").is_none());
    assert!(h.query_by_label("Проба").is_some());
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Связь")
        .click();
    h.run_steps(30);
    assert!(h.query_by_label("User-Agent").is_some());
    // Back returns to the provider list, not the overview.
    h.get_by_label("‹ Провайдеры").click();
    h.run_steps(30);
    assert!(h
        .query_by_role_and_label(egui::accesskit::Role::Label, "Провайдеры")
        .is_some());
}

#[test]
fn language_toggle_switches_both_ways() {
    let mut h = harness();
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Настройки")
        .click();
    h.run_steps(30);
    h.get_by_label("EN").click();
    h.run_steps(30);
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Home")
        .click();
    h.run_steps(30);
    assert!(h.query_by_label_contains("Home").is_some(), "EN nav label");
    assert!(
        h.query_by_label_contains("REQUESTS").is_some(),
        "EN heading"
    );

    h.get_by_role_and_label(egui::accesskit::Role::Button, "Settings")
        .click();
    h.run_steps(30);
    h.get_by_label("RU").click();
    h.run_steps(30);
    assert!(
        h.query_by_label_contains("Главная").is_some(),
        "RU nav label restored"
    );
}

#[test]
fn providers_keep_the_manual_bypass_out_of_navigation() {
    let mut h = harness();
    h.get_by_role_and_label(egui::accesskit::Role::Button, "Провайдеры")
        .click();
    h.run_steps(30);
    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Button, "Сеть")
            .is_none(),
        "wrouter network tab must not be reachable from the AI panel"
    );
    assert!(
        h.query_by_role_and_label(egui::accesskit::Role::Button, "Пул")
            .is_none(),
        "wrouter pool tab must not be reachable from the AI panel"
    );
    assert!(
        h.query_by_label("Обход").is_none(),
        "manual sweep is not reachable from the providers screen"
    );
}
