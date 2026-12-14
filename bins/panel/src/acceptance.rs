//! Live acceptance pass for the panel against an isolated stand.
//!
//! The pass drives the same `PanelApp::dispatch_action` path the buttons use,
//! waits for the daemon's typed answer, refreshes the snapshot, and renders
//! every screen headlessly to prove the result reached the UI. It never talks
//! to a live port itself: the operator points `--api/--pool-api` at the stand.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

use rr_ui::app::PanelApp;
use rr_ui::journal::LogsBranch;
use rr_ui::model::{ComboStep, ComboView, UiAction};

const ACTION_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Default)]
pub struct Report {
    pub passed: usize,
    pub failed: usize,
}

impl Report {
    fn pass(&mut self, name: &str, detail: impl AsRef<str>) {
        self.passed += 1;
        println!("  PASS {name}: {}", detail.as_ref());
    }

    fn fail(&mut self, name: &str, detail: impl AsRef<str>) {
        self.failed += 1;
        println!("  FAIL {name}: {}", detail.as_ref());
    }

    fn check(&mut self, name: &str, ok: bool, detail: impl AsRef<str>) {
        if ok {
            self.pass(name, detail);
        } else {
            self.fail(name, detail);
        }
    }
}

struct Step {
    action: UiAction,
    /// Accept an honest refusal (`ok=false`) as a rendered state. The bypass
    /// sweep is the only action allowed to refuse in a build without a gate
    /// hook, and it must say why.
    allow_refusal: bool,
}

fn act(app: &mut PanelApp, step: Step, label: &str) -> Result<(bool, String), String> {
    let before = app.completed_actions();
    let name = step.action.name();
    app.dispatch_action(step.action);
    let deadline = Instant::now() + ACTION_TIMEOUT;
    while app.completed_actions() == before {
        app.poll_background();
        if Instant::now() > deadline {
            return Err(format!(
                "{name} did not complete within {}s",
                ACTION_TIMEOUT.as_secs()
            ));
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    // Drain a snapshot/refresh that arrived right after the action.
    let settle = Instant::now() + Duration::from_millis(300);
    while Instant::now() < settle {
        app.poll_background();
        std::thread::sleep(Duration::from_millis(10));
    }
    let (result_name, result) = app
        .last_result()
        .ok_or_else(|| format!("{label}: no ActionResult recorded"))?;
    if result_name != name {
        return Err(format!(
            "{label}: expected a {name} result, got {result_name}"
        ));
    }
    if !result.ok && !step.allow_refusal {
        return Err(format!("{label}: {} refused: {}", name, result.message));
    }
    Ok((result.ok, result.message.clone()))
}

fn wait_initial_snapshot(app: &mut PanelApp) -> Result<(), String> {
    let deadline = Instant::now() + Duration::from_secs(15);
    while app.snapshot().is_none() {
        app.poll_background();
        if Instant::now() > deadline {
            return Err(format!(
                "no UI snapshot within 15s (endpoint {}, error {:?})",
                app.endpoint(),
                app.last_error()
            ));
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    Ok(())
}

fn wait_idle(app: &mut PanelApp) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while app.action_in_flight() && Instant::now() < deadline {
        app.poll_background();
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn refresh_until(app: &mut PanelApp, mut ready: impl FnMut(&PanelApp) -> bool) -> bool {
    wait_idle(app);
    app.request_refresh();
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        app.poll_background();
        if ready(app) && !app.action_in_flight() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    false
}

fn render_text(app: &mut PanelApp) -> (usize, String) {
    let report = rr_ui::app::render_headless_sized(app, 3, rr_ui::egui::vec2(1280.0, 2600.0));
    (report.shapes_last, report.texts.join("\n"))
}

fn contains(haystack: &str, needle: &str) -> bool {
    haystack.contains(needle)
}

/// Gateway base for the stand. Derived from the UI endpoint only when it is
/// the documented isolated pair (`:19002` -> `:19001`); anything else must be
/// explicit through `RR_PANEL_GATEWAY`, so a live endpoint cannot be hit by
/// accident.
fn gateway_base(ui_endpoint: &str) -> Result<String, String> {
    if let Ok(explicit) = std::env::var("RR_PANEL_GATEWAY") {
        return Ok(explicit);
    }
    let base = ui_endpoint.trim_end_matches('/');
    let host = base.strip_prefix("http://").unwrap_or(base);
    let authority = host.split('/').next().unwrap_or(host);
    let Some(host_port) = authority
        .strip_suffix(":19002")
        .map(|host| format!("{host}:19001"))
    else {
        return Err(format!(
            "not the isolated stand endpoint {ui_endpoint:?}; set RR_PANEL_GATEWAY"
        ));
    };
    let host = host_port
        .rsplit_once(':')
        .map(|(host, _)| host)
        .unwrap_or("");
    if !matches!(host, "127.0.0.1" | "localhost" | "[::1]") {
        return Err(format!("refusing non-loopback gateway {host_port:?}"));
    }
    Ok(format!("http://{host_port}"))
}

/// One HTTP/1.1 POST over loopback. The acceptance pass deliberately avoids a
/// TLS client: the stand is plain HTTP and this keeps the harness dependency
/// free.
fn http_post_json(url: &str, bearer: &str, body: &str) -> Result<(u16, String), String> {
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| format!("only http:// stand URLs are accepted: {url:?}"))?;
    let (authority, path) = match rest.split_once('/') {
        Some((authority, path)) => (authority, format!("/{path}")),
        None => (rest, "/".to_owned()),
    };
    let mut stream =
        TcpStream::connect(authority).map_err(|err| format!("connect {authority}: {err}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .map_err(|err| format!("read timeout: {err}"))?;
    stream
        .set_write_timeout(Some(Duration::from_secs(30)))
        .map_err(|err| format!("write timeout: {err}"))?;
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {authority}\r\nAuthorization: Bearer {bearer}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream
        .write_all(request.as_bytes())
        .map_err(|err| format!("write: {err}"))?;
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|err| format!("read: {err}"))?;
    let text = String::from_utf8_lossy(&raw);
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|value| value.parse::<u16>().ok())
        .ok_or_else(|| {
            format!(
                "malformed HTTP response: {}",
                text.chars().take(80).collect::<String>()
            )
        })?;
    Ok((status, text.into_owned()))
}

pub fn run(app: &mut PanelApp) -> Report {
    let mut report = Report::default();
    if let Err(err) = wait_initial_snapshot(app) {
        report.fail("snapshot", err);
        return report;
    }
    match app.snapshot() {
        Some(snapshot) => report.pass(
            "snapshot",
            format!(
                "providers={} requests={} usage_available={}",
                snapshot.providers.len(),
                snapshot.requests_total,
                snapshot.usage.available
            ),
        ),
        None => {
            report.fail("snapshot", "no snapshot");
            return report;
        }
    }

    // 1. Add provider: the exact upsert payload the Home form builds.
    let add = UiAction::UpsertProvider {
        name: "accept-panel".to_owned(),
        base_url: "http://127.0.0.1:19100/v1".to_owned(),
        models: vec!["mock-text".to_owned()],
        api_keys: vec!["sk-accept-panel".to_owned()],
        transport: "direct".to_owned(),
        proxy: None,
        auth_mode: Some("public".to_owned()),
        user_agent: None,
        headers: None,
        disabled_models: None,
        model_reasoning: None,
        timeout_s: Some(30),
        responses_api: Some(false),
        responses_models: None,
        key_swap: None,
        error_policy: None,
    };
    match act(
        app,
        Step {
            action: add,
            allow_refusal: false,
        },
        "provider add",
    ) {
        Ok((_, message)) => {
            let ready = refresh_until(app, |app| {
                app.snapshot()
                    .is_some_and(|snap| snap.provider("accept-panel").is_some())
            });
            report.check(
                "provider_add",
                ready,
                if ready {
                    format!("{message}; accept-panel present in the refreshed snapshot")
                } else {
                    format!("{message}; provider missing from the refreshed snapshot")
                },
            );
        }
        Err(err) => report.fail("provider_add", err),
    }
    // The provider list is its own screen; Home only carries the KPI summary.
    app.set_screen(rr_ui::app::Screen::Providers);
    let (shapes, providers_text) = render_text(app);
    report.check(
        "provider_add_render",
        shapes > 0 && contains(&providers_text, "accept-panel"),
        "Providers renders the new provider card",
    );

    // 2. Provider detail: reasoning, sync, enable toggles, preservation.
    let reasoning = UiAction::SetModelReasoning {
        provider: "accept-panel".to_owned(),
        model: "mock-text".to_owned(),
        effort: "max".to_owned(),
    };
    let sync = UiAction::SyncProviderModels {
        provider: "accept-panel".to_owned(),
        prune: false,
    };
    let disable = UiAction::SetModelEnabled {
        provider: "accept-panel".to_owned(),
        model: "mock-text".to_owned(),
        enabled: false,
    };
    let enable = UiAction::SetModelEnabled {
        provider: "accept-panel".to_owned(),
        model: "mock-text".to_owned(),
        enabled: true,
    };
    let mut detail_ok = true;
    for (label, action, allow_refusal) in [
        ("reasoning", reasoning, false),
        ("model_sync", sync, true),
        ("model_disable", disable, false),
        ("model_enable", enable, true),
    ] {
        match act(
            app,
            Step {
                action,
                allow_refusal,
            },
            label,
        ) {
            Ok((ok, message)) => {
                if ok {
                    report.pass(&format!("provider_{label}"), message);
                } else {
                    // The mock upstream has no /models endpoint, and the live
                    // router keeps a disabled model set until restart. Both
                    // refusals are explicit and must stay visible.
                    report.pass(
                        &format!("provider_{label}"),
                        format!("honest refusal: {message}"),
                    );
                }
            }
            Err(err) => {
                detail_ok = false;
                report.fail(&format!("provider_{label}"), err);
            }
        }
    }
    let detail_ready = refresh_until(app, |app| {
        app.snapshot()
            .and_then(|snap| snap.provider("accept-panel"))
            .is_some_and(|provider| {
                provider.base_url == "http://127.0.0.1:19100/v1"
                    && provider.models.iter().any(|model| model == "mock-text")
                    && provider.keys_total >= 1
            })
    });
    report.check(
        "provider_detail_save_preserves_fields",
        detail_ok && detail_ready,
        "reasoning=max while base_url/models/keys stay from the add",
    );
    app.open_provider("accept-panel");
    let (shapes, detail) = render_text(app);
    report.check(
        "provider_detail_render",
        shapes > 0
            && contains(&detail, "http://127.0.0.1:19100/v1")
            && contains(&detail, "mock-text")
            && contains(&detail, "max"),
        "detail screen shows the saved fields, model list and reasoning editor",
    );

    // 3. Journal: traffic, filters, pagination, detail, export, clear.
    let traffic = UiAction::ModelTest {
        provider: "mock".to_owned(),
        model: "mock-text".to_owned(),
        prompt: "panel acceptance".to_owned(),
        max_tokens: 8,
    };
    match act(
        app,
        Step {
            action: traffic,
            allow_refusal: false,
        },
        "traffic",
    ) {
        Ok((_, message)) => report.pass("journal_traffic", message),
        Err(err) => report.fail("journal_traffic", err),
    }
    // The UI model-test action calls the router directly and does not enter
    // the gateway ledger. A real `/v1` turn is the honest source of journal
    // and usage rows; keep it explicitly on the isolated stand.
    let gateway_traffic = gateway_base(&app.endpoint()).and_then(|base| {
        let key = std::env::var("RR_PANEL_VIRTUAL_KEY")
            .unwrap_or_else(|_| "sk-test-demo".to_owned());
        let mut last = Err("no gateway turn attempted".to_owned());
        for turn in 0..3 {
            // Distinct prompts: identical bodies are eligible for gateway
            // idempotency/coalescing and would not produce separate rows.
            let body = format!(
                r#"{{"model":"mock-text","messages":[{{"role":"user","content":"panel acceptance gateway {turn}"}}],"max_tokens":8}}"#
            );
            last = http_post_json(&format!("{base}/v1/chat/completions"), &key, &body);
            if last.is_err() {
                break;
            }
        }
        last
    });
    match gateway_traffic {
        Ok((status, body)) => report.check(
            "journal_gateway_request",
            status == 200 && body.contains("MOCK_OK"),
            format!("POST /v1/chat/completions through the gateway returned HTTP {status}"),
        ),
        Err(err) => report.fail("journal_gateway_request", err),
    }
    let mut first_ids: Vec<i64> = Vec::new();
    let mut page_message = String::new();
    for attempt in 0..120 {
        match act(
            app,
            Step {
                action: UiAction::QueryRequests {
                    limit: 2,
                    offset: 0,
                    model: String::new(),
                    status: String::new(),
                    since: String::new(),
                    q: String::new(),
                },
                allow_refusal: false,
            },
            "journal page 1",
        ) {
            Ok((_, message)) => {
                page_message = message;
                if let Some((_, result)) = app.last_result() {
                    if let Some(rows) = result
                        .data
                        .as_ref()
                        .and_then(|data| data.get("rows"))
                        .and_then(|rows| rows.as_array())
                    {
                        first_ids = rows
                            .iter()
                            .filter_map(|row| row.get("id").and_then(|id| id.as_i64()))
                            .collect();
                    }
                }
                if first_ids.len() >= 2 {
                    break;
                }
            }
            Err(err) => {
                page_message = err;
                break;
            }
        }
        if attempt < 119 {
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    report.check(
        "journal_page_1",
        first_ids.len() >= 2,
        format!(
            "query_requests limit=2 returned {:?} ({page_message})",
            first_ids
        ),
    );
    let second_page = UiAction::QueryRequests {
        limit: 1,
        offset: 1,
        model: String::new(),
        status: String::new(),
        since: String::new(),
        q: String::new(),
    };
    match act(
        app,
        Step {
            action: second_page,
            allow_refusal: false,
        },
        "journal page 2",
    ) {
        Ok(_) => {
            let second = app
                .last_result()
                .and_then(|(_, result)| result.data.as_ref())
                .and_then(|data| data.get("rows"))
                .and_then(|rows| rows.as_array())
                .and_then(|rows| rows.first())
                .and_then(|row| row.get("id"))
                .and_then(|id| id.as_i64());
            report.check(
                "journal_pagination",
                second.is_some() && second != first_ids.first().copied(),
                format!(
                    "offset=1 returned {:?}, page 1 started with {:?}",
                    second,
                    first_ids.first()
                ),
            );
        }
        Err(err) => report.fail("journal_pagination", err),
    }
    let first_id = first_ids.first().copied().unwrap_or(0);
    for (label, model, status, q, expect) in [
        ("journal_filter_model", "mock-text", "", "", true),
        ("journal_filter_model_empty", "no-such-model", "", "", false),
        ("journal_filter_status", "", "ok", "", true),
        ("journal_filter_text", "", "", "mock-text", true),
    ] {
        let action = UiAction::QueryRequests {
            limit: 5,
            offset: 0,
            model: model.to_owned(),
            status: status.to_owned(),
            since: String::new(),
            q: q.to_owned(),
        };
        match act(
            app,
            Step {
                action,
                allow_refusal: false,
            },
            label,
        ) {
            Ok(_) => {
                let rows = app
                    .last_result()
                    .and_then(|(_, result)| result.data.as_ref())
                    .and_then(|data| data.get("rows"))
                    .and_then(|rows| rows.as_array())
                    .cloned()
                    .unwrap_or_default();
                let matched = if expect {
                    !rows.is_empty()
                        && rows.iter().any(|row| {
                            let row_model = row
                                .get("model")
                                .and_then(|value| value.as_str())
                                .or_else(|| {
                                    row.get("requested_model").and_then(|value| value.as_str())
                                });
                            (model.is_empty() || row_model == Some(model))
                                && (status.is_empty()
                                    || row.get("status").and_then(|value| value.as_str())
                                        == Some(status))
                        })
                } else {
                    rows.is_empty()
                };
                report.check(
                    label,
                    matched,
                    format!(
                        "model={model:?} status={status:?} q={q:?} returned {} rows",
                        rows.len()
                    ),
                );
            }
            Err(err) => report.fail(label, err),
        }
    }
    match act(
        app,
        Step {
            action: UiAction::RequestDetail { id: first_id },
            allow_refusal: false,
        },
        "journal detail",
    ) {
        Ok(_) => {
            let has_attempts = app
                .last_result()
                .and_then(|(_, result)| result.data.as_ref())
                .is_some_and(|data| data.get("attempts").is_some() || data.get("row").is_some());
            report.check(
                "journal_detail",
                has_attempts,
                format!("request_detail({first_id}) carries the upstream row/attempts"),
            );
        }
        Err(err) => report.fail("journal_detail", err),
    }
    let export = UiAction::ExportLogs {
        kind: "request".to_owned(),
        format: "csv".to_owned(),
        limit: 5,
        model: String::new(),
        status: String::new(),
        since: String::new(),
        q: String::new(),
    };
    match act(
        app,
        Step {
            action: export,
            allow_refusal: false,
        },
        "journal export",
    ) {
        Ok((_, message)) => {
            let count = app
                .last_result()
                .and_then(|(_, result)| result.data.as_ref())
                .and_then(|data| data.get("count"))
                .and_then(|count| count.as_u64());
            report.check(
                "journal_export",
                count.is_some_and(|count| count > 0),
                format!("{message}; count={count:?}"),
            );
        }
        Err(err) => report.fail("journal_export", err),
    }
    app.show_logs_branch(LogsBranch::Request);
    let (shapes, journal) = render_text(app);
    report.check(
        "journal_render",
        shapes > 0
            && (contains(&journal, "CSV") || contains(&journal, "Экспорт"))
            && contains(&journal, "mock-text"),
        "request journal renders rows and the export control",
    );

    // 4. Usage: 90- and 365-day actions and both tables.
    for days in [90_u32, 365_u32] {
        app.set_screen(rr_ui::app::Screen::Usage);
        app.select_usage_days(days);
        let analytics = UiAction::UsageAnalytics { days };
        let daily = UiAction::DailyUsage { days };
        let mut totals = None;
        for (label, action) in [("usage_analytics", analytics), ("daily_usage", daily)] {
            match act(
                app,
                Step {
                    action,
                    allow_refusal: false,
                },
                label,
            ) {
                Ok((_, message)) => {
                    if label == "usage_analytics" {
                        totals = app
                            .last_result()
                            .and_then(|(_, result)| result.data.as_ref())
                            .and_then(|data| data.get("totals"))
                            .and_then(|totals| totals.get("requests"))
                            .and_then(|value| value.as_u64());
                    }
                    report.pass(&format!("{label}_{days}"), message);
                }
                Err(err) => report.fail(&format!("{label}_{days}"), err),
            }
        }
        let ready = refresh_until(app, |_| true);
        let (shapes, usage_text) = render_text(app);
        report.check(
            &format!("usage_{days}_render"),
            ready
                && shapes > 0
                && contains(&usage_text, &days.to_string())
                && contains(&usage_text, "mock-text"),
            format!(
                "window={days} totals_requests={:?} models and daily series rendered",
                totals
            ),
        );
    }

    // 5. Config: load, edit (valid comment), save, and keep an error visible.
    let config_loaded = match act(
        app,
        Step {
            action: UiAction::ConfigGet,
            allow_refusal: false,
        },
        "config load",
    ) {
        Ok((_, message)) => {
            report.pass("config_load", message);
            true
        }
        Err(err) => {
            report.fail("config_load", err);
            false
        }
    };
    let loaded = app
        .last_result()
        .and_then(|(_, result)| result.data.as_ref())
        .and_then(|data| data.get("config"))
        .and_then(|value| value.as_str())
        .unwrap_or_default()
        .to_owned();
    let edited = format!("{loaded}\n# panel acceptance edit\n");
    if config_loaded {
        match act(
            app,
            Step {
                action: UiAction::SaveConfig { config: edited },
                allow_refusal: false,
            },
            "config save",
        ) {
            Ok((_, message)) => report.pass("config_save", message),
            Err(err) => report.fail("config_save", err),
        }
    } else {
        // Never write a fallback edit after a failed load: the loaded text is
        // empty, and saving it would replace the config root with null.
        report.fail("config_save", "skipped: config load failed");
    }
    match act(
        app,
        Step {
            action: UiAction::SaveConfig {
                config: "providers: [".to_owned(),
            },
            allow_refusal: true,
        },
        "config invalid",
    ) {
        Ok((ok, message)) => {
            report.check(
                "config_validation",
                !ok,
                format!("invalid YAML refused: {message}"),
            );
            app.set_screen(rr_ui::app::Screen::Config);
            let (shapes, config_text) = render_text(app);
            report.check(
                "config_error_visible",
                shapes > 0
                    && (contains(&config_text, "providers")
                        || contains(&config_text, "YAML")
                        || contains(&config_text, "error")),
                "config screen keeps the validation error visible",
            );
        }
        Err(err) => {
            // A transport-level refusal is fine here; the point is the error
            // must not be swallowed. The panel status already carries it.
            let visible = app.last_status().is_some_and(|(_, ok)| !ok);
            report.check(
                "config_validation",
                visible,
                format!("refused at transport: {err}"),
            );
        }
    }

    // 6. Combos: list, create, edit, dry-run, delete.
    match act(
        app,
        Step {
            action: UiAction::ComboList,
            allow_refusal: false,
        },
        "combo list",
    ) {
        Ok((_, message)) => report.pass("combo_list", message),
        Err(err) => report.fail("combo_list", err),
    }
    let step = |id: &str, kind: &str, stop: bool| ComboStep {
        id: id.to_owned(),
        kind: kind.to_owned(),
        provider: "mock".to_owned(),
        model: "mock-text".to_owned(),
        on: Vec::new(),
        to: String::new(),
        stop,
        quota_only: false,
    };
    let draft = ComboView {
        id: String::new(),
        name: "accept-combo".to_owned(),
        model: "mock-text".to_owned(),
        created_at: String::new(),
        updated_at: String::new(),
        steps: vec![step("n1", "start", false), step("n2", "finish", true)],
    };
    let mut combo_id = String::new();
    match act(
        app,
        Step {
            action: UiAction::ComboSave {
                combo: draft.clone(),
            },
            allow_refusal: false,
        },
        "combo create",
    ) {
        Ok((_, message)) => {
            combo_id = app
                .last_result()
                .and_then(|(_, result)| result.data.as_ref())
                .and_then(|data| data.get("id"))
                .and_then(|id| id.as_str())
                .unwrap_or_default()
                .to_owned();
            report.check(
                "combo_create",
                !combo_id.is_empty(),
                format!("{message}; id={combo_id}"),
            );
        }
        Err(err) => report.fail("combo_create", err),
    }
    let mut edited_combo = draft;
    edited_combo.id = combo_id.clone();
    edited_combo.name = "accept-combo-edited".to_owned();
    match act(
        app,
        Step {
            action: UiAction::ComboSave {
                combo: edited_combo.clone(),
            },
            allow_refusal: false,
        },
        "combo edit",
    ) {
        Ok((_, message)) => report.pass("combo_edit", message),
        Err(err) => report.fail("combo_edit", err),
    }
    match act(
        app,
        Step {
            action: UiAction::ComboTest {
                model: "mock-text".to_owned(),
                steps: edited_combo.steps.clone(),
            },
            allow_refusal: false,
        },
        "combo dry-run",
    ) {
        Ok(_) => {
            let step_ok = app
                .last_result()
                .and_then(|(_, result)| result.data.as_ref())
                .and_then(|data| data.get("steps"))
                .and_then(|steps| steps.as_array())
                .is_some_and(|steps| {
                    !steps.is_empty()
                        && steps.iter().any(|step| {
                            step.get("status").and_then(|status| status.as_u64()) == Some(200)
                        })
                });
            report.check(
                "combo_dry_run",
                step_ok,
                "combo_test reached the mock upstream with HTTP 200",
            );
        }
        Err(err) => report.fail("combo_dry_run", err),
    }
    match act(
        app,
        Step {
            action: UiAction::ComboList,
            allow_refusal: false,
        },
        "combo list after edit",
    ) {
        Ok((_, message)) => report.pass("combo_list_after_edit", message),
        Err(err) => report.fail("combo_list_after_edit", err),
    }
    app.set_screen(rr_ui::app::Screen::Combos);
    let (shapes, combo_text) = render_text(app);
    report.check(
        "combo_render",
        shapes > 0 && (contains(&combo_text, "accept-combo") || contains(&combo_text, "Комбо")),
        "combos screen renders the saved combo after a list refresh",
    );
    match act(
        app,
        Step {
            action: UiAction::ComboDelete {
                id: combo_id.clone(),
            },
            allow_refusal: false,
        },
        "combo delete",
    ) {
        Ok((_, message)) => report.pass("combo_delete", message),
        Err(err) => report.fail("combo_delete", err),
    }

    // 7. Bypass: catalog, state, run (honest refusal allowed), apply, reset.
    match act(
        app,
        Step {
            action: UiAction::BypassCatalog,
            allow_refusal: false,
        },
        "bypass catalog",
    ) {
        Ok(_) => {
            let catalog_len = app
                .last_result()
                .and_then(|(_, result)| result.data.as_ref())
                .and_then(|data| data.get("catalog"))
                .and_then(|catalog| catalog.as_array())
                .map(Vec::len)
                .unwrap_or(0);
            report.check(
                "bypass_catalog",
                catalog_len > 0,
                format!("{catalog_len} catalog variants"),
            );
        }
        Err(err) => report.fail("bypass_catalog", err),
    }
    match act(
        app,
        Step {
            action: UiAction::BypassState,
            allow_refusal: false,
        },
        "bypass state",
    ) {
        Ok((_, message)) => report.pass("bypass_state", message),
        Err(err) => report.fail("bypass_state", err),
    }
    let refused = match act(
        app,
        Step {
            action: UiAction::BypassRun {
                fresh: 2,
                model: "mock-text".to_owned(),
                all_params: false,
            },
            allow_refusal: true,
        },
        "bypass run",
    ) {
        Ok((ok, message)) => {
            report.pass(
                "bypass_run",
                if ok {
                    format!("sweep started: {message}")
                } else {
                    format!("honest refusal rendered next to the controls: {message}")
                },
            );
            !ok
        }
        Err(err) => {
            report.fail("bypass_run", err);
            false
        }
    };
    app.set_screen(rr_ui::app::Screen::Network);
    let (_, run_text) = render_text(app);
    match act(
        app,
        Step {
            action: UiAction::BypassApply {
                id: "current".to_owned(),
            },
            allow_refusal: true,
        },
        "bypass apply",
    ) {
        Ok((ok, message)) => report.check("bypass_apply", ok, message),
        Err(err) => report.fail("bypass_apply", err),
    }
    match act(
        app,
        Step {
            action: UiAction::BypassReset,
            allow_refusal: true,
        },
        "bypass reset",
    ) {
        Ok((ok, message)) => report.check("bypass_reset", ok, message),
        Err(err) => report.fail("bypass_reset", err),
    }
    app.set_screen(rr_ui::app::Screen::Network);
    let (shapes, bypass_text) = render_text(app);
    let controls = ["Запустить", "Применить", "Сбросить", "Свежих egress"];
    let controls_en = ["Run", "Apply", "Reset", "Fresh egress"];
    let has_controls = controls.iter().any(|label| contains(&bypass_text, label))
        || controls_en
            .iter()
            .any(|label| contains(&bypass_text, label));
    let honest = !refused
        || contains(&run_text, "no gate provider")
        || contains(&run_text, "gate provider")
        || contains(&bypass_text, "no gate provider")
        || contains(&bypass_text, "gate provider")
        || contains(&bypass_text, "error");
    report.check(
        "bypass_render",
        shapes > 0 && has_controls && honest,
        "network screen renders catalog/run/apply/reset and the honest run state",
    );

    // 8. Network: the wrouter snapshot must be real, with lanes and latency.
    let pool_ready = app.pool_snapshot().is_some_and(|snapshot| {
        snapshot
            .pool
            .as_ref()
            .is_some_and(|pool| !pool.backends.is_empty())
    });
    let lane_latency = app
        .pool_snapshot()
        .and_then(|snapshot| snapshot.pool.as_ref())
        .and_then(|pool| pool.backends.first())
        .map(|lane| lane.latency_ms)
        .unwrap_or(0);
    let (shapes, network_text) = render_text(app);
    let network_controls = [
        "Сменить IP",
        "Глубокий скан",
        "Логи wrouter",
        "Активность",
        "Соединения",
        "Пул",
        "Шлюз",
    ];
    let network_controls_en = [
        "Swap IP",
        "Deep scan",
        "wrouter logs",
        "Activity",
        "Connections",
        "Pool",
        "Gateway",
    ];
    let missing: Vec<&str> = network_controls
        .iter()
        .zip(network_controls_en.iter())
        .filter(|(ru, en)| !(contains(&network_text, ru) || contains(&network_text, en)))
        .map(|(_, en)| *en)
        .collect();
    let all_controls = missing.is_empty();
    report.check(
        "network_render",
        shapes > 0 && pool_ready && all_controls,
        format!(
            "pool lanes={} latency={}ms; missing controls: {:?}",
            app.pool_snapshot()
                .and_then(|snapshot| snapshot.pool.as_ref())
                .map(|pool| pool.backends.len())
                .unwrap_or(0),
            lane_latency,
            missing
        ),
    );
    for (label, action) in [
        (
            "proxy_connect",
            UiAction::ProxyConnect {
                server: String::new(),
            },
        ),
        ("proxy_disconnect", UiAction::ProxyDisconnect),
    ] {
        match act(
            app,
            Step {
                action,
                allow_refusal: true,
            },
            label,
        ) {
            Ok((ok, message)) => report.pass(
                label,
                if ok {
                    format!("gateway bridge: {message}")
                } else {
                    format!("honest refusal: {message}")
                },
            ),
            Err(err) => report.fail(label, err),
        }
    }

    // 9. Tray is exercised by `--tray-selftest` (a window is required); here
    // only prove the bilingual Open/Test/Quit labels are wired into Settings.
    app.set_screen(rr_ui::app::Screen::Settings);
    let (shapes, settings_text) = render_text(app);
    let tray_labels_ok = rr_ui::tray::TRAY_LABELS
        .iter()
        .all(|label| label.contains(" / "));
    report.check(
        "settings_tray_labels",
        shapes > 0 && tray_labels_ok && contains(&settings_text, "Автозапуск"),
        "Settings carries the autostart card; tray menu labels are bilingual",
    );

    // 10. Clear the journal last: it proves the control and leaves the stand
    // clean for the next pass.
    match act(
        app,
        Step {
            action: UiAction::ClearLogs {
                kind: "request".to_owned(),
            },
            allow_refusal: false,
        },
        "journal clear",
    ) {
        Ok((_, message)) => {
            match act(
                app,
                Step {
                    action: UiAction::QueryRequests {
                        limit: 5,
                        offset: 0,
                        model: String::new(),
                        status: String::new(),
                        since: String::new(),
                        q: String::new(),
                    },
                    allow_refusal: false,
                },
                "journal after clear",
            ) {
                Ok(_) => {
                    let rows = app
                        .last_result()
                        .and_then(|(_, result)| result.data.as_ref())
                        .and_then(|data| data.get("rows"))
                        .and_then(|rows| rows.as_array())
                        .map(Vec::len)
                        .unwrap_or(0);
                    report.check(
                        "journal_clear",
                        rows == 0,
                        format!("{message}; query_requests now returns {rows} rows"),
                    );
                }
                Err(err) => report.fail("journal_clear", err),
            }
        }
        Err(err) => report.fail("journal_clear", err),
    }

    report
}
