//! Live wrouter pool tab for split deployments.
//!
//! In a split deployment the gateway snapshot has no pool subsystem
//! (`unavailable: ["pool: ..."]`) while the panel holds its own
//! [`PoolSnapshot`] from wrouter's v1 API. This module renders that live
//! snapshot on the Pool tab and emits [`PoolAction`]s that the caller must
//! dispatch through the existing [`crate::pool_api::PoolSession`] path.
//!
//! Honesty rules carried over from the Network tab:
//! * a counter the daemon did not report stays `—`, never zero;
//! * a failed section keeps its structured HTTP error (`501` included);
//! * the lane table shows only fields wrouter actually reports (score is not
//!   part of the v1 backend object, so it renders `—`).
//!
//! The caller decides when to use this view: only when the gateway pool is
//! unavailable *and* [`has_live_data`] is true. With both sources absent the
//! existing "pool unavailable" screen stays.

use eframe::egui::{self, Button, RichText, ScrollArea, Ui};

use crate::i18n::{tr, Lang};
use crate::model::{PoolSectionError, PoolSnapshot};
use crate::pool_api::{PoolAction, PoolConnectionState};
use crate::theme::Palette;
use crate::widgets::{badge, card, dot, kpi, section};

/// Data the Pool tab needs from the panel's wrouter session.
pub struct LivePoolTab<'a> {
    pub snapshot: &'a PoolSnapshot,
    pub conn: PoolConnectionState,
    pub endpoint: &'a str,
    /// Why the gateway snapshot does not carry a pool, shown verbatim.
    pub gateway_reason: &'a str,
    /// Last action result text and whether it succeeded.
    pub action_status: Option<(&'a str, bool)>,
    /// Session/transport error, shown as-is.
    pub error: Option<&'a str>,
}

/// `true` when wrouter reported at least one pool-shaped section. An empty
/// snapshot (or one where every request failed without a 200 body) must fall
/// through to the existing gateway/n-a rendering.
pub fn has_live_data(snapshot: &PoolSnapshot) -> bool {
    snapshot.pool.is_some() || snapshot.status.is_some()
}

/// Live wrouter form fields that are not part of the snapshot. They live in
/// egui memory so the module needs no extra state on the panel shell.
#[derive(Clone, Debug)]
struct PoolForm {
    armed_rotate: bool,
    armed_retunnel: bool,
    armed_redraw_pool: bool,
    scan_timeout_ms: u32,
    scan_ipv4: bool,
    pool_enabled: bool,
    pool_size: usize,
    pool_set_touched: bool,
}

impl Default for PoolForm {
    fn default() -> Self {
        Self {
            armed_rotate: false,
            armed_retunnel: false,
            armed_redraw_pool: false,
            scan_timeout_ms: 3_000,
            scan_ipv4: true,
            pool_enabled: true,
            pool_size: 0,
            pool_set_touched: false,
        }
    }
}

impl PoolForm {
    /// Adopt daemon values until the operator edits the pool-set controls.
    fn adopt(&mut self, snapshot: &PoolSnapshot) {
        if self.pool_set_touched {
            return;
        }
        if let Some(pool) = &snapshot.pool {
            self.pool_enabled = pool.enabled;
            if pool.size > 0 {
                self.pool_size = pool.size;
            }
        }
    }
}

/// Render the Pool tab from the live wrouter snapshot. Every control pushes
/// exactly one [`PoolAction`]; the caller executes them on the pool session.
pub fn live_pool_tab(
    ui: &mut Ui,
    p: &Palette,
    lang: Lang,
    tab: LivePoolTab<'_>,
    actions: &mut Vec<PoolAction>,
) {
    let form_id = ui.make_persistent_id("rr-pool-live-form");
    let mut form = ui
        .data(|data| data.get_temp::<PoolForm>(form_id))
        .unwrap_or_default();
    form.adopt(tab.snapshot);

    headline(
        ui,
        p,
        tr(lang, "Пул / Egress", "Pool / Egress"),
        tr(
            lang,
            "живой пул wrouter: лайны, /64-группы и ротация",
            "live wrouter pool: lanes, /64 groups and rotation",
        ),
    );
    ui.add_space(6.0);
    ui.horizontal_wrapped(|ui| {
        badge(ui, p, tab.conn.label(), pool_conn_color(p, tab.conn));
        if !tab.endpoint.is_empty() {
            ui.label(mono(&format!("wrouter {}", tab.endpoint), 10.5, p.faint));
        }
        if let Some((text, ok)) = tab.action_status {
            ui.label(RichText::new(truncate(text, 120)).size(10.5).color(if ok {
                p.ok
            } else {
                p.err
            }));
        }
    });
    if let Some(err) = tab.error {
        ui.add_space(2.0);
        ui.label(
            RichText::new(truncate(err, 240))
                .size(10.5)
                .monospace()
                .color(p.err),
        );
    }

    ui.add_space(6.0);
    card(ui, p, |ui| {
        section(
            ui,
            p,
            tr(lang, "Источник пула", "Pool source"),
            tr(
                lang,
                "gateway -> wrouter fallback",
                "gateway -> wrouter fallback",
            ),
        );
        ui.label(
            RichText::new(format!(
                "{}: {}",
                tr(
                    lang,
                    "gateway не отдаёт пул, показан живой wrouter",
                    "gateway has no pool, showing live wrouter",
                ),
                truncate(tab.gateway_reason, 200)
            ))
            .size(10.5)
            .color(p.faint),
        );
        if let Some(status) = tab.snapshot.status.as_ref() {
            ui.horizontal_wrapped(|ui| {
                badge(
                    ui,
                    p,
                    if status.connected {
                        tr(lang, "ПОДКЛЮЧЕН", "CONNECTED")
                    } else {
                        tr(lang, "ОТКЛЮЧЕН", "DISCONNECTED")
                    },
                    if status.connected { p.ok } else { p.warn },
                );
                if !status.public_ip.is_empty() {
                    ui.label(mono(
                        &format!(
                            "{}: {}",
                            tr(lang, "публичный IP", "public IP"),
                            status.public_ip
                        ),
                        10.5,
                        p.text,
                    ));
                }
                if !status.mode.is_empty() {
                    ui.label(mono(
                        &format!("{} {}", tr(lang, "режим", "mode"), status.mode),
                        10.5,
                        p.dim,
                    ));
                }
                if !status.version.is_empty() {
                    ui.label(mono(&format!("v{}", status.version), 10.5, p.faint));
                }
                if !status.active_account_id.is_empty() {
                    ui.label(mono(
                        &format!(
                            "{}: {}",
                            tr(lang, "аккаунт", "account"),
                            status.active_account_id
                        ),
                        10.5,
                        p.faint,
                    ));
                }
            });
        } else if let Some(err) = tab.snapshot.status_error.as_ref() {
            pool_error_line(ui, p, lang, err);
        }
    });

    let errors = tab.snapshot.section_errors();
    if !errors.is_empty() {
        ui.add_space(8.0);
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
                        RichText::new(truncate(&err.render(), 220))
                            .size(10.5)
                            .monospace()
                            .color(if err.unavailable() { p.warn } else { p.err }),
                    );
                });
            }
        });
    }

    let view = tab.snapshot.pool.as_ref();
    let status = tab.snapshot.status.as_ref();
    let known = view.is_some() || status.is_some();
    let (up, total) = match (view, status) {
        (Some(view), _) => (
            view.up(),
            if view.size > 0 {
                view.size
            } else {
                view.backends.len()
            },
        ),
        (None, Some(status)) => (status.pool_active, status.pool_size),
        (None, None) => (0, 0),
    };
    let up_value = if known {
        format!("{up}/{total}")
    } else {
        "n/a".to_owned()
    };
    let up_sub = if view.is_some() {
        tr(lang, "лайнов поднято", "lanes up").to_owned()
    } else if status.is_some() {
        tr(
            lang,
            "только status: лайны не сообщены",
            "status only: lanes not reported",
        )
        .to_owned()
    } else {
        tab.snapshot
            .pool_error
            .as_ref()
            .map(|err| truncate(&err.render(), 62))
            .unwrap_or_default()
    };
    let unique_value = match status {
        Some(status) => status.pool_unique.to_string(),
        None => "—".to_owned(),
    };
    let unique_sub = match (status, tab.snapshot.status_error.as_ref()) {
        (Some(_), _) => tr(lang, "группы egress", "egress groups").to_owned(),
        (None, Some(err)) => truncate(&err.render(), 62),
        (None, None) => tr(lang, "status не сообщён", "status not reported").to_owned(),
    };
    let epoch_value = view
        .and_then(|view| view.epoch)
        .map(|epoch| epoch.to_string())
        .unwrap_or_else(|| "—".to_owned());
    let epoch_sub = status
        .map(|status| {
            format!(
                "{} · {}s",
                if status.rotate_mode.is_empty() {
                    "?"
                } else {
                    &status.rotate_mode
                },
                status.rotate_interval_s
            )
        })
        .unwrap_or_else(|| tr(lang, "ротация неизвестна", "rotation unknown").to_owned());
    let state_value = view
        .map(|view| {
            if view.state.is_empty() {
                "—".to_owned()
            } else {
                view.state.clone()
            }
        })
        .unwrap_or_else(|| {
            if status.is_some() {
                "—".to_owned()
            } else {
                "n/a".to_owned()
            }
        });
    let state_sub = view
        .map(|view| {
            if view.enabled {
                tr(lang, "включён", "enabled").to_owned()
            } else {
                tr(lang, "выключен", "disabled").to_owned()
            }
        })
        .unwrap_or_else(|| {
            status
                .map(|status| {
                    if status.pool_enabled {
                        tr(lang, "включён", "enabled").to_owned()
                    } else {
                        tr(lang, "выключен", "disabled").to_owned()
                    }
                })
                .unwrap_or_default()
        });

    ui.add_space(8.0);
    ui.columns(4, |cols| {
        kpi(
            &mut cols[0],
            p,
            tr(lang, "Подняты", "Up"),
            &up_value,
            &up_sub,
            if known && up == total { p.ok } else { p.warn },
        );
        kpi(
            &mut cols[1],
            p,
            tr(lang, "Уникальные /64", "Unique /64"),
            &unique_value,
            &unique_sub,
            if status.is_some() { p.info } else { p.faint },
        );
        kpi(
            &mut cols[2],
            p,
            tr(lang, "Эпоха", "Epoch"),
            &epoch_value,
            &epoch_sub,
            if view.is_some() { p.accent } else { p.faint },
        );
        kpi(
            &mut cols[3],
            p,
            tr(lang, "Состояние", "State"),
            &state_value,
            &state_sub,
            if view.is_some_and(|view| view.enabled && view.up() > 0) {
                p.ok
            } else {
                p.warn
            },
        );
    });

    ui.add_space(8.0);
    card(ui, p, |ui| {
        section(
            ui,
            p,
            tr(lang, "Управление", "Controls"),
            tr(lang, "через wrouter v1", "via wrouter v1"),
        );
        ui.horizontal_wrapped(|ui| {
            let rotate_label = if form.armed_rotate {
                tr(lang, "Ротировать пул? ещё раз", "Rotate pool? click again")
            } else {
                tr(lang, "Ротировать пул", "Rotate pool")
            };
            if ui.add(Button::new(rotate_label)).clicked() {
                if form.armed_rotate {
                    actions.push(PoolAction::RotatePool);
                    form.armed_rotate = false;
                } else {
                    form.armed_rotate = true;
                }
            }
            if form.armed_rotate && ui.small_button("×").clicked() {
                form.armed_rotate = false;
            }
            if ui
                .button(tr(lang, "Сменить IP", "Swap IP"))
                .on_hover_text(tr(
                    lang,
                    "swap_ip: переключить активный аккаунт и перерисовать его лайны",
                    "swap_ip: activate the next account and redraw its lanes",
                ))
                .clicked()
            {
                actions.push(PoolAction::SwapIp);
            }
            let retunnel_label = if form.armed_retunnel {
                tr(lang, "Retunnel? ещё раз", "Retunnel? click again")
            } else {
                tr(lang, "Retunnel (новый /64)", "Retunnel (fresh /64)")
            };
            if ui
                .add_enabled(
                    view.is_some_and(|view| view.enabled),
                    Button::new(retunnel_label),
                )
                .on_hover_text(tr(
                    lang,
                    "POST /api/v1/pool/retunnel: переспавнить все воркеры на текущих аккаунтах",
                    "POST /api/v1/pool/retunnel: respawn every worker on its current account",
                ))
                .clicked()
            {
                if form.armed_retunnel {
                    actions.push(PoolAction::RetunnelPool);
                    form.armed_retunnel = false;
                } else {
                    form.armed_retunnel = true;
                }
            }
            if form.armed_retunnel && ui.small_button("×").clicked() {
                form.armed_retunnel = false;
            }
            let redraw_ids: Vec<String> = view
                .map(|view| {
                    view.backends
                        .iter()
                        .map(|backend| backend.id.clone())
                        .filter(|id| !id.is_empty())
                        .collect()
                })
                .unwrap_or_default();
            let redraw_label = if form.armed_redraw_pool {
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
                if form.armed_redraw_pool {
                    actions.push(PoolAction::RedrawPool { ids: redraw_ids });
                    form.armed_redraw_pool = false;
                } else {
                    form.armed_redraw_pool = true;
                }
            }
            if form.armed_redraw_pool && ui.small_button("×").clicked() {
                form.armed_redraw_pool = false;
            }
            ui.separator();
            ui.checkbox(&mut form.pool_enabled, tr(lang, "включён", "enabled"));
            let size_label = ui.label(tr(lang, "размер", "size"));
            ui.add(egui::DragValue::new(&mut form.pool_size).range(0..=64))
                .labelled_by(size_label.id)
                .on_hover_text(tr(lang, "размер пула", "pool size"));
            if ui
                .button(tr(lang, "Применить набор", "Apply pool set"))
                .on_hover_text(tr(
                    lang,
                    "set_pool: пересоздать набор лайнов; 501 от демона будет показан как есть",
                    "set_pool: rebuild the lane set; a daemon 501 is shown as-is",
                ))
                .clicked()
            {
                form.pool_set_touched = true;
                actions.push(PoolAction::SetPool {
                    enabled: form.pool_enabled,
                    size: form.pool_size,
                });
            }
            if form.armed_rotate {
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
        });
        ui.add_space(4.0);
        ui.horizontal_wrapped(|ui| {
            let timeout_label = ui.label(
                RichText::new(tr(lang, "таймаут, мс", "timeout, ms"))
                    .size(10.5)
                    .color(p.faint),
            );
            ui.add(
                egui::DragValue::new(&mut form.scan_timeout_ms)
                    .range(200..=60_000)
                    .speed(100.0),
            )
            .labelled_by(timeout_label.id);
            ui.checkbox(&mut form.scan_ipv4, "IPv4");
            if ui
                .button(tr(lang, "Глубокий скан", "Deep scan"))
                .on_hover_text(tr(
                    lang,
                    "deep_scan_servers: расширенный перебор endpoint'ов",
                    "deep_scan_servers: wider endpoint scan",
                ))
                .clicked()
            {
                actions.push(PoolAction::DeepScanServers {
                    timeout_ms: form.scan_timeout_ms,
                    ipv4: form.scan_ipv4,
                });
            }
            if let Some(status) = status {
                ui.separator();
                ui.label(
                    RichText::new(format!(
                        "{} {} · {} {}",
                        tr(lang, "пул", "pool"),
                        if status.pool_enabled {
                            tr(lang, "включён", "enabled")
                        } else {
                            tr(lang, "выключен", "disabled")
                        },
                        status.pool_active,
                        tr(lang, "активных", "active")
                    ))
                    .size(10.5)
                    .color(p.faint),
                );
            }
        });
    });

    ui.add_space(8.0);
    card(ui, p, |ui| {
        let count = view.map(|view| view.backends.len()).unwrap_or(0);
        section(
            ui,
            p,
            tr(lang, "Лайны", "Lanes"),
            &format!("{count} {}", tr(lang, "записей", "records")),
        );
        if let Some(err) = tab.snapshot.pool_error.as_ref() {
            pool_error_line(ui, p, lang, err);
        } else if let Some(view) = view {
            if view.backends.is_empty() {
                ui.label(
                    RichText::new(tr(lang, "лайнов нет", "no lanes"))
                        .size(11.0)
                        .color(p.warn),
                );
            } else {
                ScrollArea::horizontal()
                    .id_salt("pool-live-backends-scroll")
                    .auto_shrink([false, true])
                    .show(ui, |ui| {
                        egui::Grid::new("pool-live-backends-grid")
                            .num_columns(8)
                            .spacing([12.0, 6.0])
                            .striped(true)
                            .show(ui, |ui| {
                                table_head(
                                    ui,
                                    p,
                                    &[
                                        "Lane",
                                        "Proxy",
                                        "Exit IP",
                                        "/64",
                                        tr(lang, "Статус", "State"),
                                        "Score",
                                        tr(lang, "Задержка", "Latency"),
                                        tr(lang, "Ошибка", "Error"),
                                    ],
                                );
                                for backend in &view.backends {
                                    ui.label(mono(&backend.id, 10.5, p.text)).on_hover_text(
                                        format!(
                                            "{} · {} · {}{}",
                                            backend.endpoint,
                                            if backend.colo.is_empty() {
                                                "—"
                                            } else {
                                                &backend.colo
                                            },
                                            if backend.country.is_empty() {
                                                "—"
                                            } else {
                                                &backend.country
                                            },
                                            if backend.anycast { " · anycast" } else { "" }
                                        ),
                                    );
                                    ui.label(mono(
                                        if backend.http_addr.is_empty() {
                                            &backend.socks_addr
                                        } else {
                                            &backend.http_addr
                                        },
                                        10.5,
                                        p.dim,
                                    ));
                                    ui.label(mono(
                                        if backend.public_ip.is_empty() {
                                            "—"
                                        } else {
                                            &backend.public_ip
                                        },
                                        10.5,
                                        p.text,
                                    ));
                                    ui.label(mono(
                                        &group64(&backend.public_ip)
                                            .unwrap_or_else(|| "—".to_owned()),
                                        10.5,
                                        p.dim,
                                    ));
                                    endpoint_state_chip(ui, p, &backend.state);
                                    ui.label(
                                        RichText::new("—").size(11.0).monospace().color(p.faint),
                                    )
                                    .on_hover_text(tr(
                                        lang,
                                        "wrouter v1 backend не сообщает score",
                                        "the wrouter v1 backend reports no score",
                                    ));
                                    ui.label(mono(
                                        &if backend.latency_ms == 0 {
                                            "—".to_owned()
                                        } else {
                                            format!("{} ms", backend.latency_ms)
                                        },
                                        10.5,
                                        p.dim,
                                    ));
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
                                    )
                                    .on_hover_text(&backend.err);
                                    ui.end_row();
                                }
                            });
                    });
            }
        } else {
            ui.label(
                RichText::new(tr(
                    lang,
                    "пул не сообщён: GET /api/v1/pool не вернул тело",
                    "pool was not reported: GET /api/v1/pool returned no body",
                ))
                .size(11.0)
                .color(p.warn),
            );
        }
    });

    ui.data_mut(|data| data.insert_temp(form_id, form));
}

fn headline(ui: &mut Ui, p: &Palette, title: &str, sub: &str) {
    ui.horizontal(|ui| {
        ui.vertical(|ui| {
            ui.label(RichText::new(title).size(20.0).strong().color(p.text));
            if !sub.is_empty() {
                ui.label(RichText::new(sub).size(11.0).color(p.faint));
            }
        });
    });
}

fn mono(text: &str, size: f32, color: egui::Color32) -> RichText {
    RichText::new(text).size(size).monospace().color(color)
}

fn table_head(ui: &mut Ui, p: &Palette, cols: &[&str]) {
    for col in cols {
        ui.label(RichText::new(*col).size(10.0).color(p.faint).strong());
    }
    ui.end_row();
}

fn truncate(text: &str, max: usize) -> String {
    let text = text.trim();
    if text.chars().count() <= max {
        text.to_owned()
    } else {
        let cut: String = text.chars().take(max).collect();
        format!("{cut}…")
    }
}

fn pool_conn_color(p: &Palette, state: PoolConnectionState) -> egui::Color32 {
    match state {
        PoolConnectionState::Connected => p.ok,
        PoolConnectionState::Connecting => p.info,
        PoolConnectionState::Partial => p.warn,
        PoolConnectionState::Unavailable | PoolConnectionState::Stopped => p.err,
    }
}

fn pool_error_line(ui: &mut Ui, p: &Palette, lang: Lang, err: &PoolSectionError) {
    ui.label(
        RichText::new(format!(
            "{}: {}",
            tr(lang, "недоступно", "unavailable"),
            truncate(&err.render(), 240)
        ))
        .size(11.0)
        .color(if err.unavailable() { p.warn } else { p.err }),
    );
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
    let text = if matches!(
        normalized.as_str(),
        "up" | "starting" | "scanning" | "cooldown" | "down"
    ) {
        label.to_owned()
    } else {
        label.to_ascii_uppercase()
    };
    badge(ui, p, &text, color);
}

/// First four hextets of an IPv6 exit address. `PoolBackend` carries the exit
/// IP but not a pre-computed group, so the table derives the /64 it belongs
/// to; IPv4 exits and mapped addresses render no group instead of a fake one.
fn group64(public_ip: &str) -> Option<String> {
    use std::net::Ipv6Addr;

    let addr: Ipv6Addr = public_ip.trim().parse().ok()?;
    if addr.to_ipv4_mapped().is_some() {
        return None;
    }
    let segments = addr.segments();
    if segments[..4].iter().all(|segment| *segment == 0) {
        return None;
    }
    Some(format!(
        "{:x}:{:x}:{:x}:{:x}::/64",
        segments[0], segments[1], segments[2], segments[3]
    ))
}
