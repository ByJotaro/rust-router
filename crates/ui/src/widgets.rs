//! Small shared widgets: cards, chips, KPI tiles, usage bars.

use std::sync::Arc;

use eframe::egui::{
    self, accesskit::Role, Align, Align2, Color32, CornerRadius, FontId, Frame, Label, Layout,
    Margin, Pos2, Rect, Response, RichText, Sense, Stroke, StrokeKind, TextEdit, Ui, UiBuilder,
    Vec2, WidgetInfo,
};

use crate::theme::{
    gradient_card_mesh, Palette, CARD_PAD_X, CARD_PAD_Y, CONTROL_H_MD, CONTROL_H_QUIET,
    CONTROL_H_SM, CONTROL_H_TABS, CORNER, CORNER_SM, MASTHEAD_H, PAGE_PAD_X, SPACE_2, SPACE_20,
    SPACE_4, TOOLBAR_GAP, TOOLBAR_PAD_X, TOOLBAR_PAD_Y,
};

/// Assigns an accessible role and label to a widget response. Shared by the
/// search field and every manually-wired screen control.
pub fn name_widget(response: &Response, role: Role, label: impl Into<String>) {
    let label = label.into();
    response.widget_info(|| WidgetInfo::labeled(role, response.enabled(), &label));
}

/// The fixed shell masthead shared by both native panels: one paper band with
/// the page title on the left and module controls on the right. It owns the OS
/// drag/double-click behaviour and the hairline plus accent mark under the
/// band, so the AI and WARP panels cannot drift apart.
pub fn masthead<R>(ui: &mut Ui, p: &Palette, add: impl FnOnce(&mut Ui) -> R) -> R {
    let drag_rect = egui::Rect::from_min_size(
        ui.max_rect().min,
        egui::vec2(ui.available_width(), MASTHEAD_H),
    );
    let drag = ui.interact(
        drag_rect,
        ui.scope_id().with("rr-masthead-drag"),
        Sense::click_and_drag(),
    );
    if drag.drag_started() {
        ui.ctx().send_viewport_cmd(egui::ViewportCommand::StartDrag);
    }
    if drag.double_clicked() {
        let maximized = ui
            .ctx()
            .input(|input| input.viewport().maximized.unwrap_or(false));
        ui.ctx()
            .send_viewport_cmd(egui::ViewportCommand::Maximized(!maximized));
    }
    let response = Frame::new()
        .fill(p.paper)
        .inner_margin(Margin::symmetric(PAGE_PAD_X as i8, 0))
        .show(ui, |ui| {
            ui.allocate_ui_with_layout(
                Vec2::new(ui.available_width(), MASTHEAD_H),
                Layout::left_to_right(egui::Align::Center),
                |ui| add(ui),
            )
            .inner
        });
    let band = response.response.rect;
    let full = ui.max_rect();
    ui.painter().rect_filled(
        egui::Rect::from_min_max(
            egui::pos2(full.left(), band.bottom() - 1.0),
            egui::pos2(full.right(), band.bottom()),
        ),
        CornerRadius::ZERO,
        p.stroke.gamma_multiply(0.95),
    );
    ui.painter().rect_filled(
        egui::Rect::from_min_size(
            egui::pos2(full.left() + PAGE_PAD_X, band.bottom() - 1.0),
            Vec2::new(56.0, 2.0),
        ),
        CornerRadius::ZERO,
        p.accent,
    );
    for (offset, alpha) in [(1.0_f32, 20_u8), (2.0_f32, 9_u8)] {
        ui.painter().rect_filled(
            egui::Rect::from_min_max(
                egui::pos2(full.left(), band.bottom() + offset),
                egui::pos2(full.right(), band.bottom() + offset + 1.0),
            ),
            CornerRadius::ZERO,
            Color32::from_rgba_unmultiplied(0, 0, 0, alpha),
        );
    }
    response.inner
}

/// Header status pill shared by both modules: tinted fill, one hairline, a
/// state dot and 9.5 px mono text. Keeping one implementation means the mode
/// badge in the AI panel and the connection badge in WARP cannot diverge.
pub fn status_pill(ui: &mut Ui, text: &str, color: Color32) {
    Frame::new()
        .fill(color.gamma_multiply(0.10))
        .stroke(Stroke::new(1.0, color.gamma_multiply(0.42)))
        .corner_radius(CORNER_SM)
        .inner_margin(Margin::symmetric(9, 3))
        .show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.spacing_mut().item_spacing.x = 5.0;
                let (dot, _) = ui.allocate_exact_size(Vec2::splat(6.0), Sense::hover());
                ui.painter().circle_filled(dot.center(), 2.5, color);
                ui.label(RichText::new(text).size(9.5).monospace().color(color));
            });
        });
}

/// Flat page section: headings, tables and forms sit directly on the page
/// background, matching the Home and Request Journal hierarchy. Rounded
/// instrument cards remain reserved for compact facts and controls, never
/// for whole sections of a screen.
pub fn flat<R>(ui: &mut Ui, _p: &Palette, add: impl FnOnce(&mut Ui) -> R) -> R {
    add(ui)
}

/// Shared rounded toolbar surface for top-of-page filters and search rows.
/// It owns the panel fill, hairline border, corner radius, padding and row
/// gap so Provider filters, Journal filters and Daemon filters match.
pub fn toolbar_surface<R>(ui: &mut Ui, p: &Palette, add: impl FnOnce(&mut Ui) -> R) -> R {
    Frame::new()
        .fill(p.panel)
        .stroke(Stroke::new(1.0, p.stroke))
        .corner_radius(CORNER)
        .inner_margin(Margin::symmetric(TOOLBAR_PAD_X, TOOLBAR_PAD_Y))
        .show(ui, |ui| {
            ui.set_min_width(ui.available_width());
            ui.spacing_mut().item_spacing.x = TOOLBAR_GAP;
            add(ui)
        })
        .inner
}

/// Shared flat search input: no box or rounded surface, just one mono row
/// over a single underline that turns accent while focused.
pub fn search_field(
    ui: &mut Ui,
    p: &Palette,
    query: &mut String,
    hint: &str,
    accessibility_label: &str,
    width: f32,
) -> Response {
    const SEARCH_H: f32 = 26.0;
    let (rect, _) = ui.allocate_exact_size(Vec2::new(width, SEARCH_H), Sense::hover());
    let text_right = if query.is_empty() {
        rect.right()
    } else {
        rect.right() - 23.0
    };
    let text_rect = Rect::from_min_max(
        Pos2::new(rect.left(), rect.top() + 1.0),
        Pos2::new(text_right.max(rect.left() + 24.0), rect.bottom() - 3.0),
    );
    let mut child = ui.new_child(
        UiBuilder::new()
            .max_rect(text_rect)
            .layout(Layout::left_to_right(Align::Center)),
    );
    child.set_clip_rect(text_rect.intersect(ui.clip_rect()));
    child.visuals_mut().weak_text_color = Some(p.faint);
    let mut response = child.add_sized(
        text_rect.size(),
        TextEdit::singleline(query)
            .frame(Frame::NONE)
            .margin(Margin::symmetric(0, 0))
            .align(Align2::LEFT_CENTER)
            .font(FontId::monospace(11.5))
            .text_color(p.text)
            .hint_text(hint)
            .desired_width(text_rect.width()),
    );
    let focused = response.has_focus();
    let hovered = response.hovered() || ui.rect_contains_pointer(rect);
    let line_color = if focused {
        p.accent
    } else if hovered {
        p.stroke.gamma_multiply(2.1)
    } else {
        p.stroke.gamma_multiply(1.65)
    };
    let y = rect.bottom() - 0.5;
    ui.painter().line_segment(
        [Pos2::new(rect.left(), y), Pos2::new(rect.right(), y)],
        Stroke::new(1.0, line_color),
    );

    if !query.is_empty() {
        let clear_rect = Rect::from_min_size(
            Pos2::new(rect.right() - 20.0, rect.center().y - 10.0),
            Vec2::new(20.0, 20.0),
        );
        let clear = ui
            .interact(
                clear_rect,
                ui.scope_id().with("search-clear"),
                Sense::click(),
            )
            .on_hover_cursor(egui::CursorIcon::PointingHand);
        name_widget(&clear, Role::Button, format!("clear {accessibility_label}"));
        let c = clear_rect.center();
        let arm = 2.6;
        let color = if clear.hovered() { p.accent } else { p.faint };
        ui.painter().line_segment(
            [c + Vec2::new(-arm, -arm), c + Vec2::new(arm, arm)],
            Stroke::new(1.15, color),
        );
        ui.painter().line_segment(
            [c + Vec2::new(-arm, arm), c + Vec2::new(arm, -arm)],
            Stroke::new(1.15, color),
        );
        if clear.clicked() {
            query.clear();
            response.request_focus();
            response.mark_changed();
        }
    }
    name_widget(&response, Role::Search, accessibility_label);
    response
}

/// Compact outlined action for secondary toolbar controls that should not
/// grow to the full 30 px primary-button height.
pub fn compact_button(ui: &mut Ui, p: &Palette, label: &str) -> Response {
    ui.add(
        egui::Button::new(RichText::new(label).size(11.0).color(p.dim))
            .fill(Color32::TRANSPARENT)
            .stroke(Stroke::new(1.0, p.stroke))
            .corner_radius(CORNER_SM)
            .min_size(Vec2::new(0.0, CONTROL_H_SM)),
    )
}

pub fn card<R>(ui: &mut Ui, p: &Palette, add: impl FnOnce(&mut Ui) -> R) -> egui::InnerResponse<R> {
    // Reserve the background slots first so the rounded vertical gradient can
    // sit behind the frame content. This is the same `panel_alt -> panel`
    // surface used by the Home KPI cards; the old flat `panel` rectangle made
    // every secondary screen read as a separate, heavier component kit.
    let mesh_slot = ui.painter().add(egui::Shape::Noop);
    let border_slot = ui.painter().add(egui::Shape::Noop);
    let response = Frame::new()
        .inner_margin(Margin::symmetric(CARD_PAD_X, CARD_PAD_Y))
        .show(ui, |ui| {
            // A card is an instrument surface, not a label: it owns the full
            // column/page width. Without this one line every Settings card
            // shrank to its longest row and left ragged 260-425 px boxes.
            ui.set_min_width(ui.available_width());
            add(ui)
        });
    let rect = response.response.rect;
    if ui.is_rect_visible(rect) {
        let radius = CORNER.nw as f32;
        let mesh = gradient_card_mesh(rect, p.panel_alt, p.panel, radius);
        ui.painter().set(mesh_slot, egui::Shape::mesh(mesh));
        ui.painter().set(
            border_slot,
            egui::Shape::Rect(egui::epaint::RectShape::new(
                rect,
                CORNER,
                Color32::TRANSPARENT,
                Stroke::new(1.0, p.stroke),
                StrokeKind::Inside,
            )),
        );
    } else {
        ui.painter().set(mesh_slot, egui::Shape::Noop);
        ui.painter().set(border_slot, egui::Shape::Noop);
    }
    response
}

pub fn badge(ui: &mut Ui, _p: &Palette, text: &str, fg: Color32) -> Response {
    Frame::new()
        .fill(fg.gamma_multiply(0.13))
        .stroke(Stroke::new(1.0, fg.gamma_multiply(0.45)))
        .corner_radius(CORNER_SM)
        .inner_margin(Margin::symmetric(6, 1))
        .show(ui, |ui| {
            // A status chip is short by construction ("ПАУЗА", "MOCK"). The
            // old truncate flag let a narrow Grid column cut it to "ПАУ…"
            // even when the card had hundreds of pixels of spare width.
            ui.add(egui::Label::new(
                RichText::new(text).size(10.0).monospace().color(fg),
            ));
        })
        .response
        .on_hover_text(text)
}

pub fn dot(ui: &mut Ui, color: Color32, radius: f32) {
    let (rect, _) =
        ui.allocate_exact_size(egui::vec2(radius * 2.0 + 2.0, radius * 2.0), Sense::hover());
    ui.painter().circle_filled(rect.center(), radius, color);
}

pub fn kpi(ui: &mut Ui, p: &Palette, label: &str, value: &str, sub: &str, accent: Color32) {
    card(ui, p, |ui| {
        // Same typographic rhythm as the Home tiles: tracked mono eyebrow,
        // 28 px tabular figure, quiet caption and a 102 px outer card.
        ui.set_min_height(68.0);
        ui.add(Label::new(crate::home::spaced_job(
            &label.to_uppercase(),
            10.0,
            p.dim,
            1.4,
        )));
        ui.add_space(SPACE_4);
        ui.label(RichText::new(value).size(28.0).monospace().color(accent));
        ui.add_space(1.0);
        if !sub.is_empty() {
            ui.label(RichText::new(sub).size(10.0).monospace().color(p.dim));
        }
    });
}

pub fn bar(ui: &mut Ui, p: &Palette, frac: Option<f32>, color: Color32, width: f32) {
    let height = 6.0;
    let (rect, response) = ui.allocate_exact_size(egui::vec2(width, height), Sense::hover());
    ui.painter().rect_filled(rect, CornerRadius::same(3), p.bg);
    if let Some(frac) = frac {
        let f = frac.clamp(0.0, 1.0);
        if f > 0.0 {
            let filled =
                egui::Rect::from_min_size(rect.min, egui::vec2(rect.width() * f, rect.height()));
            ui.painter()
                .rect_filled(filled, CornerRadius::same(3), color);
        }
        response.on_hover_text(format!("{:.0}%", f * 100.0));
    } else {
        response.on_hover_text("unlimited");
    }
}

pub fn primary_button(ui: &mut Ui, p: &Palette, label: &str) -> Response {
    ui.add(
        egui::Button::new(RichText::new(label).size(12.0).strong().color(p.bg))
            .fill(p.accent)
            .stroke(Stroke::new(1.0, p.accent))
            .corner_radius(CORNER_SM)
            .min_size(egui::vec2(0.0, CONTROL_H_MD)),
    )
}

pub fn secondary_button(ui: &mut Ui, p: &Palette, label: &str) -> Response {
    ui.add(
        egui::Button::new(RichText::new(label).size(12.0).color(p.text))
            .fill(p.panel_alt)
            .stroke(Stroke::new(1.0, p.stroke))
            .corner_radius(CORNER_SM)
            .min_size(egui::vec2(0.0, CONTROL_H_MD)),
    )
}

pub fn quiet_button(ui: &mut Ui, p: &Palette, label: &str) -> Response {
    ui.add(
        egui::Button::new(RichText::new(label).size(12.0).color(p.dim))
            .fill(Color32::TRANSPARENT)
            .stroke(Stroke::NONE)
            .corner_radius(CORNER_SM)
            .min_size(egui::vec2(0.0, CONTROL_H_QUIET)),
    )
}

/// Flat section tabs with one short accent underline, matching the journal.
pub fn flat_tabs<T: Copy + PartialEq>(
    ui: &mut Ui,
    p: &Palette,
    items: &[(T, String)],
    selected: &mut T,
) -> bool {
    let mut changed = false;
    ui.horizontal(|ui| {
        ui.spacing_mut().item_spacing.x = SPACE_20;
        for (value, label) in items {
            let active = *selected == *value;
            let response = ui.add(
                egui::Button::new(RichText::new(label).size(12.0).color(if active {
                    p.text
                } else {
                    p.dim
                }))
                .frame(false)
                .min_size(egui::vec2(0.0, CONTROL_H_TABS)),
            );
            if active {
                let rect = response.rect;
                ui.painter().rect_filled(
                    egui::Rect::from_min_max(
                        egui::pos2(rect.left(), rect.bottom() - 2.0),
                        egui::pos2(rect.right(), rect.bottom()),
                    ),
                    CornerRadius::ZERO,
                    p.accent,
                );
            }
            if response.clicked() && !active {
                *selected = *value;
                changed = true;
            }
        }
    });
    changed
}

pub fn field_label(ui: &mut Ui, p: &Palette, text: &str) -> Response {
    ui.label(RichText::new(text).size(11.5).color(p.dim))
}

/// Centered modal with a blocking backdrop and the same graphite surface as
/// every panel. Returns the closure result and whether the modal asked to close.
pub fn modal<R>(
    ctx: &egui::Context,
    p: &Palette,
    id: &str,
    width: f32,
    add: impl FnOnce(&mut Ui) -> R,
) -> (R, bool) {
    let frame = Frame::new()
        .fill(p.panel)
        .stroke(Stroke::new(1.0, p.stroke))
        .corner_radius(CornerRadius::same(16))
        .inner_margin(Margin::same(20));
    let response = egui::Modal::new(egui::Id::unique(id))
        .backdrop_color(Color32::from_black_alpha(150))
        .frame(frame)
        .show(ctx, |ui| {
            ui.set_width(width);
            add(ui)
        });
    let close = response.should_close();
    (response.inner, close)
}

pub fn modal_header(ui: &mut Ui, p: &Palette, title: &str, subtitle: &str) -> bool {
    let mut close = false;
    ui.horizontal(|ui| {
        ui.vertical(|ui| {
            ui.spacing_mut().item_spacing.y = SPACE_2;
            ui.label(RichText::new(title).size(16.0).strong().color(p.text));
            if !subtitle.is_empty() {
                ui.label(RichText::new(subtitle).size(11.5).color(p.faint));
            }
        });
        ui.with_layout(Layout::right_to_left(Align::Min), |ui| {
            if ui
                .add(
                    egui::Button::new(RichText::new("×").size(17.0).color(p.dim))
                        .fill(Color32::TRANSPARENT)
                        .stroke(Stroke::NONE)
                        .corner_radius(CORNER_SM)
                        .min_size(egui::vec2(28.0, 28.0)),
                )
                .clicked()
            {
                close = true;
            }
        });
    });
    hline(ui, p);
    close
}

fn paint_switch(painter: &egui::Painter, p: &Palette, rect: egui::Rect, t: f32, enabled: bool) {
    let track = if !enabled {
        p.panel_alt
    } else {
        mix_widget_color(p.panel_alt, p.accent, t)
    };
    let stroke = if !enabled {
        p.stroke.gamma_multiply(0.6)
    } else {
        mix_widget_color(p.stroke, p.accent, t)
    };
    painter.rect_filled(rect, CornerRadius::same(rect.height() as u8 / 2), track);
    painter.rect_stroke(
        rect,
        CornerRadius::same(rect.height() as u8 / 2),
        Stroke::new(1.0, stroke),
        StrokeKind::Inside,
    );
    let radius = rect.height() * 0.5 - 4.0;
    let x = rect.left() + rect.height() * 0.5 + (rect.width() - rect.height()) * t;
    let knob = if enabled { p.text } else { p.faint };
    painter.circle_filled(Pos2::new(x, rect.center().y), radius, knob);
}

fn mix_widget_color(a: Color32, b: Color32, t: f32) -> Color32 {
    let t = t.clamp(0.0, 1.0);
    let lerp = |x: u8, y: u8| (x as f32 + (y as f32 - x as f32) * t).round() as u8;
    Color32::from_rgba_unmultiplied(
        lerp(a.r(), b.r()),
        lerp(a.g(), b.g()),
        lerp(a.b(), b.b()),
        lerp(a.a(), b.a()),
    )
}

/// An iOS-style switch: a pill track with a sliding round knob. Returns the
/// click response; callers check `.changed()` to persist a new value.
pub fn switch(ui: &mut Ui, p: &Palette, on: &mut bool) -> Response {
    let enabled = ui.is_enabled();
    let (rect, mut response) = ui.allocate_exact_size(Vec2::new(38.0, 22.0), Sense::click());
    if enabled && response.clicked() {
        *on = !*on;
        response.mark_changed();
    }
    let t = ui
        .ctx()
        .animate_bool_with_time(response.id.with("switch-knob"), *on && enabled, 0.14);
    paint_switch(ui.painter(), p, rect, t, enabled);
    response = response.on_hover_cursor(if enabled {
        egui::CursorIcon::PointingHand
    } else {
        egui::CursorIcon::Default
    });
    response
}

/// A settings-list row: label on the left rail, switch on the right rail,
/// whole row clickable and keyboard/accessibility labelled as a switch.
pub fn toggle_row(ui: &mut Ui, p: &Palette, on: &mut bool, label: &str) -> Response {
    let enabled = ui.is_enabled();
    let width = ui.available_width();
    let (rect, mut response) = ui.allocate_exact_size(Vec2::new(width, 38.0), Sense::click());
    if enabled && response.clicked() {
        *on = !*on;
        response.mark_changed();
    }
    let hover = ui.ctx().animate_bool_with_time(
        response.id.with("toggle-hover"),
        response.hovered() && enabled,
        0.12,
    );
    if hover > 0.0 {
        ui.painter().rect_filled(
            rect.shrink2(Vec2::new(4.0, 1.0)),
            CornerRadius::same(8),
            Color32::from_rgba_unmultiplied(
                p.raised.r(),
                p.raised.g(),
                p.raised.b(),
                (hover * 120.0) as u8,
            ),
        );
    }
    ui.painter().text(
        Pos2::new(rect.left() + 4.0, rect.center().y),
        Align2::LEFT_CENTER,
        label,
        crate::theme::semibold(13.0),
        if !enabled {
            p.faint
        } else if hover > 0.5 {
            p.text
        } else {
            p.dim
        },
    );
    let sw = egui::Rect::from_min_size(
        Pos2::new(rect.right() - 42.0, rect.center().y - 11.0),
        Vec2::new(38.0, 22.0),
    );
    let t =
        ui.ctx()
            .animate_bool_with_time(response.id.with("row-switch-knob"), *on && enabled, 0.14);
    paint_switch(ui.painter(), p, sw, t, enabled);
    if enabled {
        response = response.on_hover_cursor(egui::CursorIcon::PointingHand);
    }
    response.widget_info(|| WidgetInfo::labeled(Role::Switch, enabled, label));
    response
}

/// Compact segmented picker matching the macOS control: a recessed pill
/// track with one raised selected segment and an accent hairline.
pub fn segmented<T: Copy + PartialEq, S: AsRef<str>>(
    ui: &mut Ui,
    p: &Palette,
    options: &[(T, S)],
    selected: &mut T,
    min_width: f32,
) -> bool {
    let mut changed = false;
    Frame::new()
        .fill(p.bg)
        .stroke(Stroke::new(1.0, p.stroke))
        .corner_radius(CornerRadius::same(12))
        .inner_margin(Margin::same(3))
        .show(ui, |ui| {
            ui.spacing_mut().item_spacing.x = 2.0;
            ui.spacing_mut().button_padding = egui::vec2(8.0, 4.0);
            let rtl = ui.layout().prefer_right_to_left();
            ui.horizontal(|ui| {
                for index in 0..options.len() {
                    let (value, label) = if rtl {
                        &options[options.len() - 1 - index]
                    } else {
                        &options[index]
                    };
                    let active = *selected == *value;
                    let response = ui.add(
                        egui::Button::new(
                            RichText::new(label.as_ref())
                                .size(10.5)
                                .monospace()
                                .color(if active { p.text } else { p.dim }),
                        )
                        .selected(active)
                        .fill(if active {
                            p.raised
                        } else {
                            Color32::TRANSPARENT
                        })
                        .stroke(if active {
                            Stroke::new(1.0, p.accent.gamma_multiply(0.55))
                        } else {
                            Stroke::NONE
                        })
                        .corner_radius(CornerRadius::same(9))
                        .min_size(Vec2::new(min_width, 24.0)),
                    );
                    if response.clicked() && !active {
                        *selected = *value;
                        changed = true;
                    }
                }
            });
        });
    changed
}

/// Small mono caption used by the instrument-style overview cards.
pub fn caption(ui: &mut Ui, p: &Palette, title: &str, hint: &str) {
    ui.horizontal(|ui| {
        ui.label(
            RichText::new(title.to_uppercase())
                .size(10.0)
                .monospace()
                .strong()
                .color(p.dim),
        );
        if !hint.is_empty() {
            ui.label(RichText::new(hint).size(10.0).color(p.faint));
        }
    });
}

pub fn section(ui: &mut Ui, p: &Palette, title: &str, hint: &str) {
    // The Home sections key the whole panel: tracked mono micro-heading,
    // optional hint, then a full-width hairline. Reusing it here removes the
    // competing "15 px bold title in every box" pattern from secondary tabs.
    let width = ui.available_width();
    ui.horizontal(|ui| {
        ui.add(Label::new(crate::home::spaced_job(
            &title.to_uppercase(),
            10.5,
            p.dim,
            1.8,
        )));
        if !hint.is_empty() {
            ui.add_space(5.0);
            ui.add(Label::new(RichText::new("·").size(10.0).color(p.faint)));
            ui.add_space(5.0);
            ui.add(Label::new(crate::home::spaced_job(
                &hint.to_uppercase(),
                9.5,
                p.faint,
                1.0,
            )));
        }
    });
    ui.add_space(8.0);
    let (line, _) = ui.allocate_exact_size(Vec2::new(width, 1.0), Sense::hover());
    ui.painter().rect_filled(line, CornerRadius::ZERO, p.stroke);
    ui.add_space(10.0);
}

pub fn kv(ui: &mut Ui, p: &Palette, key: &str, value: &str) {
    ui.horizontal(|ui| {
        // Labels own a fixed gutter and start at the card padding: a
        // right-aligned label column made the whole API block look like it
        // floated into the middle of the card.
        ui.allocate_ui_with_layout(
            egui::vec2(150.0, 18.0),
            egui::Layout::left_to_right(egui::Align::Center),
            |ui| {
                ui.label(RichText::new(key).size(11.5).color(p.dim));
            },
        );
        ui.add_space(8.0);
        ui.label(RichText::new(value).size(12.5).monospace().color(p.text));
    });
}

pub fn muted(text: impl Into<String>) -> RichText {
    RichText::new(text).size(11.5)
}

/// 64×64 route glyph shared by both native panels. Built in code so the
/// binaries carry no external icon asset; `accent` keeps each module's mark
/// in its own palette while the graphite tile stays identical.
pub fn route_icon(accent: Color32) -> Arc<egui::IconData> {
    const SIZE: usize = 64;
    let mut rgba = vec![0u8; SIZE * SIZE * 4];
    let radius = 14.0_f32;
    for y in 0..SIZE {
        for x in 0..SIZE {
            let px = x as f32 + 0.5;
            let py = y as f32 + 0.5;
            let qx = (px - SIZE as f32 * 0.5).abs() - (SIZE as f32 * 0.5 - radius);
            let qy = (py - SIZE as f32 * 0.5).abs() - (SIZE as f32 * 0.5 - radius);
            let dist =
                (qx.max(0.0).powi(2) + qy.max(0.0).powi(2)).sqrt() + qx.max(qy).min(0.0) - radius;
            let alpha = (0.5 - dist).clamp(0.0, 1.0);
            if alpha <= 0.0 {
                continue;
            }
            let index = (y * SIZE + x) * 4;
            let base = if dist > -2.0 {
                [0x3a_u8, 0x3d_u8, 0x48_u8]
            } else {
                [0x1b_u8, 0x1c_u8, 0x22_u8]
            };
            let ax = px - 19.0;
            let ay = py - 20.0;
            let bx = px - 45.0;
            let by = py - 44.0;
            let in_node_a = (ax * ax + ay * ay).sqrt() <= 5.5;
            let in_node_b = (bx * bx + by * by).sqrt() <= 5.5;
            let vx = 45.0 - 19.0;
            let vy = 44.0 - 20.0;
            let t = (((px - 19.0) * vx + (py - 20.0) * vy) / (vx * vx + vy * vy)).clamp(0.0, 1.0);
            let dx = px - (19.0 + vx * t);
            let dy = py - (20.0 + vy * t);
            let in_line = (dx * dx + dy * dy).sqrt() <= 3.2;
            let rgb = if in_node_a || in_node_b || in_line {
                [accent.r(), accent.g(), accent.b()]
            } else {
                base
            };
            rgba[index] = rgb[0];
            rgba[index + 1] = rgb[1];
            rgba[index + 2] = rgb[2];
            rgba[index + 3] = (alpha * 255.0) as u8;
        }
    }
    Arc::new(egui::IconData {
        rgba,
        width: SIZE as u32,
        height: SIZE as u32,
    })
}

pub fn hline(ui: &mut Ui, p: &Palette) {
    ui.add_space(4.0);
    let width = ui.available_width();
    let (rect, _) = ui.allocate_exact_size(egui::vec2(width, 1.0), Sense::hover());
    ui.painter().rect_filled(rect, CornerRadius::ZERO, p.stroke);
    ui.add_space(4.0);
}

/// Custom caption buttons for the undecorated native windows. Both panels
/// share the same 38×28 hit target, hover animation and close-to-tray label.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowGlyph {
    Minimize,
    Maximize,
    Close,
}

pub fn window_button(
    ui: &mut Ui,
    p: &Palette,
    glyph: WindowGlyph,
) -> Option<egui::ViewportCommand> {
    let (rect, response) = ui.allocate_exact_size(Vec2::new(38.0, 28.0), Sense::click());
    let close = matches!(glyph, WindowGlyph::Close);
    let hover = ui.ctx().animate_bool_with_time(
        response.id.with("window-button-hover"),
        response.hovered(),
        0.1,
    );
    if hover > 0.0 {
        let fill = if close {
            Color32::from_rgba_unmultiplied(p.err.r(), p.err.g(), p.err.b(), (hover * 220.0) as u8)
        } else {
            Color32::from_rgba_unmultiplied(
                p.raised.r(),
                p.raised.g(),
                p.raised.b(),
                (hover * 180.0) as u8,
            )
        };
        ui.painter().rect_filled(rect, CornerRadius::same(7), fill);
    }
    let ink = if close && hover > 0.4 { p.bg } else { p.dim };
    let stroke = Stroke::new(1.35, ink);
    let c = rect.center();
    match glyph {
        WindowGlyph::Minimize => {
            ui.painter().line_segment(
                [
                    egui::Pos2::new(c.x - 5.0, c.y + 3.0),
                    egui::Pos2::new(c.x + 5.0, c.y + 3.0),
                ],
                stroke,
            );
        }
        WindowGlyph::Maximize => {
            let r = egui::Rect::from_center_size(c, Vec2::new(10.0, 9.0));
            ui.painter()
                .rect_stroke(r, CornerRadius::same(1), stroke, StrokeKind::Inside);
        }
        WindowGlyph::Close => {
            ui.painter().line_segment(
                [
                    egui::Pos2::new(c.x - 5.0, c.y - 5.0),
                    egui::Pos2::new(c.x + 5.0, c.y + 5.0),
                ],
                stroke,
            );
            ui.painter().line_segment(
                [
                    egui::Pos2::new(c.x + 5.0, c.y - 5.0),
                    egui::Pos2::new(c.x - 5.0, c.y + 5.0),
                ],
                stroke,
            );
        }
    }
    let label = match glyph {
        WindowGlyph::Minimize => "Свернуть окно",
        WindowGlyph::Maximize => "Развернуть окно",
        WindowGlyph::Close => "Закрыть в трей",
    };
    let response = response
        .on_hover_cursor(egui::CursorIcon::PointingHand)
        .on_hover_text(label);
    if response.clicked() {
        Some(match glyph {
            WindowGlyph::Minimize => egui::ViewportCommand::Minimized(true),
            WindowGlyph::Maximize => {
                let maximized = ui
                    .ctx()
                    .input(|input| input.viewport().maximized.unwrap_or(false));
                egui::ViewportCommand::Maximized(!maximized)
            }
            WindowGlyph::Close => egui::ViewportCommand::Close,
        })
    } else {
        None
    }
}
