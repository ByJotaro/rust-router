//! Go-panel home screen: instrument header, KPI strip, token chart, year
//! heatmap and top-model sparks. The layout follows the live ai-router home
//! page 1:1; every colour comes from [`Palette`] so the rest of the panel stays
//! on the same single-theme instrument surface.

use std::collections::HashMap;

use eframe::egui::{
    self, Align, Button, Color32, CornerRadius, FontId, Frame, Label, Layout, Margin, Pos2, Rect,
    RichText, ScrollArea, Sense, Stroke, StrokeKind, Ui, UiBuilder, Vec2,
};
use egui::text::LayoutJob;

use crate::i18n::{Lang, tr};
use crate::model::{UsageDay, UsageModel, compact_int, money};
use crate::theme::{Palette, bold_sans, italic_font, semibold};

/// Everything the overview needs from the snapshot. Kept flat so the drawing
/// code never borrows the app (and can be exercised without a window).
pub struct HomeView<'a> {
    pub lang: Lang,
    pub days: &'a [UsageDay],
    pub models: &'a [UsageModel],
    pub providers_healthy: usize,
    pub providers_total: usize,
    pub open_breakers: usize,
    pub providers_down: usize,
    pub today_requests: u64,
    pub today_errors: u64,
    pub requests_30: u64,
    pub requests_5m: u64,
    pub tokens_30: i64,
    pub tokens_in_30: i64,
    pub tokens_out_30: i64,
    pub spend_cents: u64,
    pub error_logs: usize,
    pub endpoint: String,
    pub version: String,
    pub live: bool,
}

/// Draw the whole home page. Returns true when the user asked to open the
/// usage screen from the top-models section.
pub fn draw(ui: &mut Ui, p: &Palette, v: &HomeView<'_>) -> bool {
    // The pulse and the ember line are time-based; 12.5 fps is enough for a
    // 2.4 s halo and keeps the idle panel far below a browser compositor.
    ui.ctx()
        .request_repaint_after(std::time::Duration::from_millis(80));
    paint_shell_background(ui, p);
    header(ui, p, v);
    // Screenshot evidence must show the settled layout, not frame 6 of the
    // entry animation; the live app keeps both transitions.
    let still = std::env::var_os("RR_PANEL_SHOT").is_some();
    // The panel paints its empty shell for a frame or two before the snapshot
    // arrives. Starting the animation there would consume it against the empty
    // state, so a freshly loaded home would pop in fully drawn. Arm the
    // transitions only once there is data to draw.
    let has_data = !v.days.is_empty() || !v.models.is_empty();
    let enter = if still {
        1.0
    } else if has_data {
        ui.ctx()
            .animate_bool_with_time(egui::Id::new("home-enter"), true, 0.35)
    } else {
        0.0
    };
    let chart_progress = if still {
        1.0
    } else if has_data {
        ui.ctx()
            .animate_bool_with_time(egui::Id::new("home-chart-draw"), true, 0.9)
    } else {
        0.0
    };
    ui.add_space((1.0 - enter) * 6.0);

    let mut open_usage = false;
    ScrollArea::vertical()
        .id_salt("home-scroll")
        .auto_shrink([false, false])
        .show(ui, |ui| {
            Frame::new()
                .inner_margin(Margin {
                    left: 20,
                    right: 19,
                    top: 7,
                    bottom: 14,
                })
                .show(ui, |ui| {
                    ui.set_width(ui.available_width());
                    ui.spacing_mut().item_spacing.y = 0.0;
                    if !has_data {
                        ui.label(
                            RichText::new(tr(
                                v.lang,
                                "нет дневных данных — они появятся после первого запроса",
                                "no daily data yet — it appears after the first request",
                            ))
                            .size(11.0)
                            .color(p.faint),
                        );
                        return;
                    }
                    kpis(ui, p, v);
                    ui.add_space(6.0);
                    chart(ui, p, v, chart_progress);
                    ui.add_space(34.0);
                    bottom(ui, p, v, &mut open_usage);
                });
        });
    open_usage
}

fn paint_shell_background(ui: &Ui, p: &Palette) {
    let rect = ui.max_rect();
    let painter = ui.painter();
    painter.rect_filled(rect, CornerRadius::ZERO, p.bg);
    paint_glow(painter, rect, p.accent);
}

/// Soft red bloom in the top-right corner, matching `.main`'s radial wash.
fn paint_glow(painter: &egui::Painter, rect: Rect, accent: Color32) {
    let center = Pos2::new(rect.left() + rect.width() * 0.80, rect.top() - rect.height() * 0.06);
    let radius = (rect.width() * 0.72).clamp(320.0, 900.0);
    let mut mesh = egui::Mesh::default();
    mesh.colored_vertex(center, with_alpha(accent, 0.075));
    let segments = 40;
    for i in 0..=segments {
        let angle = i as f32 / segments as f32 * std::f32::consts::TAU;
        mesh.colored_vertex(
            Pos2::new(
                center.x + angle.cos() * radius,
                center.y + angle.sin() * radius,
            ),
            Color32::TRANSPARENT,
        );
    }
    for i in 0..segments {
        mesh.add_triangle(0, 1 + i, 2 + i);
    }
    painter.add(egui::Shape::mesh(mesh));
}

fn header(ui: &mut Ui, p: &Palette, v: &HomeView<'_>) {
    // Absolute placement: the Go header is a 61.3 px bar with fixed 10/20 px
    // padding, and egui's line metrics otherwise let a single frame of the
    // LIVE pill stretch the whole bar.
    let (rect, _) = ui.allocate_exact_size(
        Vec2::new(ui.available_width(), 61.3),
        Sense::hover(),
    );
    let painter = ui.painter().clone();
    painter.rect_filled(rect, CornerRadius::ZERO, p.paper);

    let eyebrow = ui.fonts_mut(|f| {
        f.layout_job(spaced_job(
            &format!("AI-ROUTER · {}", tr(v.lang, "ГЛАВНАЯ", "OVERVIEW")),
            11.0,
            p.accent,
            3.0,
        ))
    });
    painter.galley(
        Pos2::new(rect.left() + 20.0, rect.top() + 10.0),
        eyebrow,
        p.accent,
    );

    let head = ui.fonts_mut(|f| {
        f.layout_no_wrap(
            tr(v.lang, "Сводка за", "Summary last").to_owned(),
            FontId::monospace(22.0),
            p.text,
        )
    });
    let head_width = head.size().x;
    painter.galley(
        Pos2::new(rect.left() + 20.0, rect.top() + 24.0),
        head,
        p.text,
    );
    let em = ui.fonts_mut(|f| {
        f.layout_no_wrap(
            tr(v.lang, "30 дней", "30 days").to_owned(),
            italic_font(22.0),
            p.accent,
        )
    });
    painter.galley(
        Pos2::new(rect.left() + 25.0 + head_width, rect.top() + 22.0),
        em,
        p.accent,
    );

    let meta = if v.live {
        format!("{} · {}", shorten(&v.endpoint, 42), v.version)
    } else {
        "…".to_owned()
    };
    painter.text(
        Pos2::new(rect.left() + 269.0, rect.top() + 22.6),
        egui::Align2::LEFT_TOP,
        meta,
        FontId::monospace(11.0),
        p.dim,
    );
    let live = Rect::from_min_size(
        Pos2::new(rect.right() - 20.0 - 80.5, rect.top() + 17.6),
        Vec2::new(80.5, 24.0),
    );
    draw_live_pill(ui, live, p, if v.live { "LIVE" } else { "MOCK" });
    let db = Rect::from_min_size(
        Pos2::new(live.left() - 8.0 - 26.0, live.top()),
        Vec2::new(26.0, 24.0),
    );
    painter.rect_filled(db, CornerRadius::same(20), p.accent);
    painter.text(
        db.center(),
        egui::Align2::CENTER_CENTER,
        tr(v.lang, "БД", "DB"),
        FontId::monospace(11.0),
        Color32::WHITE,
    );
    painter.hline(
        egui::Rangef::new(rect.left(), rect.right()),
        rect.bottom() - 1.0,
        Stroke::new(2.0, p.stroke),
    );
}

fn draw_live_pill(ui: &mut Ui, rect: Rect, p: &Palette, text: &str) {
    let painter = ui.painter().clone();
    painter.rect_filled(rect, CornerRadius::same(20), p.canvas);
    painter.rect_stroke(
        rect,
        CornerRadius::same(20),
        Stroke::new(1.0, p.stroke),
        StrokeKind::Inside,
    );
    let dot = Pos2::new(rect.left() + 16.5, rect.center().y);
    pulse_dot(ui, dot, p.text);
    painter.text(
        Pos2::new(dot.x + 6.0 + 4.5, rect.center().y),
        egui::Align2::LEFT_CENTER,
        text,
        FontId::monospace(11.0),
        p.text,
    );
}

/// Expanding halo used by the LIVE pills and the sidebar status dot. The Go
/// shell pulses its status dots every 2.4 s; egui needs the repaint ourselves,
/// so the home screen asks for ~25 fps while a pulse is visible.
pub(crate) fn pulse_dot(ui: &mut Ui, center: Pos2, color: Color32) {
    let time = ui.ctx().input(|i| i.time) as f32;
    let phase = (time / 2.4).fract();
    ui.painter().circle_stroke(
        center,
        4.5 + phase * 4.0,
        Stroke::new(1.0, color.gamma_multiply((1.0 - phase) * 0.35)),
    );
    ui.painter().circle_filled(center, 4.5, color);
}

fn kpis(ui: &mut Ui, p: &Palette, v: &HomeView<'_>) {
    let gap = 10.0;
    let width = ((ui.available_width() - gap * 3.0) / 4.0).max(120.0);
    let providers_sub = if v.open_breakers == 0 {
        tr(
            v.lang,
            "ключи живы · брейкер closed",
            "keys live · breakers closed",
        )
        .to_owned()
    } else {
        format!("{} open · {} down", v.open_breakers, v.providers_down)
    };
    let requests_sub = format!(
        "30 дн: {} · {}",
        compact_int(v.requests_30),
        money(v.spend_cents)
    );
    let tokens_sub = format!(
        "in {} · out {}",
        compact_int(v.tokens_in_30.max(0) as u64),
        compact_int(v.tokens_out_30.max(0) as u64)
    );
    let errors_sub = tr(v.lang, "брейкеры и журнал", "breakers and journal");
    let cards = [
        (
            tr(v.lang, "Провайдеры живы", "Providers healthy"),
            format!("{} / {}", v.providers_healthy, v.providers_total),
            providers_sub,
        ),
        (
            tr(v.lang, "Запросы сегодня", "Requests today"),
            compact_int(v.today_requests),
            requests_sub,
        ),
        (
            tr(v.lang, "Токены · 30 дней", "Tokens · 30d"),
            compact_int(v.tokens_30.max(0) as u64),
            tokens_sub,
        ),
        (
            tr(v.lang, "Паузы / ошибки", "Breakers / errors"),
            format!("{} / {}", v.open_breakers, v.error_logs),
            errors_sub.to_owned(),
        ),
    ];
    let (row_rect, _) =
        ui.allocate_exact_size(Vec2::new(ui.available_width(), 87.0), Sense::hover());
    let mut row = ui.new_child(
        UiBuilder::new()
            .max_rect(row_rect)
            .layout(Layout::left_to_right(Align::Center)),
    );
    row.spacing_mut().item_spacing.x = gap;
    for (label, value, sub) in cards {
        kpi_card(&mut row, p, width, label, &value, &sub);
    }
}

fn kpi_card(ui: &mut Ui, p: &Palette, width: f32, label: &str, value: &str, sub: &str) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(width, 87.0), Sense::hover());
    let painter = ui.painter();
    paint_gradient_card(painter, rect, p.panel_alt, p.panel, 10.0, p.stroke);
    let inner = Rect::from_min_max(
        rect.min + Vec2::new(14.0, 11.0),
        rect.max - Vec2::new(12.0, 4.0),
    );
    let mut child = ui.new_child(
        UiBuilder::new()
            .id_salt(("home-kpi", label))
            .max_rect(inner)
            .layout(Layout::top_down(Align::Min)),
    );
    child.spacing_mut().item_spacing.y = 1.0;
    child.add(Label::new(spaced_job(
        &label.to_uppercase(),
        10.5,
        p.dim,
        1.5,
    )));
    child.add_space(2.0);
    child.label(RichText::new(value).font(bold_sans(27.0)).color(p.text));
    if !sub.is_empty() {
        child.add_space(0.0);
        child.label(
            RichText::new(shorten(sub, (width / 5.7) as usize))
                .size(11.0)
                .monospace()
                .color(p.dim),
        );
    }
}

/// Gradient card with rounded sides and a 1 px border. A plain `rect_filled`
/// cannot express the Go panel's vertical gradient; the mesh keeps the exact
/// top/bottom colours without an image or shader.
fn paint_gradient_card(
    painter: &egui::Painter,
    rect: Rect,
    top: Color32,
    bottom: Color32,
    radius: f32,
    border: Color32,
) {
    let mut mesh = egui::Mesh::default();
    let steps = 20;
    for i in 0..=steps {
        let t = i as f32 / steps as f32;
        let y = rect.top() + rect.height() * t;
        let inset = rounded_inset(rect, y, radius);
        let color = mix(top, bottom, t);
        mesh.colored_vertex(Pos2::new(rect.left() + inset, y), color);
        mesh.colored_vertex(Pos2::new(rect.right() - inset, y), color);
    }
    for i in 0..steps {
        let a = (i * 2) as u32;
        mesh.add_triangle(a, a + 1, a + 2);
        mesh.add_triangle(a + 1, a + 3, a + 2);
    }
    painter.add(egui::Shape::mesh(mesh));
    painter.rect_stroke(
        rect,
        CornerRadius::same(radius as u8),
        Stroke::new(1.0, border),
        StrokeKind::Inside,
    );
}

fn rounded_inset(rect: Rect, y: f32, radius: f32) -> f32 {
    let top = (y - rect.top()).min(radius);
    let bottom = (rect.bottom() - y).min(radius);
    let mut inset = 0.0_f32;
    if top < radius {
        let d = radius - top;
        inset = inset.max(radius - (radius * radius - d * d).sqrt());
    }
    if bottom < radius {
        let d = radius - bottom;
        inset = inset.max(radius - (radius * radius - d * d).sqrt());
    }
    inset
}

fn section_head(ui: &mut Ui, p: &Palette, title: &str, hint: &str, action: &str) -> bool {
    let width = ui.available_width();
    let mut clicked = false;
    ui.add_space(6.0);
    ui.horizontal(|ui| {
        ui.add(Label::new(spaced_job(
            &title.to_uppercase(),
            11.0,
            p.dim,
            2.0,
        )));
        if !hint.is_empty() {
            ui.add_space(7.0);
            ui.add(Label::new(spaced_job(
                &hint.to_uppercase(),
                10.0,
                p.accent,
                1.2,
            )));
        }
        // The Go panel keeps the section action immediately after the hint
        // (31 px), not pinned to the right edge of the column.
        ui.add_space(28.0);
        if ui
            .add(
                Button::new(RichText::new(action).size(10.5).monospace().color(p.dim))
                    .frame(false),
            )
            .clicked()
        {
            clicked = true;
        }
    });
    ui.add_space(12.0);
    let (line, _) = ui.allocate_exact_size(Vec2::new(width, 1.0), Sense::hover());
    ui.painter().rect_filled(line, CornerRadius::ZERO, p.stroke);
    ui.add_space(8.0);
    clicked
}

fn spaced_label(ui: &mut Ui, text: &str, size: f32, color: Color32, spacing: f32) {
    ui.add(Label::new(spaced_job(text, size, color, spacing)));
}

pub(crate) fn spaced_job(text: &str, size: f32, color: Color32, spacing: f32) -> LayoutJob {
    let mut job = LayoutJob::default();
    job.append(
        text,
        0.0,
        egui::TextFormat {
            font_id: FontId::monospace(size),
            color,
            extra_letter_spacing: spacing,
            ..Default::default()
        },
    );
    job
}

fn shorten(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        return text.to_owned();
    }
    let mut out: String = text.chars().take(max.saturating_sub(1)).collect();
    out.push('…');
    out
}

fn with_alpha(color: Color32, alpha: f32) -> Color32 {
    Color32::from_rgba_unmultiplied(
        color.r(),
        color.g(),
        color.b(),
        (255.0 * alpha.clamp(0.0, 1.0)) as u8,
    )
}

fn mix(a: Color32, b: Color32, t: f32) -> Color32 {
    let t = t.clamp(0.0, 1.0);
    let l = |x: u8, y: u8| (x as f32 + (y as f32 - x as f32) * t) as u8;
    Color32::from_rgba_unmultiplied(
        l(a.r(), b.r()),
        l(a.g(), b.g()),
        l(a.b(), b.b()),
        l(a.a(), b.a()),
    )
}

fn chart(ui: &mut Ui, p: &Palette, v: &HomeView<'_>, reveal: f32) {
    let slice = if v.days.len() > 30 {
        &v.days[v.days.len() - 30..]
    } else {
        v.days
    };
    let range = match (slice.first(), slice.last()) {
        (Some(first), Some(last)) => format!("{} → {}", first.day, last.day),
        _ => String::new(),
    };
    ui.horizontal(|ui| {
        ui.add(Label::new(spaced_job(
            &format!(
                "{} · 30 {}",
                tr(v.lang, "ТОКЕНЫ", "TOKENS"),
                tr(v.lang, "ДНЕЙ", "DAYS")
            ),
            11.0,
            p.dim,
            2.0,
        )));
        if !range.is_empty() {
            ui.add_space(12.0);
            ui.label(RichText::new(range).size(10.0).monospace().color(p.faint));
        }
    });
    ui.add_space(14.0);
    let (rect, response) =
        ui.allocate_exact_size(Vec2::new(ui.available_width(), 264.0), Sense::hover());
    let painter = ui.painter_at(rect);
    painter.rect_filled(rect, CornerRadius::same(12), p.canvas);
    painter.rect_stroke(
        rect,
        CornerRadius::same(12),
        Stroke::new(1.0, p.stroke),
        StrokeKind::Inside,
    );
    if slice.is_empty() {
        painter.text(
            rect.center(),
            egui::Align2::CENTER_CENTER,
            tr(v.lang, "нет дневных данных", "no daily data"),
            FontId::monospace(11.0),
            p.faint,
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
    let plot = Rect::from_min_max(
        Pos2::new(rect.left() + 46.0, rect.top() + 46.0),
        Pos2::new(rect.right() - 8.0, rect.top() + 246.0),
    );
    for tick in 0..=3 {
        let frac = tick as f32 / 3.0;
        let y = plot.bottom() - plot.height() * frac;
        painter.line_segment(
            [Pos2::new(plot.left(), y), Pos2::new(plot.right(), y)],
            Stroke::new(1.0, p.stroke.gamma_multiply(0.42)),
        );
        painter.text(
            Pos2::new(rect.left() + 6.0, y),
            egui::Align2::LEFT_CENTER,
            compact_int((max * frac as f64) as u64),
            FontId::monospace(10.0),
            p.faint,
        );
    }
    let slot = plot.width() / values.len().max(1) as f32;
    let points: Vec<Pos2> = values
        .iter()
        .enumerate()
        .map(|(index, value)| {
            let x = plot.left() + slot * (index as f32 + 0.5);
            let y = plot.bottom() - plot.height() * (*value / max) as f32;
            Pos2::new(x, y)
        })
        .collect();
    let mut mesh = egui::Mesh::default();
    for point in &points {
        mesh.colored_vertex(*point, with_alpha(p.accent, 0.30));
        mesh.colored_vertex(
            Pos2::new(point.x, plot.bottom()),
            with_alpha(p.accent, 0.015),
        );
    }
    for index in 0..points.len().saturating_sub(1) {
        let base = (index * 2) as u32;
        mesh.add_triangle(base, base + 1, base + 2);
        mesh.add_triangle(base + 1, base + 3, base + 2);
    }
    let edge = plot.left() + slot * values.len() as f32 * reveal.clamp(0.0, 1.0);
    let revealed = painter.with_clip_rect(Rect::from_min_max(
        rect.min,
        Pos2::new(edge, rect.bottom()),
    ));
    revealed.add(egui::Shape::mesh(mesh));
    revealed.add(egui::Shape::line(
        points.clone(),
        Stroke::new(2.0, p.accent),
    ));

    let mut dots = Vec::new();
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
    for index in 1..values.len().saturating_sub(1) {
        let prev = values[index - 1];
        let value = values[index];
        let next = values[index + 1];
        let peak = value >= prev && value >= next;
        let trough = value <= prev && value <= next;
        if (peak || trough) && (value - prev).abs().max((value - next).abs()) > max * 0.025 {
            dots.push(index);
        }
    }
    dots.push(max_index);
    dots.push(min_index);
    dots.sort_unstable();
    dots.dedup();
    if reveal > 0.75 {
        let alpha = ((reveal - 0.75) / 0.25).clamp(0.0, 1.0);
        let dot_color = p.accent.gamma_multiply(alpha);
        for index in dots {
            if let Some(point) = points.get(index) {
                painter.circle_filled(*point, 3.0, dot_color);
                painter.circle_stroke(*point, 3.0, Stroke::new(2.0, p.canvas));
            }
        }
    }
    if reveal > 0.85 {
        if let Some(point) = points.get(max_index) {
        let text = format!("max {}", compact_int(max as u64));
        let width = text.chars().count() as f32 * 5.6 + 13.0;
        let height = 18.0;
        let x = (point.x - width * 0.5).clamp(rect.left() + 5.0, rect.right() - width - 5.0);
        let y = if point.y > rect.top() + 48.0 {
            point.y - height - 9.0
        } else {
            point.y + 9.0
        };
        let badge = Rect::from_min_size(Pos2::new(x, y), Vec2::new(width, height));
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
            FontId::monospace(9.5),
            p.text,
        );
        }
    }

    for (index, day) in slice.iter().enumerate() {
        let last = index + 1 == values.len();
        if index % 5 != 0 && !last {
            continue;
        }
        let short = day.day.get(5..).unwrap_or(day.day.as_str());
        let (x, align) = if last {
            (plot.right(), egui::Align2::RIGHT_TOP)
        } else {
            (points[index].x - short.chars().count() as f32 * 3.0, egui::Align2::LEFT_TOP)
        };
        painter.text(
            Pos2::new(x, plot.bottom() + 8.0),
            align,
            short,
            FontId::monospace(10.0),
            p.faint,
        );
    }

    if let Some(pointer) = response
        .hover_pos()
        .filter(|_| std::env::var_os("RR_PANEL_SHOT").is_none())
    {
        if plot.contains(pointer) {
            let ratio = ((pointer.x - plot.left()) / plot.width().max(1.0)).clamp(0.0, 1.0);
            let index = ((ratio * values.len() as f32).floor() as usize)
                .min(values.len().saturating_sub(1));
            let point = points[index];
            painter.line_segment(
                [
                    Pos2::new(point.x, plot.top()),
                    Pos2::new(point.x, plot.bottom()),
                ],
                Stroke::new(1.0, with_alpha(p.accent, 0.58)),
            );
            painter.circle_stroke(point, 4.2, Stroke::new(1.4, p.accent));
            let tooltip = Rect::from_min_size(
                Pos2::new(
                    (point.x + 10.0).min(rect.right() - 174.0),
                    (point.y - 52.0).max(rect.top() + 4.0),
                ),
                Vec2::new(168.0, 44.0),
            );
            painter.rect_filled(tooltip, CornerRadius::same(7), p.panel_alt);
            painter.rect_stroke(
                tooltip,
                CornerRadius::same(7),
                Stroke::new(1.0, p.stroke),
                StrokeKind::Inside,
            );
            painter.text(
                tooltip.left_top() + Vec2::new(8.0, 7.0),
                egui::Align2::LEFT_TOP,
                slice[index].day.as_str(),
                FontId::monospace(10.0),
                p.dim,
            );
            painter.text(
                tooltip.left_top() + Vec2::new(8.0, 23.0),
                egui::Align2::LEFT_TOP,
                format!(
                    "{} tok · {} req",
                    compact_int(values[index].max(0.0) as u64),
                    slice[index].requests.max(0)
                ),
                FontId::monospace(10.0),
                p.text,
            );
        }
    }
}

fn bottom(ui: &mut Ui, p: &Palette, v: &HomeView<'_>, open_usage: &mut bool) {
    let full = ui.available_width();
    if full < 900.0 {
        calendar(ui, p, v, open_usage);
        ui.add_space(18.0);
        tops(ui, p, v, open_usage);
        return;
    }
    let gap = 16.0;
    let left = ((full - gap) * 0.6183).max(280.0);
    let right = (full - gap - left).max(220.0);
    ui.horizontal_top(|ui| {
        ui.spacing_mut().item_spacing.x = 0.0;
        ui.allocate_ui_with_layout(Vec2::new(left, 1.0), Layout::top_down(Align::Min), |ui| {
            calendar(ui, p, v, open_usage);
        });
        ui.add_space(gap);
        ui.allocate_ui_with_layout(Vec2::new(right, 1.0), Layout::top_down(Align::Min), |ui| {
            tops(ui, p, v, open_usage);
        });
    });
}

fn calendar(ui: &mut Ui, p: &Palette, v: &HomeView<'_>, open_usage: &mut bool) {
    let mut sorted: Vec<&UsageDay> = v
        .days
        .iter()
        .filter(|day| parse_iso_day(&day.day).is_some())
        .collect();
    sorted.sort_by(|a, b| a.day.cmp(&b.day));
    sorted.dedup_by(|a, b| a.day == b.day);
    let Some(last) = sorted.last().copied() else {
        return;
    };
    let last_data_idx = parse_iso_day(&last.day).unwrap_or(0);
    // The heatmap is a calendar, not a plot of the data: it always ends on
    // today so the current month and its empty days are visible like the Go
    // panel. Days without rows simply stay empty.
    let today_idx = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| (d.as_secs() / 86_400) as i64)
        .unwrap_or(last_data_idx);
    let last_idx = today_idx.max(last_data_idx);
    let start_idx = last_idx - 364;
    let mut by_day: HashMap<&str, &UsageDay> = HashMap::new();
    for day in v.days {
        if let Some(index) = parse_iso_day(&day.day) {
            if (start_idx..=last_idx).contains(&index) {
                by_day.insert(day.day.as_str(), day);
            }
        }
    }
    let mut active_year = 0i64;
    let mut peak_tokens = 0i64;
    let mut peak_idx = last_idx;
    let mut max_tokens = 0i64;
    for index in start_idx..=last_idx {
        let key = iso_day(index);
        let Some(day) = by_day.get(key.as_str()).copied() else {
            continue;
        };
        let tokens = day.prompt.max(0).saturating_add(day.completion.max(0));
        if tokens > 0 {
            active_year += 1;
        }
        max_tokens = max_tokens.max(tokens);
    }
    let stats_start = last_idx - 29;
    let mut requests_30 = 0i64;
    for index in stats_start..=last_idx {
        let key = iso_day(index);
        let Some(day) = by_day.get(key.as_str()).copied() else {
            continue;
        };
        requests_30 = requests_30.saturating_add(day.requests.max(0));
        let tokens = day.prompt.max(0).saturating_add(day.completion.max(0));
        if tokens > peak_tokens {
            peak_tokens = tokens;
            peak_idx = index;
        }
    }
    let max_tokens = max_tokens.max(1);
    let per_day = requests_30 / 30;
    let active_pct = (active_year * 100 / 365).clamp(0, 100);
    let peak_date = iso_day(peak_idx);

    if section_head(
        ui,
        p,
        &format!(
            "{} — 12 {}",
            tr(v.lang, "АКТИВНОСТЬ", "ACTIVITY"),
            tr(v.lang, "МЕСЯЦЕВ", "MONTHS")
        ),
        tr(v.lang, "ТОКЕНЫ ПО ДНЯМ", "TOKENS BY DAY"),
        &format!("{} →", tr(v.lang, "год", "year")),
    ) {
        *open_usage = true;
    }

    let gap = 8.0;
    let stat_w = ((ui.available_width() - gap * 3.0) / 4.0).max(58.0);
    ui.horizontal(|ui| {
        ui.spacing_mut().item_spacing.x = gap;
        stat_card(
            ui,
            p,
            stat_w,
            &format!("{active_year}"),
            tr(v.lang, "дн.", "d"),
            tr(v.lang, "Активных дней", "Active days"),
        );
        stat_card(
            ui,
            p,
            stat_w,
            &compact_int(per_day.max(0) as u64),
            "",
            tr(v.lang, "Запросов/день", "Requests/day"),
        );
        stat_card(
            ui,
            p,
            stat_w,
            &compact_int(peak_tokens as u64),
            "",
            &format!("{} · {}", tr(v.lang, "Пик", "Peak"), peak_date),
        );
        stat_card(
            ui,
            p,
            stat_w,
            &format!("{active_pct}"),
            "%",
            tr(v.lang, "Активность", "Activity"),
        );
    });
    ui.add_space(2.0);

    let pad = weekday_mon0(start_idx);
    let total_weeks = (pad + 365).div_ceil(7) as i64;
    let step = 18.0;
    let cell = 13.0;
    let available = ui.available_width().max(100.0);
    let max_cols = (((available + 3.0) / step).floor() as i64).max(1);
    let start_col = (total_weeks - max_cols).max(0);
    let first_visible_day = start_idx + start_col * 7 - pad as i64;
    let (area, _) = ui.allocate_exact_size(
        Vec2::new(available, 16.0 + 7.0 * step - 3.0),
        Sense::hover(),
    );
    let heat_top = area.top() + 16.0;
    let painter = ui.painter_at(area);
    let mut last_label_x = f32::NEG_INFINITY;
    let (mut year, mut month, _) = civil_from_days(start_idx);
    let (last_year, last_month, _) = civil_from_days(last_idx);
    let (first_vis_year, first_vis_month, _) = civil_from_days(first_visible_day.max(start_idx));
    loop {
        let month_start = days_from_civil(year, month, 1);
        let col = ((pad as i64 + month_start - start_idx) / 7) - start_col;
        let label_x = if (0..max_cols).contains(&col) {
            Some(area.left() + col as f32 * step)
        } else if year == first_vis_year && month == first_vis_month {
            // The first visible week usually starts inside a month; keep that
            // month's label at the left edge instead of dropping it (the Go
            // panel labels the partial April column the same way).
            Some(area.left())
        } else {
            None
        };
        if let Some(x) = label_x {
            if x > last_label_x + 26.0 {
                painter.text(
                    Pos2::new(x, area.top()),
                    egui::Align2::LEFT_TOP,
                    month_short(v.lang, month),
                    FontId::monospace(10.0),
                    p.dim,
                );
                last_label_x = x;
            }
        }
        if year == last_year && month == last_month {
            break;
        }
        if month == 12 {
            year += 1;
            month = 1;
        } else {
            month += 1;
        }
    }
    for index in first_visible_day.max(start_idx)..=last_idx {
        let key = iso_day(index);
        let day = by_day.get(key.as_str()).copied();
        let tokens = day
            .map(|row| row.prompt.max(0).saturating_add(row.completion.max(0)))
            .unwrap_or(0);
        let col = ((pad as i64 + index - start_idx) / 7 - start_col) as f32;
        if col < 0.0 || col >= max_cols as f32 {
            continue;
        }
        let row = weekday_mon0(index) as f32;
        let cell_rect = Rect::from_min_size(
            Pos2::new(area.left() + col * step, heat_top + row * step),
            Vec2::new(cell, cell),
        );
        let level = if tokens == 0 {
            0
        } else {
            (((tokens as f32 / max_tokens as f32) * 5.0).ceil() as u8).clamp(1, 5)
        };
        if level == 0 {
            painter.rect_stroke(
                cell_rect,
                CornerRadius::same(2),
                Stroke::new(1.0, p.stroke.gamma_multiply(0.38)),
                StrokeKind::Inside,
            );
        } else {
            painter.rect_filled(
                cell_rect,
                CornerRadius::same(2),
                p.heat[(level - 1) as usize],
            );
        }
        if index == peak_idx && peak_tokens > 0 {
            painter.rect_stroke(
                cell_rect.expand(1.0),
                CornerRadius::same(2),
                Stroke::new(1.0, p.text.gamma_multiply(0.8)),
                StrokeKind::Outside,
            );
        }
        let response = ui.interact(
            cell_rect,
            ui.scope_id().with(("home-day", index)),
            Sense::hover(),
        );
        if response.hovered() && std::env::var_os("RR_PANEL_SHOT").is_none() {
            painter.rect_stroke(
                cell_rect.expand(1.0),
                CornerRadius::same(2),
                Stroke::new(1.2, p.text),
                StrokeKind::Outside,
            );
            response.on_hover_ui_at_pointer(|ui| {
                ui.set_max_width(220.0);
                ui.label(
                    RichText::new(key)
                        .size(10.5)
                        .monospace()
                        .strong()
                        .color(p.text),
                );
                if let Some(day) = day {
                    let total = day.prompt.max(0).saturating_add(day.completion.max(0));
                    ui.label(
                        RichText::new(format!(
                            "{} tok · {} req",
                            compact_int(total as u64),
                            compact_int(day.requests.max(0) as u64)
                        ))
                        .size(10.0)
                        .color(p.dim),
                    );
                } else {
                    ui.label(
                        RichText::new(tr(v.lang, "нет трафика", "no traffic"))
                            .size(10.0)
                            .color(p.faint),
                    );
                }
            });
        }
    }
    ui.add_space(0.0);
    let (legend_rect, _) =
        ui.allocate_exact_size(Vec2::new(ui.available_width(), 14.0), Sense::hover());
    let mut legend = ui.new_child(
        UiBuilder::new()
            .max_rect(legend_rect)
            .layout(Layout::left_to_right(Align::Center)),
    );
    legend.spacing_mut().item_spacing.x = 6.0;
    legend.label(
        RichText::new(tr(v.lang, "Меньше", "Less"))
            .size(10.0)
            .color(p.faint),
    );
    for color in [
        p.cell0, p.heat[0], p.heat[1], p.heat[2], p.heat[3], p.heat[4],
    ] {
        let (rect, _) = legend.allocate_exact_size(Vec2::new(11.0, 11.0), Sense::hover());
        legend
            .painter()
            .rect_filled(rect, CornerRadius::same(2), color);
    }
    legend.label(
        RichText::new(tr(v.lang, "Больше", "More"))
            .size(10.0)
            .color(p.faint),
    );
}

fn stat_card(ui: &mut Ui, p: &Palette, width: f32, value: &str, unit: &str, label: &str) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(width, 53.4), Sense::hover());
    let painter = ui.painter();
    painter.rect_filled(rect, CornerRadius::same(8), p.panel);
    painter.rect_stroke(
        rect,
        CornerRadius::same(8),
        Stroke::new(1.0, p.stroke),
        StrokeKind::Inside,
    );
    let inner = rect.shrink2(Vec2::new(10.0, 7.0));
    let mut child = ui.new_child(
        UiBuilder::new()
            .id_salt(("home-stat", label, value))
            .max_rect(inner)
            .layout(Layout::top_down(Align::Min)),
    );
    child.spacing_mut().item_spacing.y = 1.0;
    child.horizontal(|ui| {
        ui.spacing_mut().item_spacing.x = 5.0;
        ui.label(
            RichText::new(value)
                .font(FontId::monospace(16.0))
                .strong()
                .color(p.text),
        );
        if !unit.is_empty() {
            ui.label(RichText::new(unit).size(11.5).color(p.accent));
        }
    });
    child.label(
        RichText::new(shorten(label, (width / 5.5) as usize))
            .size(10.5)
            .monospace()
            .color(p.dim),
    );
}

fn tops(ui: &mut Ui, p: &Palette, v: &HomeView<'_>, open_usage: &mut bool) {
    if section_head(
        ui,
        p,
        tr(v.lang, "ТОП-3 МОДЕЛИ", "TOP-3 MODELS"),
        tr(v.lang, "90 ДН · КЛИК — ФИЛЬТР", "90D · CLICK — FILTER"),
        &format!("{} →", tr(v.lang, "все", "all")),
    ) {
        *open_usage = true;
    }
    let mut ranked: Vec<&UsageModel> = v.models.iter().collect();
    ranked.sort_by(|a, b| {
        b.total
            .cmp(&a.total)
            .then_with(|| b.requests.cmp(&a.requests))
    });
    if ranked.is_empty() {
        ui.label(
            RichText::new(tr(v.lang, "нет данных", "no data"))
                .size(11.0)
                .color(p.faint),
        );
        return;
    }
    let series = [
        [4.0, 7.0, 5.0, 9.0, 8.0, 12.0, 15.0],
        [12.0, 10.0, 11.0, 8.0, 9.0, 7.0, 8.0],
        [6.0, 8.0, 7.0, 10.0, 9.0, 11.0, 10.0],
    ];
    for (index, row) in ranked.into_iter().take(3).enumerate() {
        let (rect, response) =
            ui.allocate_exact_size(Vec2::new(ui.available_width(), 69.0), Sense::click());
        let painter = ui.painter_at(rect);
        if response.hovered() {
            painter.rect_filled(rect, CornerRadius::ZERO, with_alpha(p.panel_alt, 0.32));
        }
        draw_spark(
            &painter,
            Rect::from_min_max(
                Pos2::new(rect.left() + 8.0, rect.top() + 41.0),
                Pos2::new(rect.right() - 8.0, rect.bottom() - 2.0),
            ),
            &series[index],
            p.accent,
        );
        let mut child = ui.new_child(
            UiBuilder::new()
                .id_salt(("home-top", index))
                .max_rect(rect.shrink2(Vec2::new(8.0, 6.0)))
                .layout(Layout::top_down(Align::Min)),
        );
        child.spacing_mut().item_spacing.y = 2.0;
        child.horizontal(|ui| {
            ui.spacing_mut().item_spacing.x = 7.0;
            ui.label(
                RichText::new(format!("{:02}", index + 1))
                    .font(italic_font(13.0))
                    .color(p.accent),
            );
            ui.label(
                RichText::new(shorten(&row.model, 32))
                    .font(semibold(13.0))
                    .color(p.text),
            );
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.label(
                    RichText::new(compact_int(row.total.max(0) as u64))
                        .font(FontId::monospace(13.0))
                        .color(p.text),
                );
            });
        });
        child.horizontal(|ui| {
            ui.add_space(27.0);
            ui.label(
                RichText::new(shorten(
                    &format!(
                        "{} · {} req · {} err",
                        if row.provider.is_empty() {
                            "—"
                        } else {
                            row.provider.as_str()
                        },
                        row.requests.max(0),
                        row.errors.max(0)
                    ),
                    46,
                ))
                .size(11.0)
                .color(p.dim),
            );
        });
        let (line, _) = ui.allocate_exact_size(Vec2::new(rect.width(), 1.0), Sense::hover());
        painter.rect_filled(line, CornerRadius::ZERO, p.stroke.gamma_multiply(0.8));
        if response.clicked() {
            *open_usage = true;
        }
    }
}

fn draw_spark(painter: &egui::Painter, rect: Rect, values: &[f32], color: Color32) {
    if values.len() < 2 || rect.width() <= 1.0 || rect.height() <= 1.0 {
        return;
    }
    let max = values.iter().copied().fold(0.0_f32, f32::max).max(1.0);
    let min = values.iter().copied().fold(max, f32::min);
    let span = (max - min).max(1e-3);
    let points: Vec<Pos2> = values
        .iter()
        .enumerate()
        .map(|(index, value)| {
            let x = rect.left() + rect.width() * index as f32 / (values.len() - 1) as f32;
            let y = rect.bottom() - (value - min) / span * (rect.height() - 4.0) - 2.0;
            Pos2::new(x, y)
        })
        .collect();
    let smooth = catmull(&points, 6);
    if smooth.len() < 2 {
        return;
    }
    let mut mesh = egui::Mesh::default();
    for point in &smooth {
        mesh.colored_vertex(*point, with_alpha(color, 0.12));
        mesh.colored_vertex(Pos2::new(point.x, rect.bottom()), with_alpha(color, 0.01));
    }
    for index in 0..smooth.len().saturating_sub(1) {
        let base = (index * 2) as u32;
        mesh.add_triangle(base, base + 1, base + 2);
        mesh.add_triangle(base + 1, base + 3, base + 2);
    }
    painter.add(egui::Shape::mesh(mesh));
    painter.add(egui::Shape::line(smooth.clone(), Stroke::new(1.5, color)));
    if let Some(last) = smooth.last() {
        painter.circle_filled(*last, 2.4, color);
    }
}

fn days_from_civil(y: i32, m: u32, d: u32) -> i64 {
    let y = y as i64;
    let m = m as i64;
    let d = d as i64;
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(z: i64) -> (i32, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y as i32, m as u32, d as u32)
}

fn parse_iso_day(raw: &str) -> Option<i64> {
    let mut parts = raw.split('-');
    let y = parts.next()?.parse::<i32>().ok()?;
    let m = parts.next()?.parse::<u32>().ok()?;
    let d = parts.next()?.parse::<u32>().ok()?;
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    Some(days_from_civil(y, m, d))
}

fn iso_day(index: i64) -> String {
    let (y, m, d) = civil_from_days(index);
    format!("{y:04}-{m:02}-{d:02}")
}

fn weekday_mon0(index: i64) -> usize {
    (index + 3).rem_euclid(7) as usize
}

fn month_short(lang: Lang, month: u32) -> &'static str {
    const RU: [&str; 12] = [
        "янв", "фев", "мар", "апр", "май", "июн", "июл", "авг", "сен", "окт", "ноя", "дек",
    ];
    const EN: [&str; 12] = [
        "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
    ];
    match lang {
        Lang::Ru => RU[(month - 1) as usize],
        Lang::En => EN[(month - 1) as usize],
    }
}

fn catmull(points: &[Pos2], samples: usize) -> Vec<Pos2> {
    if points.len() < 2 {
        return points.to_vec();
    }
    let mut out = Vec::with_capacity(points.len() * samples);
    for i in 0..points.len() - 1 {
        let p0 = points[i.saturating_sub(1)];
        let p1 = points[i];
        let p2 = points[i + 1];
        let p3 = points[(i + 2).min(points.len() - 1)];
        for step in 0..samples {
            let t = step as f32 / samples as f32;
            let t2 = t * t;
            let t3 = t2 * t;
            out.push(Pos2::new(
                0.5 * ((2.0 * p1.x)
                    + (-p0.x + p2.x) * t
                    + (2.0 * p0.x - 5.0 * p1.x + 4.0 * p2.x - p3.x) * t2
                    + (-p0.x + 3.0 * p1.x - 3.0 * p2.x + p3.x) * t3),
                0.5 * ((2.0 * p1.y)
                    + (-p0.y + p2.y) * t
                    + (2.0 * p0.y - 5.0 * p1.y + 4.0 * p2.y - p3.y) * t2
                    + (-p0.y + 3.0 * p1.y - 3.0 * p2.y + p3.y) * t3),
            ));
        }
    }
    if let Some(last) = points.last() {
        out.push(*last);
    }
    out
}
