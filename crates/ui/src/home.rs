//! Go-panel home screen: instrument header, KPI strip, token chart, eight-month
//! heatmap and top-model sparks. The layout follows the live ai-router home
//! page 1:1; every colour comes from [`Palette`] so the rest of the panel stays
//! on the same single-theme instrument surface.

use std::collections::HashMap;
use std::time::Duration;

use eframe::egui::{
    self, Align, Button, Color32, CornerRadius, FontId, Label, Layout, Pos2, Rect, RichText, Sense,
    Stroke, StrokeKind, Ui, UiBuilder, Vec2,
};
use egui::text::LayoutJob;

use crate::i18n::{tr, Lang};
use crate::model::{compact_int, money, UsageDay, UsageDayModel, UsageModel};
use crate::theme::{bold_sans, paint_gradient_card, Palette, CARD_RADIUS};

/// Ambient visual animations (status pulses, radar sweeps) only need ~6 fps;
/// the old 80/90 ms repaint loops burned CPU around the clock just to drive
/// them. Every timed repaint now goes through these helpers.
pub const AMBIENT_FRAME: Duration = Duration::from_millis(166);

/// True while the native viewport is visible (not minimized or occluded).
/// Headless contexts leave the viewport flags unset, so they count as visible.
pub fn window_visible(ctx: &egui::Context) -> bool {
    ctx.input(|i| i.viewport().visible() != Some(false))
}

/// True while the viewport is visible and focused. Ambient animations and live
/// data fetches pause when the window sits in the background.
pub fn window_active(ctx: &egui::Context) -> bool {
    ctx.input(|i| {
        let vp = i.viewport();
        vp.visible() != Some(false) && vp.focused != Some(false)
    })
}

/// Request the next ambient animation frame at ~6 fps, but only while the
/// window is focused: hidden or background panels never wake on a timer.
pub fn request_ambient_repaint(ctx: &egui::Context) {
    if window_active(ctx) {
        ctx.request_repaint_after(AMBIENT_FRAME);
    }
}

/// Everything the overview needs from the snapshot. Kept flat so the drawing
/// code never borrows the app (and can be exercised without a window).
pub struct HomeView<'a> {
    pub lang: Lang,
    pub days: &'a [UsageDay],
    pub models: &'a [UsageModel],
    /// `usage_analytics.per_day_model` for the home sparklines. The snapshot
    /// does not carry it, so the app fetches the 90-day answer in the
    /// background; an empty slice simply leaves the sparklines blank.
    pub model_days: &'a [UsageDayModel],
    pub open_breakers: usize,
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
    // Entry/chart transitions run on egui's own animation clock (which stops
    // once settled); ambient pulses ask for frames from `pulse_dot` only.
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
            .animate_bool_with_time(egui::Id::unique("home-enter"), true, 0.35)
    } else {
        0.0
    };
    let chart_progress = if still {
        1.0
    } else if has_data {
        ui.ctx()
            .animate_bool_with_time(egui::Id::unique("home-chart-draw"), true, 0.9)
    } else {
        0.0
    };
    ui.add_space((1.0 - enter) * 6.0);

    let mut open_usage = false;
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
        return false;
    }
    kpis(ui, p, v);
    ui.add_space(6.0);
    chart(ui, p, v, chart_progress);
    ui.add_space(10.0);
    bottom(ui, p, v, &mut open_usage);
    ui.add_space(12.0);
    open_usage
}

/// Expanding halo used by the LIVE pills and the sidebar status dot. The Go
/// shell pulses its status dots every 2.4 s; this schedules the next pulse
/// frame at ~6 fps and only while the panel window is active.
pub(crate) fn pulse_dot(ui: &mut Ui, center: Pos2, color: Color32) {
    let time = ui.ctx().input(|i| i.time) as f32;
    let phase = (time / 2.4).fract();
    ui.painter().circle_stroke(
        center,
        4.5 + phase * 4.0,
        Stroke::new(1.0, color.gamma_multiply((1.0 - phase) * 0.35)),
    );
    ui.painter().circle_filled(center, 4.5, color);
    request_ambient_repaint(ui.ctx());
}

fn kpis(ui: &mut Ui, p: &Palette, v: &HomeView<'_>) {
    let gap = 10.0;
    let width = ((ui.available_width() - gap * 3.0) / 4.0).max(120.0);
    let requests_sub = format!(
        "30 дн: {} · {}",
        compact_int(v.requests_30),
        money(v.spend_cents)
    );
    let tokens_sub = format!(
        "{} {} · {} {}",
        tr(v.lang, "вход", "in"),
        compact_int(v.tokens_in_30.max(0) as u64),
        tr(v.lang, "выход", "out"),
        compact_int(v.tokens_out_30.max(0) as u64)
    );
    let requests_30 = v.requests_30.max(1);
    let tokens_per_request =
        |tokens: i64| -> u64 { (tokens.max(0) as u64 + requests_30 / 2) / requests_30 };
    let avg_tokens = tokens_per_request(v.tokens_30);
    let avg_in = tokens_per_request(v.tokens_in_30);
    let avg_out = tokens_per_request(v.tokens_out_30);
    let avg_sub = format!(
        "{} {} · {} {}",
        tr(v.lang, "вход", "in"),
        compact_int(avg_in),
        tr(v.lang, "выход", "out"),
        compact_int(avg_out)
    );
    let req_series: Vec<f32> = v
        .days
        .iter()
        .rev()
        .take(14)
        .rev()
        .map(|day| day.requests.max(0) as f32)
        .collect();
    let token_series: Vec<f32> = v
        .days
        .iter()
        .rev()
        .take(30)
        .rev()
        .map(|day| day.prompt.max(0).saturating_add(day.completion.max(0)) as f32)
        .collect();
    let avg_series: Vec<f32> = v
        .days
        .iter()
        .rev()
        .take(30)
        .rev()
        .map(|day| {
            if day.requests > 0 {
                day.prompt.max(0).saturating_add(day.completion.max(0)) as f32 / day.requests as f32
            } else {
                0.0
            }
        })
        .collect();
    let error_series: Vec<f32> = v
        .days
        .iter()
        .rev()
        .take(30)
        .rev()
        .map(|day| day.errors.max(0) as f32)
        .collect();
    // The card value, color and sparkline must all describe the same metric.
    let error_30: u64 = error_series.iter().map(|value| value.max(0.0) as u64).sum();
    let cards: [(&str, String, String, Color32, &[f32]); 4] = [
        (
            tr(v.lang, "Токенов на запрос", "Tokens per request"),
            compact_int(avg_tokens),
            avg_sub,
            p.text,
            &avg_series,
        ),
        (
            tr(v.lang, "Запросы сегодня", "Requests today"),
            compact_int(v.today_requests),
            requests_sub,
            p.text,
            &req_series,
        ),
        (
            tr(v.lang, "Токены · 30 дней", "Tokens · 30d"),
            compact_int(v.tokens_30.max(0) as u64),
            tokens_sub,
            p.text,
            &token_series,
        ),
        (
            tr(v.lang, "Ошибки за 30 дней", "Errors · 30d"),
            compact_int(error_30),
            format!(
                "{}: {} · {} {}",
                tr(v.lang, "паузы", "breakers"),
                v.open_breakers,
                compact_int(v.error_logs as u64),
                tr(v.lang, "в журнале", "in log")
            ),
            if error_30 > 0 { p.err } else { p.ok },
            &error_series,
        ),
    ];
    let (row_rect, _) =
        ui.allocate_exact_size(Vec2::new(ui.available_width(), 102.0), Sense::hover());
    let mut row = ui.new_child(
        UiBuilder::new()
            .max_rect(row_rect)
            .layout(Layout::left_to_right(Align::Center)),
    );
    row.spacing_mut().item_spacing.x = gap;
    for (label, value, sub, color, visual) in cards {
        kpi_card(&mut row, p, width, label, &value, &sub, color, visual);
    }
}

#[allow(clippy::too_many_arguments)]
fn kpi_card(
    ui: &mut Ui,
    p: &Palette,
    width: f32,
    label: &str,
    value: &str,
    sub: &str,
    value_color: Color32,
    values: &[f32],
) {
    let (rect, response) = ui.allocate_exact_size(Vec2::new(width, 102.0), Sense::hover());
    let hover = ui.ctx().animate_bool_with_time(
        egui::Id::unique(("home-kpi-hover", label)),
        response.hovered(),
        0.14,
    );
    let border = mix(p.stroke, p.accent, hover * 0.55);
    let painter = ui.painter().clone();
    paint_gradient_card(&painter, rect, p.panel_alt, p.panel, CARD_RADIUS, border);
    let inner = Rect::from_min_max(
        rect.min + Vec2::new(14.0, 12.0),
        rect.max - Vec2::new(12.0, 7.0),
    );
    let label_text = label.to_uppercase();
    let label_job = spaced_job(&label_text, 10.0, p.dim, 1.5);
    let label_galley = painter.layout_job(label_job.clone());
    let value_galley =
        painter.layout_no_wrap(value.to_owned(), FontId::monospace(28.0), value_color);
    // The caption gets the full text column; on sparkline cards the drawing
    // now sits behind the copy and is masked under it instead of forcing the
    // text to stop short of a tiny inset box.
    let caption_text = if sub.is_empty() {
        String::new()
    } else {
        let sub_chars = (inner.width() / 5.8).max(10.0) as usize;
        shorten(sub, sub_chars)
    };
    let caption_galley =
        painter.layout_no_wrap(caption_text.clone(), FontId::monospace(10.0), p.dim);
    let label_top = inner.top();
    let value_top = label_top + label_galley.size().y + 3.0;
    let caption_top = value_top + value_galley.size().y + 1.0;
    let label_box =
        Rect::from_min_size(Pos2::new(inner.left(), label_top), label_galley.size()).expand(4.0);
    let value_box =
        Rect::from_min_size(Pos2::new(inner.left(), value_top), value_galley.size()).expand(4.0);
    let caption_box = if caption_text.is_empty() {
        None
    } else {
        Some(
            Rect::from_min_size(Pos2::new(inner.left(), caption_top), caption_galley.size())
                .expand(4.0),
        )
    };
    // Sparkline cards carry one full-width chart in the lower two thirds of
    // the card. Instead of rectangular knockouts, the drawing fades smoothly
    // around the three text boxes, so there is no hard seam where copy and
    // chart meet.
    let chart_height = rect.height() * (2.0 / 3.0);
    let chart_rect = Rect::from_min_max(
        Pos2::new(rect.left() + 6.0, rect.bottom() - 4.0 - chart_height),
        Pos2::new(rect.right() - 6.0, rect.bottom() - 4.0),
    );
    let color = if values.iter().any(|value| *value > 0.0) {
        if value_color == p.err {
            p.err
        } else {
            p.accent
        }
    } else {
        p.faint
    };
    let mut text_boxes = vec![label_box, value_box];
    if let Some(caption_box) = caption_box {
        text_boxes.push(caption_box);
    }
    paint_sparkline(&painter, chart_rect, values, color, p, &text_boxes);
    let mut child = ui.new_child(
        UiBuilder::new()
            .id_salt(("home-kpi", label))
            .max_rect(inner)
            .layout(Layout::top_down(Align::Min)),
    );
    child.spacing_mut().item_spacing.y = 1.0;
    child.add(Label::new(label_job));
    child.add_space(2.0);
    child.label(
        RichText::new(value)
            .font(FontId::monospace(28.0))
            .color(value_color),
    );
    if !caption_text.is_empty() {
        child.add_space(0.0);
        child.add(
            Label::new(
                RichText::new(caption_text)
                    .size(10.0)
                    .monospace()
                    .color(p.dim),
            )
            .truncate(),
        );
    }
}

/// Left-to-right reveal across the whole card plus a wide, gentle attenuation
/// around each line of copy. The text zone never drops the chart to zero: it
/// only softens it, so the curve stays continuous behind the typography.
fn spark_alpha(x: f32, y: f32, bounds: Rect, text_boxes: &[Rect]) -> f32 {
    let quote = ((x - bounds.left()) / bounds.width().max(1.0)).clamp(0.0, 1.0);
    let smooth_x = quote * quote * (3.0 - 2.0 * quote);
    let horizontal = 0.14 + 0.86 * smooth_x;

    let mut text_factor = 1.0_f32;
    for box_rect in text_boxes {
        let dx = if x < box_rect.left() {
            box_rect.left() - x
        } else if x > box_rect.right() {
            x - box_rect.right()
        } else {
            0.0
        };
        let dy = if y < box_rect.top() {
            box_rect.top() - y
        } else if y > box_rect.bottom() {
            y - box_rect.bottom()
        } else {
            0.0
        };
        let distance = ((dx / 42.0).powi(2) + (dy / 18.0).powi(2)).sqrt();
        if distance < 1.0 {
            let t = distance.clamp(0.0, 1.0);
            let smooth = t * t * (3.0 - 2.0 * t);
            text_factor = text_factor.min(0.40 + 0.60 * smooth);
        }
    }
    horizontal * text_factor
}

fn subdivide_curve(points: &[Pos2]) -> Vec<Pos2> {
    let mut samples = Vec::new();
    if let Some(first) = points.first() {
        samples.push(*first);
    }
    for pair in points.windows(2) {
        let delta = pair[1] - pair[0];
        let steps = (delta.length() / 3.0).ceil().max(1.0) as usize;
        for index in 1..=steps {
            let t = index as f32 / steps as f32;
            samples.push(pair[0] + delta * t);
        }
    }
    samples
}

fn paint_flat_sparkline(painter: &egui::Painter, rect: Rect, color: Color32, text_boxes: &[Rect]) {
    let baseline_y = rect.bottom() - 1.0;
    let steps = ((rect.width() / 3.0).ceil() as usize).max(2);
    let width = rect.width();
    let left = rect.left();
    let clip = painter.with_clip_rect(rect);
    for index in 0..steps {
        let x0 = left + width * index as f32 / steps as f32;
        let x1 = left + width * (index + 1) as f32 / steps as f32;
        let alpha = spark_alpha((x0 + x1) * 0.5, baseline_y, rect, text_boxes);
        if alpha > 0.002 {
            clip.line_segment(
                [Pos2::new(x0, baseline_y), Pos2::new(x1, baseline_y)],
                Stroke::new(1.0, with_alpha(color, alpha)),
            );
        }
    }
}

fn paint_sparkline(
    painter: &egui::Painter,
    rect: Rect,
    values: &[f32],
    color: Color32,
    p: &Palette,
    text_boxes: &[Rect],
) {
    let max = values.iter().copied().fold(0.0_f32, f32::max);
    let active = values.len() >= 2 && max > 0.0;
    if !active {
        paint_flat_sparkline(painter, rect, p.stroke.gamma_multiply(0.85), text_boxes);
        return;
    }
    let baseline_y = rect.bottom() - 1.0;
    let span = (rect.height() - 4.0).max(1.0);
    let step = rect.width() / (values.len() - 1) as f32;
    let points: Vec<Pos2> = values
        .iter()
        .enumerate()
        .map(|(index, value)| {
            let normalized = (value / max).clamp(0.0, 1.0);
            Pos2::new(
                rect.left() + index as f32 * step,
                baseline_y - span * normalized,
            )
        })
        .collect();
    let samples = subdivide_curve(&points);
    let clip = painter.with_clip_rect(rect);

    let mut fill = egui::Mesh::default();
    let bottom = with_alpha(color, 0.0);
    for point in &samples {
        let alpha = spark_alpha(point.x, point.y, rect, text_boxes);
        fill.colored_vertex(*point, with_alpha(color, alpha * 58.0 / 255.0));
        fill.colored_vertex(Pos2::new(point.x, rect.bottom()), bottom);
    }
    for index in 0..samples.len().saturating_sub(1) {
        let a = (index * 2) as u32;
        fill.add_triangle(a, a + 1, a + 2);
        fill.add_triangle(a + 1, a + 3, a + 2);
    }
    clip.add(egui::Shape::mesh(fill));

    for pair in samples.windows(2) {
        let mid = Pos2::new((pair[0].x + pair[1].x) * 0.5, (pair[0].y + pair[1].y) * 0.5);
        let alpha = spark_alpha(mid.x, mid.y, rect, text_boxes);
        if alpha <= 0.004 {
            continue;
        }
        clip.line_segment(
            [pair[0], pair[1]],
            Stroke::new(1.35, with_alpha(color, alpha)),
        );
    }
    if let Some(last) = samples.last() {
        let alpha = spark_alpha(last.x, last.y, rect, text_boxes);
        if alpha > 0.004 {
            clip.circle_filled(*last, 4.4, with_alpha(color, alpha * 54.0 / 255.0));
            clip.circle_filled(*last, 2.35, with_alpha(color, alpha));
        }
    }
}

fn section_head(ui: &mut Ui, p: &Palette, title: &str, hint: &str, action: &str) -> bool {
    let width = ui.available_width();
    let mut clicked = false;
    ui.add_space(4.0);
    ui.horizontal(|ui| {
        ui.add(Label::new(spaced_job(
            &title.to_uppercase(),
            11.0,
            p.dim,
            2.0,
        )));
        if !hint.is_empty() {
            ui.add_space(6.0);
            ui.add(Label::new(spaced_job("·", 10.0, p.faint, 0.0)));
            ui.add_space(6.0);
            ui.add(Label::new(spaced_job(
                &hint.to_uppercase(),
                10.0,
                p.faint,
                1.2,
            )));
        }
        // The action belongs on the column's right rail. The old fixed 28 px
        // offset left it floating under the title and made the accent hint
        // read as a second heading.
        if !action.is_empty() {
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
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
        }
    });
    ui.add_space(8.0);
    let (line, _) = ui.allocate_exact_size(Vec2::new(width, 1.0), Sense::hover());
    ui.painter().rect_filled(line, CornerRadius::ZERO, p.stroke);
    ui.add_space(6.0);
    clicked
}

pub fn spaced_job(text: &str, size: f32, color: Color32, spacing: f32) -> LayoutJob {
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
        ui.allocate_exact_size(Vec2::new(ui.available_width(), 230.0), Sense::hover());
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
    let raw_max = values
        .iter()
        .fold(0.0_f64, |acc, value| acc.max(*value))
        .max(1.0);
    // Nice axis ticks keep 0 / 800k / 1.6M readable instead of 819.4k;
    // the badge still quotes the exact measured peak.
    let tick_step = f64::from(nice_tick_step((raw_max / 2.0) as f32));
    let steps = (raw_max / tick_step).ceil().max(1.0) as usize;
    let axis_max = tick_step * steps as f64;
    let max = raw_max;
    let plot = Rect::from_min_max(
        Pos2::new(rect.left() + 54.0, rect.top() + 46.0),
        Pos2::new(rect.right() - 16.0, rect.top() + 200.0),
    );
    for tick in 0..=steps {
        let frac = tick as f64 / steps as f64;
        let y = plot.bottom() - plot.height() * frac as f32;
        painter.line_segment(
            [Pos2::new(plot.left(), y), Pos2::new(plot.right(), y)],
            Stroke::new(1.0, p.stroke.gamma_multiply(0.42)),
        );
        painter.text(
            Pos2::new(rect.left() + 12.0, y),
            egui::Align2::LEFT_CENTER,
            compact_int((axis_max * frac) as u64),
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
            let y = plot.bottom() - plot.height() * (*value / axis_max) as f32;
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
    let revealed =
        painter.with_clip_rect(Rect::from_min_max(rect.min, Pos2::new(edge, rect.bottom())));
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
    if reveal > 0.98 {
        if let Some(last) = points.last() {
            painter.circle_stroke(*last, 6.2, Stroke::new(1.0, p.accent.gamma_multiply(0.38)));
        }
    }
    if reveal > 0.85 {
        if let Some(point) = points.get(max_index) {
            let text = format!("max {}", compact_int(max as u64));
            let width = text.chars().count() as f32 * 5.6 + 13.0;
            let height = 18.0;
            let x = (point.x - width * 0.5).clamp(rect.left() + 5.0, rect.right() - width - 5.0);
            // Keep the badge above the peak; when the curve touches the top
            // of the plot, lift it into the reserved top padding instead of
            // dropping it onto the rising line.
            let y = if point.y > plot.top() + 26.0 {
                point.y - height - 9.0
            } else {
                rect.top() + 8.0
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
            (
                points[index].x - short.chars().count() as f32 * 3.0,
                egui::Align2::LEFT_TOP,
            )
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
        tops(ui, p, v, open_usage, None);
        return;
    }
    let gap = 16.0;
    let left = ((full - gap) * 0.6183).max(280.0);
    let right = (full - gap - left).max(220.0);
    let mut grid_height = 0.0_f32;
    ui.horizontal_top(|ui| {
        ui.spacing_mut().item_spacing.x = 0.0;
        ui.allocate_ui_with_layout(Vec2::new(left, 1.0), Layout::top_down(Align::Min), |ui| {
            grid_height = calendar(ui, p, v, open_usage);
        });
        ui.add_space(gap);
        ui.allocate_ui_with_layout(Vec2::new(right, 1.0), Layout::top_down(Align::Min), |ui| {
            tops(ui, p, v, open_usage, Some(grid_height));
        });
    });
}

/// Returns the height from the column's content start (below the section
/// rule) to the bottom edge of the last heatmap cell. The top-model column
/// uses it to end on the same pixel as the calendar grid.
fn calendar(ui: &mut Ui, p: &Palette, v: &HomeView<'_>, open_usage: &mut bool) -> f32 {
    let mut sorted: Vec<&UsageDay> = v
        .days
        .iter()
        .filter(|day| parse_iso_day(&day.day).is_some())
        .collect();
    sorted.sort_by(|a, b| a.day.cmp(&b.day));
    sorted.dedup_by(|a, b| a.day == b.day);
    let Some(last) = sorted.last().copied() else {
        return 0.0;
    };
    let last_data_idx = parse_iso_day(&last.day).unwrap_or(0);
    // The heatmap is a calendar, not a plot of the data: it always ends on
    // today so the current month and its empty days are visible like the Go
    // panel. Days without rows simply stay empty.
    let today_idx = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| (d.as_secs() / 86_400) as i64)
        .unwrap_or(last_data_idx);
    // Live follows the wall clock so today's empty cells stay visible. Demo
    // data ends on a fixed day; anchoring to today would show two stale weeks
    // and cut the 30-day rate roughly in half.
    let last_idx = if v.live {
        today_idx.max(last_data_idx)
    } else {
        last_data_idx
    };
    // Eight calendar months ending in the current month. Twelve months
    // squeezed a full year into the same column width: 61 week-columns left
    // ~6 px cells, while half a year made them ~18 px and visually heavy.
    // Eight months land at ~35 columns and ~13 px squares.
    let (last_year, last_month, _) = civil_from_days(last_idx);
    let first_month_index = last_year as i64 * 12 + (last_month as i64 - 1) - 7;
    let start_idx = days_from_civil(
        first_month_index.div_euclid(12) as i32,
        first_month_index.rem_euclid(12) as u32 + 1,
        1,
    );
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
    let mut requests_year = 0i64;
    for index in start_idx..=last_idx {
        let key = iso_day(index);
        let Some(day) = by_day.get(key.as_str()).copied() else {
            continue;
        };
        requests_year = requests_year.saturating_add(day.requests.max(0));
        let tokens = day.prompt.max(0).saturating_add(day.completion.max(0));
        if tokens > 0 {
            active_year += 1;
        }
        if tokens > peak_tokens {
            peak_tokens = tokens;
            peak_idx = index;
        }
        max_tokens = max_tokens.max(tokens);
    }
    let max_tokens = max_tokens.max(1);
    let span_days = (last_idx - start_idx + 1).max(1);
    // The grid spans eight calendar months and the snapshot carries the full
    // year rollup. Compute the strip over the actual covered span so Home
    // does not dilute the rate with months that were never fetched.
    let coverage_start = v
        .days
        .iter()
        .filter_map(|day| parse_iso_day(&day.day))
        .filter(|index| (start_idx..=last_idx).contains(index))
        .min();
    let coverage_days = coverage_start
        .map(|start| (last_idx - start + 1).max(1))
        .unwrap_or(span_days);
    let per_day = requests_year / coverage_days;
    let active_pct = (active_year * 100 / coverage_days).clamp(0, 100);
    let peak_date = iso_day(peak_idx);

    if section_head(
        ui,
        p,
        &format!(
            "{} — 8 {}",
            tr(v.lang, "АКТИВНОСТЬ", "ACTIVITY"),
            tr(v.lang, "МЕСЯЦЕВ", "MONTHS")
        ),
        &format!(
            "{} · {} {}",
            tr(v.lang, "ТОКЕНЫ ПО ДНЯМ", "TOKENS BY DAY"),
            coverage_days,
            tr(v.lang, "ДН", "D")
        ),
        "",
    ) {
        *open_usage = true;
    }
    let content_top = ui.cursor().top();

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
    let total_weeks = (pad as i64 + span_days + 6) / 7;
    let available = ui.available_width().max(100.0);
    // Eight months give ~35 week-columns, so squares land around 13 px at
    // the shipped 1180 px window instead of the 6 px dots of the old
    // 61-column strip or the oversized 18 px squares of the half-year grid.
    let step = (available / total_weeks as f32).clamp(8.0, 24.0);
    let cell = (step - 3.0).clamp(6.0, 21.0);
    let max_cols = total_weeks.max(1);
    let start_col = 0;
    let first_visible_day = start_idx - pad as i64;
    let (area, _) = ui.allocate_exact_size(
        Vec2::new(available, 16.0 + 7.0 * step - 3.0),
        Sense::hover(),
    );
    let content_height = (area.top() + 16.0 + 6.0 * step + cell - content_top).max(0.0);
    let heat_top = area.top() + 16.0;
    let painter = ui.painter_at(area);
    let mut last_label_x = f32::NEG_INFINITY;
    let (mut year, mut month, _) = civil_from_days(start_idx);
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
            painter.rect_filled(cell_rect, CornerRadius::same(2), p.cell0);
        } else {
            painter.rect_filled(
                cell_rect,
                CornerRadius::same(2),
                p.heat[(level - 1) as usize],
            );
        }
        if index == peak_idx && peak_tokens > 0 {
            painter.rect_stroke(
                cell_rect,
                CornerRadius::same(2),
                Stroke::new(1.0, p.text.gamma_multiply(0.8)),
                StrokeKind::Inside,
            );
        }
        let response = ui.interact(
            cell_rect,
            ui.scope_id().with(("home-day", index)),
            Sense::hover(),
        );
        if response.hovered() && std::env::var_os("RR_PANEL_SHOT").is_none() {
            painter.rect_stroke(
                cell_rect,
                CornerRadius::same(2),
                Stroke::new(1.2, p.text),
                StrokeKind::Inside,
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
    content_height
}

fn stat_card(ui: &mut Ui, p: &Palette, width: f32, value: &str, unit: &str, label: &str) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(width, 50.0), Sense::hover());
    let painter = ui.painter().clone();
    paint_gradient_card(&painter, rect, p.panel_alt, p.panel, CARD_RADIUS, p.stroke);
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
                .font(FontId::monospace(16.5))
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

fn tops(
    ui: &mut Ui,
    p: &Palette,
    v: &HomeView<'_>,
    open_usage: &mut bool,
    align_height: Option<f32>,
) {
    if section_head(
        ui,
        p,
        tr(v.lang, "ТОП-3 МОДЕЛИ", "TOP-3 MODELS"),
        tr(v.lang, "90 ДН", "90D"),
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
    ranked.truncate(3);
    // One shared x axis for every sparkline: the same 90 calendar days the
    // section reports. The ledger only returns days with traffic, so filling
    // from the axis (not from the sparse rows) keeps idle days visible as
    // zeros and prevents the curves from being time-compressed.
    let last_data_idx = v
        .days
        .iter()
        .filter_map(|day| parse_iso_day(&day.day))
        .max();
    let today_idx = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| (duration.as_secs() / 86_400) as i64)
        .ok();
    let anchor_idx = match last_data_idx {
        Some(last) if v.live => today_idx.map_or(last, |today| today.max(last)),
        Some(last) => last,
        None => today_idx.unwrap_or(0),
    };
    let axis: Vec<String> = (anchor_idx - 89..=anchor_idx).map(iso_day).collect();
    let fallback_height = 3.0 * 70.0;
    let total_height = align_height.unwrap_or(fallback_height).max(3.0 * 38.0);
    let row_height = total_height / 3.0;
    let rank_width = 30.0;
    ui.set_width(ui.available_width());
    ui.spacing_mut().item_spacing.y = 0.0;
    let mut separators = Vec::with_capacity(2);
    for (index, row) in ranked.into_iter().enumerate() {
        let (rect, response) =
            ui.allocate_exact_size(Vec2::new(ui.available_width(), row_height), Sense::click());
        let response = response
            .on_hover_cursor(egui::CursorIcon::PointingHand)
            .on_hover_text(format!(
                "{} · {} {}",
                row.model,
                compact_int(row.requests.max(0) as u64),
                tr(v.lang, "запросов", "requests")
            ));
        let painter = ui.painter_at(rect);
        if response.hovered() {
            painter.rect_filled(rect, CornerRadius::ZERO, with_alpha(p.panel_alt, 0.34));
        }
        let left = rect.left() + 6.0;
        let right = rect.right() - 6.0;
        // Sparkline lives in the lower band of the row and is painted first so
        // the two text lines stay crisp on top of it, exactly like the Go
        // panel's graph-under-label treatment.
        let spark_h = (row_height - 36.0).clamp(12.0, 26.0);
        let spark = Rect::from_min_max(
            Pos2::new(left + rank_width, rect.bottom() - spark_h - 2.0),
            Pos2::new(right, rect.bottom() - 2.0),
        );
        let series = top_model_series(v.model_days, &row.model, &row.provider, &axis);
        paint_top_spark(&painter, spark, &series, p);
        // Bold proportional Inter Tight numerals instead of the italic mono
        // face: the rank reads as an editorial index next to the mono model
        // name and stays distinct from the accent value on the right.
        painter.text(
            Pos2::new(left + 0.5, rect.top() + 3.5),
            egui::Align2::LEFT_TOP,
            format!("{:02}", index + 1),
            bold_sans(17.0),
            p.accent,
        );
        let name_x = left + rank_width;
        let name_max = ((right - name_x - 66.0) / 6.4).max(10.0) as usize;
        painter.text(
            Pos2::new(name_x, rect.top() + 6.0),
            egui::Align2::LEFT_TOP,
            shorten(&row.model, name_max),
            FontId::monospace(12.5),
            p.text,
        );
        painter.text(
            Pos2::new(right, rect.top() + 6.0),
            egui::Align2::RIGHT_TOP,
            compact_int(row.total.max(0) as u64),
            FontId::monospace(12.0),
            p.accent,
        );
        painter.text(
            Pos2::new(name_x, rect.top() + 21.0),
            egui::Align2::LEFT_TOP,
            shorten(
                &format!(
                    "{} · {} {} · {} {}",
                    if row.provider.is_empty() {
                        "—"
                    } else {
                        row.provider.as_str()
                    },
                    compact_int(row.requests.max(0) as u64),
                    tr(v.lang, "запр", "req"),
                    compact_int(row.errors.max(0) as u64),
                    tr(v.lang, "ош", "err")
                ),
                52,
            ),
            FontId::monospace(10.5),
            p.dim,
        );
        if index + 1 < 3 {
            separators.push(rect.bottom());
        }
        if response.clicked() {
            *open_usage = true;
        }
    }
    // Paint separators on the column painter: a row-local painter clips a
    // line that lands on the row's fractional bottom edge.
    for y in separators {
        let line_y = (y - 0.5).round();
        ui.painter().rect_filled(
            Rect::from_min_max(
                Pos2::new(ui.max_rect().left(), line_y),
                Pos2::new(ui.max_rect().right(), line_y + 1.0),
            ),
            CornerRadius::ZERO,
            p.stroke.gamma_multiply(0.8),
        );
    }
}

/// Smallest 1–2–2.5–5–10 step covering `raw` for home chart ticks.
fn nice_tick_step(raw: f32) -> f32 {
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

/// Daily token totals for one model on the shared day axis. Rows missing from
/// the analytics answer are genuine zero-traffic days, not gaps to skip.
fn top_model_series(
    rows: &[UsageDayModel],
    model: &str,
    provider: &str,
    axis: &[String],
) -> Vec<f32> {
    let mut by_day: HashMap<&str, f32> = HashMap::new();
    for row in rows {
        if row.model == model && row.provider == provider {
            let total = row.total_tokens().max(0) as f32;
            *by_day.entry(row.day.as_str()).or_insert(0.0) += total;
        }
    }
    if axis.is_empty() {
        let mut days: Vec<&str> = by_day.keys().copied().collect();
        days.sort_unstable();
        return days
            .into_iter()
            .map(|day| by_day.get(day).copied().unwrap_or(0.0))
            .collect();
    }
    axis.iter()
        .map(|day| by_day.get(day.as_str()).copied().unwrap_or(0.0))
        .collect()
}

/// Smooth ember sparkline: min/max-normalised so low-traffic models still show
/// their shape, with a soft vertical wash under the curve.
fn paint_top_spark(painter: &egui::Painter, rect: Rect, values: &[f32], p: &Palette) {
    let baseline = Rect::from_min_max(
        Pos2::new(rect.left(), rect.bottom() - 1.0),
        Pos2::new(rect.right(), rect.bottom()),
    );
    let active = values.iter().any(|value| *value > 0.0);
    if values.len() < 2 || !active {
        painter.rect_filled(baseline, CornerRadius::ZERO, p.stroke.gamma_multiply(0.55));
        return;
    }
    let min = values.iter().copied().fold(f32::INFINITY, f32::min);
    let max = values.iter().copied().fold(f32::NEG_INFINITY, f32::max);
    let span = (max - min).max(1.0);
    let inner = Rect::from_min_max(
        Pos2::new(rect.left(), rect.top() + 1.0),
        Pos2::new(rect.right(), rect.bottom() - 2.0),
    );
    let step = inner.width() / (values.len() - 1) as f32;
    let points: Vec<Pos2> = values
        .iter()
        .enumerate()
        .map(|(index, value)| {
            let t = ((value - min) / span).clamp(0.0, 1.0);
            Pos2::new(
                inner.left() + index as f32 * step,
                inner.bottom() - t * inner.height(),
            )
        })
        .collect();
    let curve = smooth_curve(&points, 8, inner.top(), inner.bottom());
    let top = with_alpha(p.accent, 0.30);
    let bottom = with_alpha(p.accent, 0.0);
    let mut fill = egui::Mesh::default();
    for point in &curve {
        fill.colored_vertex(*point, top);
        fill.colored_vertex(Pos2::new(point.x, inner.bottom()), bottom);
    }
    for index in 0..curve.len().saturating_sub(1) {
        let base = (index * 2) as u32;
        fill.add_triangle(base, base + 1, base + 2);
        fill.add_triangle(base + 1, base + 3, base + 2);
    }
    painter.add(egui::Shape::mesh(fill));
    painter.add(egui::Shape::line(curve, Stroke::new(1.35, p.accent)));
    if let Some(last) = points.last() {
        painter.circle_filled(*last, 2.1, p.accent);
    }
}

/// Catmull-Rom sampling. Clamped vertically so the curve never paints over
/// the row's text band.
fn smooth_curve(points: &[Pos2], samples: usize, top: f32, bottom: f32) -> Vec<Pos2> {
    if points.len() < 2 {
        return points.to_vec();
    }
    let mut out = Vec::with_capacity((points.len() - 1) * samples + 1);
    for index in 0..points.len() - 1 {
        let p0 = points[index.saturating_sub(1)];
        let p1 = points[index];
        let p2 = points[index + 1];
        let p3 = points[(index + 2).min(points.len() - 1)];
        for sample in 0..samples {
            let t = sample as f32 / samples as f32;
            let t2 = t * t;
            let t3 = t2 * t;
            let x = 0.5
                * ((2.0 * p1.x)
                    + (-p0.x + p2.x) * t
                    + (2.0 * p0.x - 5.0 * p1.x + 4.0 * p2.x - p3.x) * t2
                    + (-p0.x + 3.0 * p1.x - 3.0 * p2.x + p3.x) * t3);
            let y = 0.5
                * ((2.0 * p1.y)
                    + (-p0.y + p2.y) * t
                    + (2.0 * p0.y - 5.0 * p1.y + 4.0 * p2.y - p3.y) * t2
                    + (-p0.y + 3.0 * p1.y - 3.0 * p2.y + p3.y) * t3);
            out.push(Pos2::new(x, y.clamp(top, bottom)));
        }
    }
    out.push(*points.last().unwrap_or(&points[0]));
    out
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn top_model_series_uses_calendar_axis_and_provider() {
        let start = days_from_civil(2026, 9, 1);
        let axis: Vec<String> = (0..90).map(|offset| iso_day(start + offset)).collect();
        let rows = vec![
            UsageDayModel {
                day: axis[9].clone(),
                model: "m".to_owned(),
                provider: "p".to_owned(),
                prompt: 100,
                completion: 20,
                ..UsageDayModel::default()
            },
            UsageDayModel {
                day: "2026-09-10".to_owned(),
                model: "m".to_owned(),
                provider: "other".to_owned(),
                prompt: 999,
                completion: 999,
                ..UsageDayModel::default()
            },
        ];
        let series = top_model_series(&rows, "m", "p", &axis);
        assert_eq!(series.len(), 90);
        assert_eq!(series[9], 120.0);
        assert_eq!(series.iter().sum::<f32>(), 120.0);
    }
}
