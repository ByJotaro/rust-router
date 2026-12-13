//! Small shared widgets: cards, chips, KPI tiles, usage bars.

use eframe::egui::{
    self, Color32, CornerRadius, Frame, Margin, Response, RichText, Sense, Stroke, Ui,
};

use crate::theme::{Palette, CORNER, CORNER_SM};

pub fn card<R>(ui: &mut Ui, p: &Palette, add: impl FnOnce(&mut Ui) -> R) -> egui::InnerResponse<R> {
    Frame::new()
        .fill(p.panel)
        .stroke(Stroke::new(1.0, p.stroke))
        .corner_radius(CORNER)
        .inner_margin(Margin::symmetric(14, 12))
        .show(ui, add)
}

pub fn badge(ui: &mut Ui, _p: &Palette, text: &str, fg: Color32) -> Response {
    Frame::new()
        .fill(fg.gamma_multiply(0.13))
        .stroke(Stroke::new(1.0, fg.gamma_multiply(0.45)))
        .corner_radius(CORNER_SM)
        .inner_margin(Margin::symmetric(6, 1))
        .show(ui, |ui| {
            ui.label(RichText::new(text).size(10.0).monospace().color(fg));
        })
        .response
        .on_hover_text(text)
}

pub fn dot(ui: &mut Ui, color: Color32, radius: f32) {
    let (rect, _) =
        ui.allocate_exact_size(egui::vec2(radius * 2.0 + 2.0, radius * 2.0), Sense::hover());
    ui.painter().circle_filled(rect.center(), radius, color);
}

pub fn kpi(ui: &mut Ui, p: &Palette, label: &str, value: &str, sub: &str, _accent: Color32) {
    card(ui, p, |ui| {
        ui.set_min_height(60.0);
        ui.label(
            RichText::new(label.to_uppercase())
                .size(10.0)
                .monospace()
                .color(p.dim),
        );
        ui.add_space(3.0);
        ui.label(
            RichText::new(value)
                .size(20.0)
                .monospace()
                .color(p.text)
                .strong(),
        );
        ui.add_space(1.0);
        if !sub.is_empty() {
            ui.label(RichText::new(sub).size(10.0).color(p.faint));
        }
    });
}

pub fn bar(ui: &mut Ui, p: &Palette, frac: Option<f32>, color: Color32, width: f32) {
    let height = 5.0;
    let (rect, response) = ui.allocate_exact_size(egui::vec2(width, height), Sense::hover());
    ui.painter().rect_filled(rect, CornerRadius::same(2), p.bg);
    if let Some(frac) = frac {
        let f = frac.clamp(0.0, 1.0);
        if f > 0.0 {
            let filled =
                egui::Rect::from_min_size(rect.min, egui::vec2(rect.width() * f, rect.height()));
            ui.painter()
                .rect_filled(filled, CornerRadius::same(2), color);
        }
        response.on_hover_text(format!("{:.0}%", f * 100.0));
    } else {
        response.on_hover_text("unlimited");
    }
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
    ui.horizontal(|ui| {
        ui.label(RichText::new(title).size(15.0).strong().color(p.text));
        if !hint.is_empty() {
            ui.label(RichText::new(hint).size(11.0).color(p.faint));
        }
    });
    ui.add_space(8.0);
}

pub fn kv(ui: &mut Ui, p: &Palette, key: &str, value: &str) {
    ui.horizontal(|ui| {
        ui.add_sized(
            [150.0, 18.0],
            egui::Label::new(RichText::new(key).size(11.5).color(p.dim)),
        );
        ui.label(RichText::new(value).size(12.5).monospace().color(p.text));
    });
}

pub fn muted(text: impl Into<String>) -> RichText {
    RichText::new(text).size(11.5)
}

pub fn hline(ui: &mut Ui, p: &Palette) {
    ui.add_space(4.0);
    let width = ui.available_width();
    let (rect, _) = ui.allocate_exact_size(egui::vec2(width, 1.0), Sense::hover());
    ui.painter().rect_filled(rect, CornerRadius::ZERO, p.stroke);
    ui.add_space(4.0);
}
