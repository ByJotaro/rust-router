//! Minimal sparkline widget drawn with the egui painter.

use eframe::egui::{self, Color32, Response, Sense, Shape, Stroke, Ui, Vec2, Widget};

pub struct Sparkline<'a> {
    values: &'a [f32],
    height: f32,
    color: Color32,
    fill: bool,
}

impl<'a> Sparkline<'a> {
    pub fn new(values: &'a [f32]) -> Self {
        Self {
            values,
            height: 54.0,
            color: Color32::from_rgb(0x59, 0xd3, 0xc0),
            fill: true,
        }
    }

    pub fn height(mut self, height: f32) -> Self {
        self.height = height;
        self
    }

    pub fn color(mut self, color: Color32) -> Self {
        self.color = color;
        self
    }

    pub fn fill(mut self, fill: bool) -> Self {
        self.fill = fill;
        self
    }
}

impl Widget for Sparkline<'_> {
    fn ui(self, ui: &mut Ui) -> Response {
        let width = ui.available_width().max(48.0);
        let (rect, response) =
            ui.allocate_exact_size(Vec2::new(width, self.height), Sense::hover());
        if !ui.is_rect_visible(rect) {
            return response;
        }
        let painter = ui.painter_at(rect);

        // Baseline grid: three faint lines.
        let grid = Stroke::new(1.0, Color32::from_rgba_unmultiplied(0x8a, 0x96, 0xa2, 26));
        for i in 1..=3 {
            let y = rect.top() + rect.height() * i as f32 / 4.0;
            painter.line_segment(
                [egui::pos2(rect.left(), y), egui::pos2(rect.right(), y)],
                grid,
            );
        }

        let n = self.values.len();
        if n == 0 {
            painter.text(
                rect.center(),
                egui::Align2::CENTER_CENTER,
                "no data",
                egui::FontId::monospace(10.0),
                Color32::from_rgb(0x5d, 0x68, 0x73),
            );
            return response;
        }

        let min = self.values.iter().copied().fold(f32::INFINITY, f32::min);
        let max = self
            .values
            .iter()
            .copied()
            .fold(f32::NEG_INFINITY, f32::max);
        let span = (max - min).max(0.0001);
        let pad = 3.0;
        let usable_h = (rect.height() - pad * 2.0).max(1.0);
        let x_at = |i: usize| {
            if n <= 1 {
                rect.center().x
            } else {
                rect.left() + rect.width() * i as f32 / (n - 1) as f32
            }
        };
        let y_at = |v: f32| rect.bottom() - pad - (v - min) / span * usable_h;

        let points: Vec<egui::Pos2> = self
            .values
            .iter()
            .enumerate()
            .map(|(i, v)| egui::pos2(x_at(i), y_at(*v)))
            .collect();

        if self.fill && points.len() > 1 {
            let mut poly = points.clone();
            poly.push(egui::pos2(rect.right(), rect.bottom()));
            poly.push(egui::pos2(rect.left(), rect.bottom()));
            painter.add(Shape::convex_polygon(
                poly,
                Color32::from_rgba_unmultiplied(self.color.r(), self.color.g(), self.color.b(), 34),
                Stroke::NONE,
            ));
        }
        if points.len() > 1 {
            painter.add(Shape::line(points.clone(), Stroke::new(1.5, self.color)));
        }
        if let Some(last) = points.last() {
            painter.circle_filled(*last, 2.2, self.color);
        }

        let last = *self.values.last().unwrap_or(&0.0);
        response.on_hover_text(format!(
            "last {:.0}   min {:.0}   max {:.0}",
            last, min, max
        ))
    }
}
