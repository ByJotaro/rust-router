//! Instrument-panel theme: near-black surfaces, one accent, monospace numbers.
//! No bundled fonts: egui's default Ubuntu/Hack fonts already cover Cyrillic.

use eframe::egui::{
    Color32, Context, CornerRadius, FontFamily, FontId, Stroke, TextStyle, Visuals,
};

#[derive(Clone, Copy, Debug)]
pub struct Palette {
    pub bg: Color32,
    pub panel: Color32,
    pub panel_alt: Color32,
    pub raised: Color32,
    pub stroke: Color32,
    pub text: Color32,
    pub dim: Color32,
    pub faint: Color32,
    pub accent: Color32,
    pub ok: Color32,
    pub warn: Color32,
    pub err: Color32,
    pub info: Color32,
}

pub const PALETTE: Palette = Palette {
    bg: Color32::from_rgb(0x0b, 0x0d, 0x0f),
    panel: Color32::from_rgb(0x12, 0x16, 0x1a),
    panel_alt: Color32::from_rgb(0x17, 0x1c, 0x21),
    raised: Color32::from_rgb(0x1d, 0x23, 0x29),
    stroke: Color32::from_rgb(0x27, 0x2f, 0x37),
    text: Color32::from_rgb(0xd9, 0xdf, 0xe6),
    dim: Color32::from_rgb(0x8a, 0x96, 0xa2),
    faint: Color32::from_rgb(0x5d, 0x68, 0x73),
    accent: Color32::from_rgb(0x59, 0xd3, 0xc0),
    ok: Color32::from_rgb(0x5f, 0xcf, 0x8a),
    warn: Color32::from_rgb(0xe0, 0xb2, 0x5c),
    err: Color32::from_rgb(0xef, 0x6b, 0x6b),
    info: Color32::from_rgb(0x6a, 0xa9, 0xff),
};

pub const CORNER: CornerRadius = CornerRadius::same(5);
pub const CORNER_SM: CornerRadius = CornerRadius::same(3);

pub fn apply(ctx: &Context) {
    ctx.set_theme(eframe::egui::Theme::Dark);
    let p = PALETTE;
    let mut visuals = Visuals::dark();
    visuals.panel_fill = p.bg;
    visuals.window_fill = p.panel;
    visuals.extreme_bg_color = p.bg;
    visuals.faint_bg_color = p.panel_alt;
    visuals.text_edit_bg_color = Some(p.panel_alt);
    visuals.selection.bg_fill = p.accent.gamma_multiply(0.30);
    visuals.selection.stroke = Stroke::new(1.0, p.accent);
    visuals.hyperlink_color = p.info;
    visuals.window_stroke = Stroke::new(1.0, p.stroke);
    visuals.window_corner_radius = CORNER;
    visuals.menu_corner_radius = CORNER;

    visuals.widgets.noninteractive.bg_fill = p.panel;
    visuals.widgets.noninteractive.weak_bg_fill = p.panel;
    visuals.widgets.noninteractive.bg_stroke = Stroke::new(1.0, p.stroke);
    visuals.widgets.noninteractive.fg_stroke = Stroke::new(1.0, p.text);

    visuals.widgets.inactive.bg_fill = p.panel_alt;
    visuals.widgets.inactive.weak_bg_fill = p.panel_alt;
    visuals.widgets.inactive.bg_stroke = Stroke::new(1.0, p.stroke);
    visuals.widgets.inactive.fg_stroke = Stroke::new(1.0, p.text);

    visuals.widgets.hovered.bg_fill = p.raised;
    visuals.widgets.hovered.weak_bg_fill = p.raised;
    visuals.widgets.hovered.bg_stroke = Stroke::new(1.0, p.accent.gamma_multiply(0.7));
    visuals.widgets.hovered.fg_stroke = Stroke::new(1.0, Color32::WHITE);

    visuals.widgets.active.bg_fill = p.raised;
    visuals.widgets.active.weak_bg_fill = p.raised;
    visuals.widgets.active.bg_stroke = Stroke::new(1.0, p.accent);
    visuals.widgets.active.fg_stroke = Stroke::new(1.0, Color32::WHITE);

    visuals.widgets.open.bg_fill = p.raised;
    visuals.widgets.open.weak_bg_fill = p.raised;
    visuals.widgets.open.bg_stroke = Stroke::new(1.0, p.stroke);
    visuals.widgets.open.fg_stroke = Stroke::new(1.0, p.text);

    ctx.all_styles_mut(|style| {
        style.visuals = visuals.clone();
        style.spacing.item_spacing = eframe::egui::vec2(8.0, 6.0);
        style.spacing.button_padding = eframe::egui::vec2(10.0, 5.0);
        style.spacing.menu_margin = eframe::egui::Margin::same(6);
        style.spacing.indent = 16.0;

        style.text_styles.insert(
            TextStyle::Heading,
            FontId::new(21.0, FontFamily::Proportional),
        );
        style
            .text_styles
            .insert(TextStyle::Body, FontId::new(13.5, FontFamily::Proportional));
        style.text_styles.insert(
            TextStyle::Button,
            FontId::new(13.5, FontFamily::Proportional),
        );
        style.text_styles.insert(
            TextStyle::Small,
            FontId::new(11.0, FontFamily::Proportional),
        );
        style.text_styles.insert(
            TextStyle::Monospace,
            FontId::new(12.5, FontFamily::Monospace),
        );
    });
}
