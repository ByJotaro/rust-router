//! Instrument-panel theme: near-black surfaces, one accent, monospace numbers.
//! Bundled Inter Tight and JetBrains Mono match the Go panel's typography.

use std::sync::Arc;

use eframe::egui::{
    Color32, Context, CornerRadius, FontData, FontDefinitions, FontFamily, FontId, Stroke,
    TextStyle, Visuals,
};

fn family(name: &str) -> FontFamily {
    FontFamily::Name(name.into())
}

/// Italic mono face for the accent half of the home heading.
pub fn italic_font(size: f32) -> FontId {
    FontId::new(size, family("mono-italic"))
}

pub fn bold_sans(size: f32) -> FontId {
    FontId::new(size, family("sans-bold"))
}

pub fn semibold(size: f32) -> FontId {
    FontId::new(size, family("sans-semibold"))
}

#[derive(Clone, Copy, Debug)]
pub struct Palette {
    pub bg: Color32,
    /// Header band above the content (`--hd` in the Go shell).
    pub paper: Color32,
    /// Chart/plot surface (`--canvas`).
    pub canvas: Color32,
    pub panel: Color32,
    pub panel_alt: Color32,
    pub raised: Color32,
    pub stroke: Color32,
    /// Empty heatmap cell (`--cell0`).
    pub cell0: Color32,
    /// Five heat steps, light to hot.
    pub heat: [Color32; 5],
    pub text: Color32,
    pub dim: Color32,
    pub faint: Color32,
    pub accent: Color32,
    pub ok: Color32,
    pub warn: Color32,
    pub err: Color32,
    pub info: Color32,
    /// Retry/attempt marker in journals. Wave-blue, never a success colour.
    pub retry: Color32,
}

pub const PALETTE: Palette = Palette {
    // Graphite, not pure black: every surface keeps a neutral grey base so the
    // red accent and the white type sit on one continuous instrument panel.
    bg: Color32::from_rgb(0x17, 0x18, 0x1c),
    paper: Color32::from_rgb(0x1b, 0x1c, 0x21),
    canvas: Color32::from_rgb(0x14, 0x15, 0x19),
    panel: Color32::from_rgb(0x1e, 0x1f, 0x24),
    panel_alt: Color32::from_rgb(0x24, 0x25, 0x2b),
    raised: Color32::from_rgb(0x2c, 0x2d, 0x34),
    stroke: Color32::from_rgb(0x35, 0x36, 0x3d),
    cell0: Color32::from_rgb(0x25, 0x26, 0x2c),
    heat: [
        Color32::from_rgb(0x3d, 0x11, 0x14),
        Color32::from_rgb(0x5c, 0x16, 0x1b),
        Color32::from_rgb(0x7a, 0x1d, 0x22),
        Color32::from_rgb(0x8f, 0x1d, 0x22),
        Color32::from_rgb(0xb0, 0x20, 0x27),
    ],
    text: Color32::from_rgb(0xf5, 0xf5, 0xf7),
    dim: Color32::from_rgb(0xb9, 0xba, 0xc2),
    faint: Color32::from_rgb(0x8a, 0x8b, 0x94),
    accent: Color32::from_rgb(0xe5, 0x48, 0x4d),
    // Semantic colours stay on the mono surface: one accent red, one success
    // green, one warning amber and one informational wave-blue.  A green LIVE
    // pill and amber paused/limit state are what make the panel read as a live
    // instrument instead of a white-on-black mock.
    ok: Color32::from_rgb(0x9b, 0xe0, 0xb4),
    warn: Color32::from_rgb(0xf0, 0xb4, 0x29),
    err: Color32::from_rgb(0xff, 0x5c, 0x61),
    info: Color32::from_rgb(0x8e, 0xc5, 0xe6),
    retry: Color32::from_rgb(0x7c, 0xbc, 0xdf),
};

pub const CORNER: CornerRadius = CornerRadius::same(8);
pub const CORNER_SM: CornerRadius = CornerRadius::same(5);

pub fn apply(ctx: &Context) {
    apply_with(ctx, PALETTE);
}

/// Same instrument theme with an explicit palette. The warp panel uses a
/// colder accent on the same graphite base so the two products read as
/// siblings, not clones.
pub fn apply_with(ctx: &Context, p: Palette) {
    let mut fonts = FontDefinitions::default();
    for (name, bytes) in [
        (
            "inter",
            &include_bytes!("../assets/fonts/InterTight-Regular.ttf")[..],
        ),
        (
            "inter-semibold",
            &include_bytes!("../assets/fonts/InterTight-SemiBold.ttf")[..],
        ),
        (
            "inter-bold",
            &include_bytes!("../assets/fonts/InterTight-Bold.ttf")[..],
        ),
        (
            "jetbrains",
            &include_bytes!("../assets/fonts/JetBrainsMono-Regular.ttf")[..],
        ),
        (
            "jetbrains-bold",
            &include_bytes!("../assets/fonts/JetBrainsMono-Bold.ttf")[..],
        ),
        (
            "jetbrains-italic",
            &include_bytes!("../assets/fonts/JetBrainsMono-RegularItalic.ttf")[..],
        ),
    ] {
        fonts
            .font_data
            .insert(name.to_owned(), Arc::new(FontData::from_static(bytes)));
    }
    fonts
        .families
        .entry(FontFamily::Proportional)
        .or_default()
        .insert(0, "inter".to_owned());
    fonts
        .families
        .entry(FontFamily::Monospace)
        .or_default()
        .insert(0, "jetbrains".to_owned());
    for (name, font) in [
        ("sans-semibold", "inter-semibold"),
        ("sans-bold", "inter-bold"),
        ("mono-bold", "jetbrains-bold"),
        ("mono-italic", "jetbrains-italic"),
    ] {
        fonts
            .families
            .insert(family(name), vec![font.to_owned(), "inter".to_owned()]);
    }
    ctx.set_fonts(fonts);

    ctx.set_theme(eframe::egui::Theme::Dark);
    let mut visuals = Visuals::dark();
    visuals.panel_fill = p.bg;
    visuals.window_fill = p.panel;
    visuals.extreme_bg_color = p.bg;
    visuals.faint_bg_color = p.panel_alt;
    visuals.text_edit_bg_color = Some(p.panel_alt);
    visuals.selection.bg_fill = p.accent.gamma_multiply(0.16);
    visuals.selection.stroke = Stroke::new(1.0, p.accent);
    visuals.hyperlink_color = p.info;
    visuals.window_stroke = Stroke::new(1.0, p.stroke);
    visuals.window_corner_radius = CORNER;
    visuals.menu_corner_radius = CORNER;

    visuals.widgets.noninteractive.bg_fill = p.panel;
    visuals.widgets.noninteractive.weak_bg_fill = p.panel;
    visuals.widgets.noninteractive.bg_stroke = Stroke::new(1.0, p.stroke);
    visuals.widgets.noninteractive.fg_stroke = Stroke::new(1.0, p.text);

    // Scroll handles use `inactive.bg_fill`; panel_alt (#24252b) on the
    // graphite canvas was a 1.2:1 ghost. The neutral raised greys keep the
    // bar visible without turning it into a white pillar.
    visuals.widgets.inactive.bg_fill = Color32::from_rgb(0x3a, 0x3b, 0x44);
    visuals.widgets.inactive.weak_bg_fill = p.panel_alt;
    visuals.widgets.inactive.bg_stroke = Stroke::new(1.0, p.stroke);
    visuals.widgets.inactive.fg_stroke = Stroke::new(1.0, p.text);

    visuals.widgets.hovered.bg_fill = Color32::from_rgb(0x4a, 0x4b, 0x55);
    visuals.widgets.hovered.weak_bg_fill = p.raised;
    visuals.widgets.hovered.bg_stroke = Stroke::new(1.0, p.accent.gamma_multiply(0.7));
    visuals.widgets.hovered.fg_stroke = Stroke::new(1.0, Color32::WHITE);

    visuals.widgets.active.bg_fill = Color32::from_rgb(0x56, 0x57, 0x62);
    visuals.widgets.active.weak_bg_fill = p.raised;
    visuals.widgets.active.bg_stroke = Stroke::new(1.0, p.accent);
    visuals.widgets.active.fg_stroke = Stroke::new(1.0, Color32::WHITE);

    visuals.widgets.open.bg_fill = p.raised;
    visuals.widgets.open.weak_bg_fill = p.raised;
    visuals.widgets.open.bg_stroke = Stroke::new(1.0, p.stroke);
    visuals.widgets.open.fg_stroke = Stroke::new(1.0, p.text);

    ctx.all_styles_mut(|style| {
        style.visuals = visuals.clone();
        style.spacing.item_spacing = eframe::egui::vec2(9.0, 7.0);
        style.spacing.button_padding = eframe::egui::vec2(10.0, 5.0);
        style.spacing.menu_margin = eframe::egui::Margin::same(6);
        style.spacing.indent = 16.0;
        // The default floating bar is invisible at rest, which made every
        // clipped table look like a dead end. Solid bars make the page
        // affordance explicit; the pages reserve the same 24 px for them.
        style.spacing.scroll = eframe::egui::style::ScrollStyle::solid();
        style.spacing.scroll.bar_width = 6.0;
        style.spacing.scroll.bar_inner_margin = 2.0;
        // `foreground_color` paints the handle with the text colour, which on
        // this palette is near-white: a bright pillar over the graphite. Use
        // the widget fill instead (panel_alt -> raised on hover).
        style.spacing.scroll.foreground_color = false;

        style.text_styles.insert(
            TextStyle::Heading,
            FontId::new(20.0, FontFamily::Proportional),
        );
        style
            .text_styles
            .insert(TextStyle::Body, FontId::new(13.0, FontFamily::Proportional));
        style.text_styles.insert(
            TextStyle::Button,
            FontId::new(13.0, FontFamily::Proportional),
        );
        style.text_styles.insert(
            TextStyle::Small,
            FontId::new(10.5, FontFamily::Proportional),
        );
        style.text_styles.insert(
            TextStyle::Monospace,
            FontId::new(12.0, FontFamily::Monospace),
        );
    });
}
