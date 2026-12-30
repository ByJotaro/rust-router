//! Instrument-panel theme: near-black surfaces, one accent, monospace numbers.
//! Bundled Inter Tight and JetBrains Mono match the Go panel's typography.

use std::sync::Arc;

use eframe::egui::{
    Color32, Context, CornerRadius, FontData, FontDefinitions, FontFamily, FontId, Mesh, Painter,
    Pos2, Rect, Shape, Stroke, StrokeKind, TextStyle, Visuals,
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

pub fn mono_bold(size: f32) -> FontId {
    FontId::new(size, family("mono-bold"))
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
    bg: Color32::from_rgb(0x14, 0x15, 0x19),
    paper: Color32::from_rgb(0x19, 0x1a, 0x1f),
    canvas: Color32::from_rgb(0x10, 0x11, 0x15),
    panel: Color32::from_rgb(0x1d, 0x1e, 0x24),
    panel_alt: Color32::from_rgb(0x25, 0x26, 0x2e),
    raised: Color32::from_rgb(0x30, 0x32, 0x3b),
    stroke: Color32::from_rgb(0x39, 0x3b, 0x46),
    cell0: Color32::from_rgb(0x24, 0x25, 0x2c),
    heat: [
        Color32::from_rgb(0x3f, 0x11, 0x15),
        Color32::from_rgb(0x61, 0x16, 0x1c),
        Color32::from_rgb(0x81, 0x1a, 0x20),
        Color32::from_rgb(0x9a, 0x1d, 0x24),
        Color32::from_rgb(0xc4, 0x24, 0x2c),
    ],
    text: Color32::from_rgb(0xf6, 0xf7, 0xf9),
    dim: Color32::from_rgb(0xc2, 0xc5, 0xce),
    faint: Color32::from_rgb(0x8d, 0x91, 0x9d),
    accent: Color32::from_rgb(0xeb, 0x51, 0x58),
    // Semantic colours stay on the mono surface: one accent red, one success
    // green, one warning amber and one informational wave-blue.  A green LIVE
    // pill and amber paused/limit state are what make the panel read as a live
    // instrument instead of a white-on-black mock.
    ok: Color32::from_rgb(0x98, 0xe2, 0xb5),
    warn: Color32::from_rgb(0xf2, 0xb4, 0x3a),
    err: Color32::from_rgb(0xff, 0x5f, 0x66),
    info: Color32::from_rgb(0x91, 0xc8, 0xe8),
    retry: Color32::from_rgb(0x7e, 0xbe, 0xe4),
};

pub const CORNER: CornerRadius = CornerRadius::same(14);
pub const CORNER_SM: CornerRadius = CornerRadius::same(8);

/// Shared shell metrics. Both native panels use the same masthead height,
/// page padding and overlay-scrollbar gutter so their rhythm never drifts.
pub const MASTHEAD_H: f32 = 52.0;
pub const PAGE_PAD_X: f32 = 16.0;
pub const PAGE_PAD_Y: f32 = 12.0;
pub const PAGE_RIGHT_GUTTER: f32 = 12.0;
pub const CARD_PAD_X: i8 = 18;
pub const CARD_PAD_Y: i8 = 16;

/// Shared layout rhythm. Screens compose these steps instead of scattering
/// one-off pixel values, so identical controls keep identical gaps.
pub const SPACE_2: f32 = 2.0;
pub const SPACE_4: f32 = 4.0;
pub const SPACE_6: f32 = 6.0;
pub const SPACE_8: f32 = 8.0;
pub const SPACE_10: f32 = 10.0;
pub const SPACE_12: f32 = 12.0;
pub const SPACE_16: f32 = 16.0;
pub const SPACE_20: f32 = 20.0;

/// Shared control and toolbar metrics. Search rows, journal filters and
/// provider filters all use the same surface, padding and search width.
pub const TOOLBAR_PAD_X: i8 = 10;
pub const TOOLBAR_PAD_Y: i8 = 8;
pub const TOOLBAR_GAP: f32 = 10.0;
pub const SEARCH_W: f32 = 250.0;
pub const CONTROL_H_SM: f32 = 24.0;
pub const CONTROL_H_TABS: f32 = 26.0;
pub const CONTROL_H_QUIET: f32 = 28.0;
pub const CONTROL_H_MD: f32 = 30.0;
pub const CARD_RADIUS: f32 = 10.0;

fn mix_color(a: Color32, b: Color32, t: f32) -> Color32 {
    let t = t.clamp(0.0, 1.0);
    let lerp = |x: u8, y: u8| (x as f32 + (y as f32 - x as f32) * t).round() as u8;
    Color32::from_rgba_unmultiplied(
        lerp(a.r(), b.r()),
        lerp(a.g(), b.g()),
        lerp(a.b(), b.b()),
        lerp(a.a(), b.a()),
    )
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

/// One vertical gradient card mesh shared by the Home KPI tiles and every
/// reusable [`crate::widgets::card`] surface. Callers that need the gradient
/// behind content reserve a painter slot with this mesh, while plain cards
/// paint it directly with [`paint_gradient_card`].
pub fn gradient_card_mesh(rect: Rect, top: Color32, bottom: Color32, radius: f32) -> Mesh {
    let mut mesh = Mesh::default();
    let steps = 20;
    for step in 0..=steps {
        let t = step as f32 / steps as f32;
        let y = rect.top() + rect.height() * t;
        let inset = rounded_inset(rect, y, radius);
        let color = mix_color(top, bottom, t);
        mesh.colored_vertex(Pos2::new(rect.left() + inset, y), color);
        mesh.colored_vertex(Pos2::new(rect.right() - inset, y), color);
    }
    for step in 0..steps {
        let a = (step * 2) as u32;
        mesh.add_triangle(a, a + 1, a + 2);
        mesh.add_triangle(a + 1, a + 3, a + 2);
    }
    mesh
}

/// Paints the same card surface used by Home: a rounded vertical gradient
/// from `top` to `bottom` plus an inside hairline border.
pub fn paint_gradient_card(
    painter: &Painter,
    rect: Rect,
    top: Color32,
    bottom: Color32,
    radius: f32,
    border: Color32,
) {
    painter.add(Shape::mesh(gradient_card_mesh(rect, top, bottom, radius)));
    painter.rect_stroke(
        rect,
        CornerRadius::same(radius as u8),
        Stroke::new(1.0, border),
        StrokeKind::Inside,
    );
}

pub fn apply(ctx: &Context) {
    apply_with(ctx, PALETTE);
}

/// Shared instrument theme with an explicit palette. Both panels currently
/// use the same graphite + ember palette so the products read as siblings;
/// the explicit-palette entry point stays available for future theming.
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
    visuals.text_edit_bg_color = Some(Color32::from_rgb(0x16, 0x17, 0x1d));
    visuals.selection.bg_fill = p.accent.gamma_multiply(0.16);
    visuals.selection.stroke = Stroke::new(1.0, p.accent);
    visuals.hyperlink_color = p.info;
    visuals.window_stroke = Stroke::new(1.0, p.stroke);
    visuals.window_corner_radius = CORNER;
    visuals.menu_corner_radius = CornerRadius::same(12);

    visuals.widgets.noninteractive.bg_fill = p.panel;
    visuals.widgets.noninteractive.weak_bg_fill = p.panel;
    visuals.widgets.noninteractive.bg_stroke = Stroke::new(1.0, p.stroke);
    visuals.widgets.noninteractive.fg_stroke = Stroke::new(1.0, p.text);
    visuals.widgets.noninteractive.corner_radius = CORNER_SM;

    // Scroll handles use `inactive.bg_fill`; panel_alt (#24252b) on the
    // graphite canvas was a 1.2:1 ghost. The neutral raised greys keep the
    // bar visible without turning it into a white pillar.
    visuals.widgets.inactive.bg_fill = Color32::from_rgb(0x40, 0x42, 0x4d);
    visuals.widgets.inactive.weak_bg_fill = p.panel_alt;
    visuals.widgets.inactive.bg_stroke = Stroke::new(1.0, p.stroke);
    visuals.widgets.inactive.fg_stroke = Stroke::new(1.0, p.text);
    visuals.widgets.inactive.corner_radius = CORNER_SM;

    visuals.widgets.hovered.bg_fill = Color32::from_rgb(0x50, 0x52, 0x5f);
    visuals.widgets.hovered.weak_bg_fill = p.raised;
    visuals.widgets.hovered.bg_stroke = Stroke::new(1.0, p.accent.gamma_multiply(0.7));
    visuals.widgets.hovered.fg_stroke = Stroke::new(1.0, Color32::WHITE);
    visuals.widgets.hovered.corner_radius = CORNER_SM;

    visuals.widgets.active.bg_fill = Color32::from_rgb(0x5c, 0x5e, 0x6b);
    visuals.widgets.active.weak_bg_fill = p.raised;
    visuals.widgets.active.bg_stroke = Stroke::new(1.0, p.accent);
    visuals.widgets.active.fg_stroke = Stroke::new(1.0, Color32::WHITE);
    visuals.widgets.active.corner_radius = CORNER_SM;

    visuals.widgets.open.bg_fill = p.raised;
    visuals.widgets.open.weak_bg_fill = p.raised;
    visuals.widgets.open.bg_stroke = Stroke::new(1.0, p.stroke);
    visuals.widgets.open.fg_stroke = Stroke::new(1.0, p.text);
    visuals.widgets.open.corner_radius = CORNER_SM;

    ctx.all_styles_mut(|style| {
        style.visuals = visuals.clone();
        style.spacing.item_spacing = eframe::egui::vec2(9.0, 7.0);
        style.spacing.button_padding = eframe::egui::vec2(10.0, 5.0);
        style.spacing.menu_margin = eframe::egui::Margin::same(6);
        style.spacing.indent = 16.0;
        // Overlay scrollbars: no reserved gutter, no pillar at rest. The
        // handle fades in while the pointer is over the scroller or a drag
        // is active, so fitting pages stay edge-to-edge and long tables
        // still expose where they are without shifting their columns.
        let mut scroll = eframe::egui::style::ScrollStyle::solid();
        scroll.floating = true;
        scroll.bar_width = 8.0;
        scroll.floating_width = 4.0;
        scroll.floating_allocated_width = 0.0;
        scroll.bar_inner_margin = 2.0;
        scroll.handle_min_length = 28.0;
        scroll.dormant_background_opacity = 0.05;
        scroll.active_background_opacity = 0.22;
        scroll.interact_background_opacity = 0.55;
        scroll.dormant_handle_opacity = 0.32;
        scroll.active_handle_opacity = 0.55;
        scroll.interact_handle_opacity = 0.95;
        scroll.foreground_color = false;
        style.spacing.scroll = scroll;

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
