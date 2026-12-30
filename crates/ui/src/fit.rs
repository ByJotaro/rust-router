//! Display fitting for the fixed instrument shell.
//!
//! Both native panels are laid out on one logical 1180×760 canvas. On a
//! smaller desktop the window would otherwise be clipped by the taskbar or
//! the monitor edge. Instead of letting egui reflow at a narrower width (which
//! broke column budgets and charts), we scale the whole canvas down with
//! `zoom_factor` and shrink the OS window by the same factor. The logical
//! layout stays exactly 1180×760 at every resolution; only its physical size
//! changes. Desktop panels keep the canonical 1180×760 size and only scale
//! down on smaller work areas.
//!
//! QA screenshots and explicit `RR_*_SIZE` overrides bypass the fit so the
//! evidence is always captured at the canonical 1180×760.

/// Canonical logical design size shared by the AI and WARP panels.
pub const DESIGN_W: f32 = 1180.0;
pub const DESIGN_H: f32 = 760.0;

/// Smallest zoom we accept. Below this the text would be unreadable; the
/// window then simply uses the available area and the page scroller takes over.
pub const MIN_ZOOM: f32 = 0.55;

/// Largest adaptive zoom. The canonical 1180×760 canvas is already the
/// intended desktop size; larger monitors keep it readable instead of
/// stretching it to fill the whole screen.
pub const MAX_ZOOM: f32 = 1.0;

/// Desktop margin in physical pixels kept free around the window (24 px per
/// side). It leaves the taskbar and window shadows a little air.
pub const SCREEN_MARGIN_PX: f32 = 48.0;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Fit {
    /// Window inner size in egui/winit logical points.
    pub window: [f32; 2],
    /// egui zoom factor; `1.0` is the canonical size.
    pub zoom: f32,
}

impl Fit {
    pub const fn identity() -> Self {
        Self {
            window: [DESIGN_W, DESIGN_H],
            zoom: 1.0,
        }
    }
}

/// Fit the canonical design into a monitor work area.
///
/// `work_w`/`work_h` are physical pixels (as returned by
/// `SPI_GETWORKAREA`), `os_scale` is the monitor's DPI scale (1.0 at 96 dpi).
/// The returned `window` is in logical points: winit multiplies it by
/// `os_scale`, and egui multiplies `os_scale` by `zoom`, so the content area
/// ends up exactly `DESIGN_W × DESIGN_H` logical points.
pub fn fit_work_area(work_w: f32, work_h: f32, os_scale: f32) -> Fit {
    if !work_w.is_finite()
        || !work_h.is_finite()
        || work_w <= 1.0
        || work_h <= 1.0
        || !os_scale.is_finite()
        || os_scale <= 0.0
    {
        return Fit::identity();
    }
    let logical_w = (work_w - SCREEN_MARGIN_PX).max(320.0) / os_scale;
    let logical_h = (work_h - SCREEN_MARGIN_PX).max(240.0) / os_scale;
    let zoom = (logical_w / DESIGN_W)
        .min(logical_h / DESIGN_H)
        .clamp(MIN_ZOOM, MAX_ZOOM);
    Fit {
        window: [DESIGN_W * zoom, DESIGN_H * zoom],
        zoom,
    }
}

/// Canonical design fitted to the primary monitor. Non-Windows and headless
/// builds keep the identity fit.
pub fn system_fit() -> Fit {
    #[cfg(windows)]
    {
        if let Some((work_w, work_h, os_scale)) = windows_work_area() {
            return fit_work_area(work_w, work_h, os_scale);
        }
    }
    Fit::identity()
}

/// Fit with an explicit base size (the QA `--size` override). The base is
/// treated as the design canvas, so the aspect and all internal budgets stay
/// those of the supplied size.
pub fn fit_base(base: [f32; 2]) -> Fit {
    let fit = system_fit();
    if base == [DESIGN_W, DESIGN_H] {
        return fit;
    }
    Fit {
        window: [base[0] * fit.zoom, base[1] * fit.zoom],
        zoom: fit.zoom,
    }
}

#[cfg(windows)]
fn windows_work_area() -> Option<(f32, f32, f32)> {
    use windows_sys::Win32::Foundation::RECT;
    use windows_sys::Win32::UI::HiDpi::GetDpiForSystem;
    use windows_sys::Win32::UI::WindowsAndMessaging::{SystemParametersInfoW, SPI_GETWORKAREA};

    let mut rect = RECT {
        left: 0,
        top: 0,
        right: 0,
        bottom: 0,
    };
    // SAFETY: `rect` is a valid, writable RECT for the duration of the call;
    // SPI_GETWORKAREA writes only into that struct.
    let ok = unsafe {
        SystemParametersInfoW(
            SPI_GETWORKAREA,
            0,
            &mut rect as *mut RECT as *mut core::ffi::c_void,
            0,
        )
    };
    if ok == 0 {
        return None;
    }
    // SAFETY: GetDpiForSystem has no pointers and always returns the system
    // DPI; a zero result only happens on a broken window station.
    let dpi = unsafe { GetDpiForSystem() };
    let scale = if dpi == 0 { 1.0 } else { dpi as f32 / 96.0 };
    let width = (rect.right - rect.left).max(0) as f32;
    let height = (rect.bottom - rect.top).max(0) as f32;
    Some((width, height, scale))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn approx(a: f32, b: f32) -> bool {
        (a - b).abs() < 0.01
    }

    #[test]
    fn large_desktop_keeps_the_canonical_canvas() {
        let fit = fit_work_area(1920.0, 1032.0, 1.0);
        assert_eq!(fit.zoom, 1.0);
        assert_eq!(fit.window, [DESIGN_W, DESIGN_H]);
        assert!(fit.window[0] <= 1920.0);
        assert!(fit.window[1] <= 1032.0);

        let capped = fit_work_area(2560.0, 1440.0, 1.0);
        assert_eq!(capped.zoom, MAX_ZOOM);
        assert!(approx(capped.window[0], DESIGN_W));
        assert!(approx(capped.window[1], DESIGN_H));
    }

    #[test]
    fn small_desktop_scales_the_canvas_instead_of_reflowing() {
        let fit = fit_work_area(1366.0, 728.0, 1.0);
        // 728 - 48 = 680 available height → 680 / 760.
        assert!(approx(fit.zoom, 680.0 / 760.0), "{fit:?}");
        assert!(approx(fit.window[0], DESIGN_W * fit.zoom));
        assert!(approx(fit.window[1], DESIGN_H * fit.zoom));
        // The physical window (logical points × OS scale) fits the work area.
        assert!(fit.window[1] <= 728.0);
        assert!(fit.window[0] <= 1366.0);
    }

    #[test]
    fn hidpi_keeps_the_logical_canvas_but_shrinks_the_physical_window() {
        // 1920×1032 at 150%: the design at native DPI would be 1770×1140
        // physical, taller than the work area.
        let fit = fit_work_area(1920.0, 1032.0, 1.5);
        assert!(fit.zoom < 1.0);
        // egui content = window points / zoom = canonical logical size.
        assert!(approx(fit.window[0] / fit.zoom, DESIGN_W));
        assert!(approx(fit.window[1] / fit.zoom, DESIGN_H));
        // Physical size = window points × OS scale, inside the work area.
        assert!(fit.window[0] * 1.5 <= 1920.0);
        assert!(fit.window[1] * 1.5 <= 1032.0);
    }

    #[test]
    fn invalid_metrics_fall_back_to_identity() {
        assert_eq!(fit_work_area(0.0, 0.0, 1.0), Fit::identity());
        assert_eq!(fit_work_area(1920.0, 1080.0, 0.0), Fit::identity());
    }
}
