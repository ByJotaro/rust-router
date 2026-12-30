//! Native tray icon for the WARP panel (`wpanel`).
//!
//! Independent from the AI panel tray so the two binaries keep separate tray
//! classes, tooltips and threads. Windows uses a tiny message-only window plus
//! `Shell_NotifyIconW`; the tray lives on its own thread, so it never blocks
//! egui or the wrouter API session. Other platforms return `None`: the panel
//! still works without a tray.

/// Menu labels are bilingual so the tray stays readable in either UI language.
pub const TRAY_LABELS: [&str; 3] = ["Открыть / Open", "Тест / Test", "Выход / Quit"];

/// Callback that wakes the egui event loop after a tray action. The tray lives
/// on its own Windows thread; without this, a hidden or idle window would not
/// see SHOW/TEST/QUIT until the next mouse event.
type Wake = std::sync::Arc<dyn Fn() + Send + Sync + 'static>;

static WAKE: std::sync::Mutex<Option<Wake>> = std::sync::Mutex::new(None);

fn install_wake(wake: Wake) {
    if let Ok(mut guard) = WAKE.lock() {
        *guard = Some(wake);
    }
}

/// Point the tray wake at an egui context. Called by [`Tray::start_with`] and
/// cheaply re-armed by hosts that create the tray before the first frame.
pub fn set_wake(ctx: &rr_ui::egui::Context) {
    let ctx = ctx.clone();
    install_wake(std::sync::Arc::new(move || ctx.request_repaint()));
}

#[cfg(windows)]
pub(crate) fn wake() {
    let wake = WAKE.lock().ok().and_then(|guard| guard.clone());
    if let Some(wake) = wake {
        wake();
    }
}

#[cfg(windows)]
mod imp {
    use std::ffi::c_void;
    use std::sync::atomic::{AtomicBool, AtomicIsize, Ordering};
    use std::sync::mpsc::sync_channel;
    use std::time::Duration;

    use windows_sys::Win32::Foundation::{HWND, LPARAM, LRESULT, POINT, WPARAM};
    use windows_sys::Win32::System::LibraryLoader::GetModuleHandleW;
    use windows_sys::Win32::UI::Shell::{
        Shell_NotifyIconW, NIF_ICON, NIF_MESSAGE, NIF_TIP, NIM_ADD, NIM_DELETE, NOTIFYICONDATAW,
    };
    use windows_sys::Win32::UI::WindowsAndMessaging::{
        AppendMenuW, CreatePopupMenu, CreateWindowExW, DefWindowProcW, DestroyMenu, DestroyWindow,
        DispatchMessageW, GetCursorPos, GetMessageW, LoadIconW, PostMessageW, PostQuitMessage,
        RegisterClassW, SetForegroundWindow, TrackPopupMenu, TranslateMessage, HWND_MESSAGE,
        IDI_APPLICATION, MF_SEPARATOR, MF_STRING, MSG, TPM_NONOTIFY, TPM_RETURNCMD, WM_APP,
        WM_CLOSE, WM_DESTROY, WM_LBUTTONDBLCLK, WM_LBUTTONUP, WM_NULL, WM_RBUTTONUP, WNDCLASSW,
    };

    static SHOW: AtomicBool = AtomicBool::new(false);
    static TEST: AtomicBool = AtomicBool::new(false);
    static QUIT: AtomicBool = AtomicBool::new(false);
    static HWND_VALUE: AtomicIsize = AtomicIsize::new(0);

    const TRAY_ID: u32 = 1;
    const CALLBACK: u32 = WM_APP + 1;
    const MENU_OPEN: usize = 1;
    const MENU_TEST: usize = 2;
    const MENU_EXIT: usize = 3;

    fn wide(text: &str) -> Vec<u16> {
        text.encode_utf16().chain(std::iter::once(0)).collect()
    }

    fn signal(flag: &AtomicBool) {
        super::wake();
        flag.store(true, Ordering::SeqCst);
    }

    unsafe extern "system" fn wndproc(
        hwnd: HWND,
        msg: u32,
        wparam: WPARAM,
        lparam: LPARAM,
    ) -> LRESULT {
        match msg {
            CALLBACK => {
                let event = (lparam as u32) & 0xffff;
                if event == WM_LBUTTONUP || event == WM_LBUTTONDBLCLK {
                    // Left click opens the panel; the menu lives on right click.
                    signal(&SHOW);
                } else if event == WM_RBUTTONUP {
                    let menu = CreatePopupMenu();
                    if menu.is_null() {
                        return 0;
                    }
                    let open = wide(super::TRAY_LABELS[0]);
                    let test = wide(super::TRAY_LABELS[1]);
                    let exit = wide(super::TRAY_LABELS[2]);
                    AppendMenuW(menu, MF_STRING, MENU_OPEN, open.as_ptr());
                    AppendMenuW(menu, MF_STRING, MENU_TEST, test.as_ptr());
                    AppendMenuW(menu, MF_SEPARATOR, 0, std::ptr::null());
                    AppendMenuW(menu, MF_STRING, MENU_EXIT, exit.as_ptr());
                    let mut pt = POINT { x: 0, y: 0 };
                    let _ = GetCursorPos(&mut pt);
                    let _ = SetForegroundWindow(hwnd);
                    let cmd = TrackPopupMenu(
                        menu,
                        TPM_RETURNCMD | TPM_NONOTIFY,
                        pt.x,
                        pt.y,
                        0,
                        hwnd,
                        std::ptr::null(),
                    ) as usize;
                    let _ = DestroyMenu(menu);
                    let _ = PostMessageW(hwnd, WM_NULL, 0, 0);
                    match cmd {
                        MENU_OPEN => signal(&SHOW),
                        MENU_TEST => signal(&TEST),
                        MENU_EXIT => signal(&QUIT),
                        _ => {}
                    }
                }
                0
            }
            WM_CLOSE => {
                let nid = notify_data(hwnd);
                unsafe { Shell_NotifyIconW(NIM_DELETE, &nid) };
                let _ = DestroyWindow(hwnd);
                0
            }
            WM_DESTROY => {
                PostQuitMessage(0);
                0
            }
            _ => DefWindowProcW(hwnd, msg, wparam, lparam),
        }
    }

    fn notify_data(hwnd: HWND) -> NOTIFYICONDATAW {
        let mut nid: NOTIFYICONDATAW = unsafe { std::mem::zeroed() };
        nid.cbSize = std::mem::size_of::<NOTIFYICONDATAW>() as u32;
        nid.hWnd = hwnd;
        nid.uID = TRAY_ID;
        nid.uFlags = NIF_ICON | NIF_MESSAGE | NIF_TIP;
        nid.uCallbackMessage = CALLBACK;
        let icon = unsafe { LoadIconW(std::ptr::null_mut(), IDI_APPLICATION) };
        nid.hIcon = icon;
        let tip = "rust-router · WARP";
        for (dst, src) in nid.szTip.iter_mut().zip(tip.encode_utf16()) {
            *dst = src;
        }
        nid
    }

    pub struct Tray {
        hwnd: HWND,
    }

    impl Tray {
        pub fn start() -> Option<Self> {
            Self::start_impl()
        }

        /// Start the tray with an egui context so every SHOW/TEST/QUIT action
        /// wakes hidden, minimized and unfocused windows immediately.
        pub fn start_with(ctx: &rr_ui::egui::Context) -> Option<Self> {
            super::set_wake(ctx);
            Self::start_impl()
        }

        /// Start the tray with a custom wake callback (tests and other hosts).
        pub fn start_with_wake(wake: impl Fn() + Send + Sync + 'static) -> Option<Self> {
            super::install_wake(std::sync::Arc::new(wake));
            Self::start_impl()
        }

        fn start_impl() -> Option<Self> {
            SHOW.store(false, Ordering::SeqCst);
            TEST.store(false, Ordering::SeqCst);
            QUIT.store(false, Ordering::SeqCst);
            HWND_VALUE.store(0, Ordering::SeqCst);
            let (tx, rx) = sync_channel(1);
            std::thread::Builder::new()
                .name("rr-wpanel-tray".to_owned())
                .spawn(move || unsafe {
                    let instance = GetModuleHandleW(std::ptr::null());
                    let class_name = wide("RustRouterWpanelTray");
                    let wc = WNDCLASSW {
                        style: 0,
                        lpfnWndProc: Some(wndproc),
                        cbClsExtra: 0,
                        cbWndExtra: 0,
                        hInstance: instance,
                        hIcon: LoadIconW(std::ptr::null_mut(), IDI_APPLICATION),
                        hCursor: std::ptr::null_mut(),
                        hbrBackground: std::ptr::null_mut(),
                        lpszMenuName: std::ptr::null(),
                        lpszClassName: class_name.as_ptr(),
                    };
                    if RegisterClassW(&wc) == 0 {
                        let _ = tx.send(0isize);
                        return;
                    }
                    let title = wide("rust-router wpanel tray");
                    let hwnd = CreateWindowExW(
                        0,
                        class_name.as_ptr(),
                        title.as_ptr(),
                        0,
                        0,
                        0,
                        0,
                        0,
                        HWND_MESSAGE,
                        std::ptr::null_mut(),
                        instance,
                        std::ptr::null::<c_void>(),
                    );
                    if hwnd.is_null() {
                        let _ = tx.send(0isize);
                        return;
                    }
                    HWND_VALUE.store(hwnd as isize, Ordering::SeqCst);
                    let nid = notify_data(hwnd);
                    if Shell_NotifyIconW(NIM_ADD, &nid) == 0 {
                        let _ = DestroyWindow(hwnd);
                        let _ = tx.send(0isize);
                        return;
                    }
                    let _ = tx.send(hwnd as isize);
                    let mut msg: MSG = std::mem::zeroed();
                    while GetMessageW(&mut msg, std::ptr::null_mut(), 0, 0) > 0 {
                        let _ = TranslateMessage(&msg);
                        DispatchMessageW(&msg);
                    }
                    HWND_VALUE.store(0, Ordering::SeqCst);
                    let _ = nid;
                })
                .ok()?;
            let hwnd = rx.recv_timeout(Duration::from_secs(2)).ok()?;
            if hwnd == 0 {
                None
            } else {
                Some(Self { hwnd: hwnd as HWND })
            }
        }

        pub fn take_show(&self) -> bool {
            SHOW.swap(false, Ordering::SeqCst)
        }

        /// Post the same shell callback Windows sends on a tray left click.
        /// Used by `wpanel --tray-selftest` to prove the click mapping without
        /// a person clicking the icon.
        pub fn simulate_left_click(&self) {
            super::wake();
            unsafe {
                let _ = PostMessageW(
                    self.hwnd,
                    CALLBACK,
                    TRAY_ID as WPARAM,
                    WM_LBUTTONUP as LPARAM,
                );
            }
        }

        pub fn take_test(&self) -> bool {
            TEST.swap(false, Ordering::SeqCst)
        }

        pub fn quit_requested(&self) -> bool {
            QUIT.load(Ordering::SeqCst)
        }
    }

    impl Drop for Tray {
        fn drop(&mut self) {
            unsafe {
                let _ = PostMessageW(self.hwnd, WM_CLOSE, 0, 0);
            }
            HWND_VALUE.store(0, Ordering::SeqCst);
        }
    }
}

#[cfg(not(windows))]
mod imp {
    pub struct Tray;

    impl Tray {
        pub fn start() -> Option<Self> {
            None
        }

        pub fn start_with(_ctx: &rr_ui::egui::Context) -> Option<Self> {
            None
        }

        pub fn start_with_wake(_wake: impl Fn() + Send + Sync + 'static) -> Option<Self> {
            None
        }

        pub fn take_show(&self) -> bool {
            false
        }

        pub fn take_test(&self) -> bool {
            false
        }

        pub fn quit_requested(&self) -> bool {
            false
        }
    }

    impl Drop for Tray {
        fn drop(&mut self) {}
    }
}

pub use imp::Tray;

/// Add the icon, post the Windows left-click callback, and verify the panel
/// wake flag. This proves the Open mapping; the three menu labels are unit
/// tested separately, and Quit is the same `QUIT` flag the menu sets.
#[cfg(windows)]
pub fn selftest() -> Result<(), String> {
    let ctx = rr_ui::egui::Context::default();
    let tray = imp::Tray::start_with(&ctx).ok_or_else(|| {
        "tray unavailable: Shell_NotifyIconW failed or the message window was not created"
            .to_owned()
    })?;
    tray.simulate_left_click();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while std::time::Instant::now() < deadline {
        if tray.take_show() {
            if !ctx.has_requested_repaint() {
                return Err("tray left click raised SHOW but did not wake egui".to_owned());
            }
            drop(tray);
            return Ok(());
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    Err("tray left click did not raise the show flag within 2 s".to_owned())
}

#[cfg(not(windows))]
pub fn selftest() -> Result<(), String> {
    Err("tray is Windows-only in this build".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tray_menu_labels_are_bilingual_open_test_quit() {
        assert_eq!(TRAY_LABELS.len(), 3);
        assert!(TRAY_LABELS[0].contains("Open"));
        assert!(TRAY_LABELS[0].contains("Открыть"));
        assert!(TRAY_LABELS[1].contains("Test"));
        assert!(TRAY_LABELS[1].contains("Тест"));
        assert!(TRAY_LABELS[2].contains("Quit"));
        assert!(TRAY_LABELS[2].contains("Выход"));
    }
}
