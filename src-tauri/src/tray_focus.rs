//! adzol fork, Windows only: remembers the application window the user was
//! working in. A click on the tray icon makes the taskbar the foreground window,
//! so before a tray-started/stopped dictation we hand focus back; otherwise the
//! transcript would be pasted into the taskbar.

use std::sync::atomic::{AtomicIsize, Ordering};
use std::time::Duration;

use windows::Win32::Foundation::HWND;
use windows::Win32::UI::WindowsAndMessaging::{
    GetClassNameW, GetForegroundWindow, GetWindowThreadProcessId, IsWindow, SetForegroundWindow,
};

static LAST_APP_WINDOW: AtomicIsize = AtomicIsize::new(0);

/// Shell surfaces that take focus when the tray or desktop is clicked.
const SHELL_CLASSES: &[&str] = &[
    "Shell_TrayWnd",
    "Shell_SecondaryTrayWnd",
    "NotifyIconOverflowWindow",
    "TopLevelWindowForOverflowXamlIsland",
    "XamlExplorerHostIslandWindow",
    "Windows.UI.Core.CoreWindow",
    "Progman",
    "WorkerW",
];

fn is_app_window(hwnd: HWND) -> bool {
    if hwnd.is_invalid() {
        return false;
    }
    let mut pid = 0u32;
    unsafe { GetWindowThreadProcessId(hwnd, Some(&mut pid as *mut u32)) };
    if pid == std::process::id() {
        return false; // Handy's own windows (settings, overlay)
    }
    let mut buf = [0u16; 256];
    let len = unsafe { GetClassNameW(hwnd, &mut buf) }.max(0) as usize;
    let class = String::from_utf16_lossy(&buf[..len]);
    !SHELL_CLASSES.contains(&class.as_str())
}

/// Poll the foreground window (cheap) and keep the last real application window.
pub fn start() {
    let _ = std::thread::Builder::new()
        .name("tray-focus".into())
        .spawn(|| loop {
            let hwnd = unsafe { GetForegroundWindow() };
            if is_app_window(hwnd) {
                LAST_APP_WINDOW.store(hwnd.0 as isize, Ordering::Relaxed);
            }
            std::thread::sleep(Duration::from_millis(150));
        });
}

/// Give focus back to the last application window, if it still exists.
pub fn restore() {
    let raw = LAST_APP_WINDOW.load(Ordering::Relaxed);
    if raw == 0 {
        return;
    }
    let hwnd = HWND(raw as *mut core::ffi::c_void);
    unsafe {
        if IsWindow(Some(hwnd)).as_bool() {
            let _ = SetForegroundWindow(hwnd);
        }
    }
}
