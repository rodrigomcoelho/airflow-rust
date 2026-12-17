//! The shell-owned global toast queue.
//!
//! Ports the singleton `createToaster` in `system-components/Toaster/createToaster.ts`
//! (bottom-end placement, five-second default duration, closable). The app root provides the
//! queue and renders one viewport below the router, so a toast survives route changes.

use airflow_ui_kit::{Toast, ToastKind, Toaster};
use dioxus::prelude::*;

/// The global queue pages push to through [`use_toaster`].
#[derive(Clone, Copy)]
pub(crate) struct ShellToaster {
    toasts: Signal<Vec<Toast>>,
    next_id: Signal<u64>,
}

impl ShellToaster {
    pub(crate) fn new() -> Self {
        Self {
            toasts: Signal::new(Vec::new()),
            next_id: Signal::new(1),
        }
    }

    pub(crate) fn push(
        &self,
        kind: ToastKind,
        title: impl Into<String>,
        description: impl Into<String>,
    ) {
        let id = *self.next_id.peek();
        let mut next_id = self.next_id;
        next_id.set(id + 1);
        let mut toasts = self.toasts;
        toasts
            .write()
            .push(Toast::new(id, kind, title).description(description));
        // shortcut: the timer runs while the tab is hidden; pause it on visibilitychange when
        // toasts must survive tab switches like Chakra's pauseOnPageIdle.
        #[cfg(all(feature = "web", target_arch = "wasm32"))]
        spawn(async move {
            gloo_timers::future::TimeoutFuture::new(5_000).await;
            toasts.write().retain(|toast| toast.id != id);
        });
    }

    fn toasts(&self) -> Vec<Toast> {
        self.toasts.read().clone()
    }

    fn close(&self, id: u64) {
        let mut toasts = self.toasts;
        toasts.write().retain(|toast| toast.id != id);
    }
}

/// The single viewport under the router; it reads the queue so pushes do not re-render pages.
#[component]
pub(crate) fn ShellToasterViewport() -> Element {
    let toaster = use_toaster();
    let toasts = toaster.toasts();
    let close = move |id: u64| toaster.close(id);
    rsx! {
        Toaster { toasts, on_close: close }
    }
}

/// The shell's toaster hook; isolated fixtures without the app root fall back to a private queue.
pub(crate) fn use_toaster() -> ShellToaster {
    try_consume_context().unwrap_or_else(|| use_context_provider(ShellToaster::new))
}
