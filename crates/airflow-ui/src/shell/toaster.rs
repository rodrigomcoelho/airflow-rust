//! The shell-owned global toast queue.
//!
//! Ports the singleton `createToaster` in `system-components/Toaster/createToaster.ts`
//! (bottom-end placement, five-second default duration, closable, `pauseOnPageIdle`). The app
//! root provides the queue and renders one viewport below the router, so a toast survives route
//! changes.

use airflow_ui_kit::{Toast, ToastKind, Toaster};
use dioxus::prelude::*;

use crate::data::QueryClient;
use crate::shell::context::ShellContext;

/// Chakra's default toast duration (`createToaster`).
#[cfg(any(test, all(feature = "web", target_arch = "wasm32")))]
const TOAST_DURATION_MS: u32 = 5_000;
/// The slice the dismiss timer advances by so page idle can pause it without losing time.
#[cfg(all(feature = "web", target_arch = "wasm32"))]
const DISMISS_TICK_MS: u32 = 50;

/// The global queue pages push to through [`use_toaster`].
#[derive(Clone, Copy)]
pub(crate) struct ShellToaster {
    toasts: Signal<Vec<Toast>>,
    next_id: Signal<u64>,
    /// `pauseOnPageIdle`: `document.visibilityState === "hidden"` pauses every dismiss timer.
    #[cfg_attr(not(all(feature = "web", target_arch = "wasm32")), allow(dead_code))]
    paused: Signal<bool>,
}

impl ShellToaster {
    pub(crate) fn new() -> Self {
        Self {
            toasts: Signal::new(Vec::new()),
            next_id: Signal::new(1),
            paused: Signal::new(false),
        }
    }

    /// Pushes a toast and returns its queue id. An empty description renders no description line,
    /// like React's `Boolean(toast.description)` guard.
    pub(crate) fn push(
        &self,
        kind: ToastKind,
        title: impl Into<String>,
        description: impl Into<String>,
    ) -> u64 {
        let id = *self.next_id.peek();
        let mut next_id = self.next_id;
        next_id.set(id + 1);
        let description = description.into();
        let mut toast = Toast::new(id, kind, title);
        if !description.is_empty() {
            toast = toast.description(description);
        }
        let mut toasts = self.toasts;
        toasts.write().push(toast);
        #[cfg(all(feature = "web", target_arch = "wasm32"))]
        {
            let paused = self.paused;
            spawn(async move {
                let mut timer = DismissTimer::new();
                let mut toasts = toasts;
                loop {
                    gloo_timers::future::TimeoutFuture::new(DISMISS_TICK_MS).await;
                    if timer.tick(DISMISS_TICK_MS, *paused.peek()) {
                        break;
                    }
                }
                toasts.write().retain(|toast| toast.id != id);
            });
        }
        id
    }

    /// Whether the toast with this id is still in the queue (`toaster.isActive`).
    pub(crate) fn is_active(&self, id: u64) -> bool {
        self.toasts.peek().iter().any(|toast| toast.id == id)
    }

    /// Pauses or resumes every dismiss timer (`pauseOnPageIdle`).
    #[cfg_attr(not(all(feature = "web", target_arch = "wasm32")), allow(dead_code))]
    pub(crate) fn set_paused(&self, paused: bool) {
        if *self.paused.peek() == paused {
            return;
        }
        let mut current = self.paused;
        current.set(paused);
    }

    fn toasts(&self) -> Vec<Toast> {
        self.toasts.read().clone()
    }

    fn close(&self, id: u64) {
        let mut toasts = self.toasts;
        toasts.write().retain(|toast| toast.id != id);
    }
}

/// Remaining time of one toast. Hidden-page ticks do not decrement it, mirroring Zag's
/// `PAUSE_ALL` / `RESUME_ALL` on `visibilitychange`.
#[cfg(any(test, all(feature = "web", target_arch = "wasm32")))]
struct DismissTimer {
    remaining_ms: u32,
}

#[cfg(any(test, all(feature = "web", target_arch = "wasm32")))]
impl DismissTimer {
    const fn new() -> Self {
        Self {
            remaining_ms: TOAST_DURATION_MS,
        }
    }

    /// Advances one tick; returns whether the toast should be dismissed.
    fn tick(&mut self, elapsed_ms: u32, page_idle: bool) -> bool {
        if !page_idle {
            self.remaining_ms = self.remaining_ms.saturating_sub(elapsed_ms);
        }
        self.remaining_ms == 0
    }
}

/// The single viewport under the router; it reads the queue so pushes do not re-render pages.
#[component]
pub(crate) fn ShellToasterViewport() -> Element {
    let toaster = use_toaster();
    let client = try_consume_context::<QueryClient>();
    let shell = try_consume_context::<ShellContext>();
    let mut forbidden_toast = use_signal(|| Option::<u64>::None);

    // The MutationCache 403 handler: one active error toast named by `errors.forbidden.*`. The
    // notice is drained on the render that observes it so SSR fixtures and the browser share the
    // same path; the shell owns the dismiss timer.
    if let Some(client) = client.as_ref()
        && client.forbidden_notice().is_some()
    {
        client.clear_forbidden_notice();
        let active = (*forbidden_toast.peek()).is_some_and(|id| toaster.is_active(id));
        if !active {
            let (title, description) = match shell {
                Some(shell) => (
                    shell.t("common", "errors.forbidden.title"),
                    shell.t("common", "errors.forbidden.description"),
                ),
                None => (
                    "Access Denied".to_string(),
                    "You do not have permission to perform this action.".to_string(),
                ),
            };
            let id = toaster.push(ToastKind::Error, title, description);
            forbidden_toast.set(Some(id));
        }
    }

    // The viewport sits outside the router and lives for the app's lifetime, so one eval
    // listener covers every route without needing to be torn down.
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    use_future(move || async move {
        let mut listener = watch_page_visibility();
        while let Ok(hidden) = listener.recv::<bool>().await {
            toaster.set_paused(hidden);
        }
    });

    let toasts = toaster.toasts();
    let close = move |id: u64| toaster.close(id);
    rsx! {
        Toaster { toasts, on_close: close }
    }
}

/// `trackDocumentVisibility` in Zag's toast machine: pause all toasts while the tab is hidden,
/// resume them when it is visible again.
#[cfg(all(feature = "web", target_arch = "wasm32"))]
fn watch_page_visibility() -> dioxus::document::Eval {
    dioxus::document::eval(
        "const send = () => dioxus.send(document.visibilityState === 'hidden');\
         document.addEventListener('visibilitychange', send);\
         send();",
    )
}

/// The shell's toaster hook; isolated fixtures without the app root fall back to a private queue.
pub(crate) fn use_toaster() -> ShellToaster {
    try_consume_context().unwrap_or_else(|| use_context_provider(ShellToaster::new))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hidden_page_time_does_not_expire_the_toast() {
        let mut timer = DismissTimer::new();
        assert!(!timer.tick(4_900, false));
        assert!(!timer.tick(10_000, true));
        assert!(!timer.tick(99, false));
        assert!(timer.tick(1, false));
    }
}
