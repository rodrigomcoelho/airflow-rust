//! The Variables page toast queue.
//!
//! The shell does not own a global toaster yet (FND-05 leaves the queue to the consumer), so the
//! page provides its own, exactly like the Pools page. Success toasts close the dialog the same
//! way `useAddVariable`/`useEditVariable`/`useDeleteVariable` do upstream.

use airflow_ui_kit::{Toast, ToastKind, Toaster};
use dioxus::prelude::*;

#[derive(Clone, Copy)]
pub(crate) struct VariablesToaster {
    toasts: Signal<Vec<Toast>>,
    next_id: Signal<u64>,
}

impl VariablesToaster {
    pub(crate) fn new() -> Self {
        Self {
            toasts: Signal::new(Vec::new()),
            next_id: Signal::new(1),
        }
    }

    pub(crate) fn push(&self, kind: ToastKind, title: String, description: String) {
        let id = *self.next_id.peek();
        let mut next_id = self.next_id;
        next_id.set(id + 1);
        let mut toasts = self.toasts;
        toasts
            .write()
            .push(Toast::new(id, kind, title).description(description));
        spawn(async move {
            dismiss_after().await;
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

#[cfg(all(feature = "web", target_arch = "wasm32"))]
async fn dismiss_after() {
    gloo_timers::future::TimeoutFuture::new(5_000).await;
}

#[cfg(not(all(feature = "web", target_arch = "wasm32")))]
async fn dismiss_after() {
    std::future::pending::<()>().await;
}

/// Provides the page toast queue and renders the viewport.
#[component]
pub(crate) fn VariablesToasterProvider(children: Element) -> Element {
    let toaster = use_context_provider(VariablesToaster::new);
    let toasts = toaster.toasts();
    let close = move |id: u64| toaster.close(id);
    rsx! {
        {children}
        Toaster { toasts, on_close: close }
    }
}

pub(crate) fn use_toaster_or_default() -> VariablesToaster {
    try_consume_context::<VariablesToaster>().unwrap_or_else(VariablesToaster::new)
}
