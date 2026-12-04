//! Toasts: the presentational `Toaster` plus the `Toast` record.

use dioxus::prelude::*;

use crate::icons_gen::{chakra_check_circle, chakra_close, chakra_warning};

/// Chakra toast types. `Loading` swaps the icon for a spinner.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ToastKind {
    /// Informational toast; Chakra's default type.
    #[default]
    Info,
    /// Success toast (green).
    Success,
    /// Warning toast (orange).
    Warning,
    /// Error toast (red).
    Error,
    /// Loading toast with a spinner.
    Loading,
}

impl ToastKind {
    /// The `data-type` value used by the Chakra recipes.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Success => "success",
            Self::Warning => "warning",
            Self::Error => "error",
            Self::Loading => "loading",
        }
    }
}

/// One queued toast.
///
/// The queue itself belongs to the shell (FND-05); this crate only renders it,
/// so nothing here runs a timer. Auto-dismiss and pause-on-idle are the shell's
/// job when it wires the Chakra `createToaster` behavior.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Toast {
    /// Stable queue id, passed back to `on_close`.
    pub id: u64,
    /// Visual type.
    pub kind: ToastKind,
    /// Bold first line.
    pub title: Option<String>,
    /// Muted second line.
    pub description: Option<String>,
    /// Whether the close trigger is rendered.
    pub closable: bool,
}

impl Toast {
    /// A closable toast with a title.
    pub fn new(id: u64, kind: ToastKind, title: impl Into<String>) -> Self {
        Self {
            id,
            kind,
            title: Some(title.into()),
            description: None,
            closable: true,
        }
    }

    /// Adds a description line.
    #[must_use]
    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// Hides the close trigger.
    #[must_use]
    pub fn not_closable(mut self) -> Self {
        self.closable = false;
        self
    }
}

/// The toast viewport, bottom-end, matching Airflow's `createToaster` placement.
///
/// Source: `airflow-core/src/airflow/ui/src/system-components/Toaster` and the
/// Chakra UI 3.37 `toast` recipe.
#[component]
pub fn Toaster(
    #[props(default)] toasts: Vec<Toast>,
    #[props(default)] on_close: Option<EventHandler<u64>>,
) -> Element {
    rsx! {
        div {
            class: "airflow-toaster",
            role: "region",
            aria_label: "Notifications",
            aria_live: "polite",
            for toast in toasts {
                ToastItem { key: "{toast.id}", toast, on_close }
            }
        }
    }
}

#[component]
fn ToastItem(toast: Toast, on_close: Option<EventHandler<u64>>) -> Element {
    let id = toast.id;
    // Chakra's toast type map: info has no indicator; success is a check
    // circle; warning and error share the warning circle; loading is a spinner.
    let icon = match toast.kind {
        ToastKind::Info => None,
        ToastKind::Success => Some(chakra_check_circle(None)),
        ToastKind::Warning | ToastKind::Error => Some(chakra_warning(None)),
        ToastKind::Loading => Some(rsx! { span { class: "airflow-spinner", aria_hidden: "true" } }),
    };
    rsx! {
        div {
            "data-testid": "toast",
            "data-type": toast.kind.as_str(),
            class: "airflow-toast",
            role: if toast.kind == ToastKind::Error { "alert" } else { "status" },
            if let Some(icon) = icon {
                span { class: "airflow-toast-indicator", {icon} }
            }
            div { class: "airflow-toast-content",
                if let Some(title) = &toast.title {
                    div { class: "airflow-toast-title", "{title}" }
                }
                if let Some(description) = &toast.description {
                    div { class: "airflow-toast-description", "{description}" }
                }
            }
            if toast.closable {
                button {
                    r#type: "button",
                    class: "airflow-toast-close",
                    aria_label: "Close",
                    onclick: move |_| {
                        if let Some(handler) = on_close {
                            handler.call(id);
                        }
                    },
                    {chakra_close(None)}
                }
            }
        }
    }
}
