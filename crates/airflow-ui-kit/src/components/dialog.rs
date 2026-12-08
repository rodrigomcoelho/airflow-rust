//! Chakra-style modal dialog and confirmation modal.

use dioxus::prelude::*;
use dioxus_primitives::dialog::{DialogContent, DialogRoot, DialogTitle};

use crate::components::button::{Button, ButtonVariant};
use crate::icons_gen::chakra_close;

/// Chakra dialog sizes. Airflow overrides the default to `Xl`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DialogSize {
    /// max-width 384 px.
    Sm,
    /// max-width 448 px.
    Md,
    /// max-width 512 px.
    Lg,
    /// max-width 896 px; Airflow's default.
    #[default]
    Xl,
    /// Chakra's `cover`: the full viewport, no radius or margin.
    Cover,
}

impl DialogSize {
    /// The CSS modifier segment.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sm => "sm",
            Self::Md => "md",
            Self::Lg => "lg",
            Self::Xl => "xl",
            Self::Cover => "cover",
        }
    }
}

/// A controlled Chakra-style dialog.
///
/// Behavior (focus trap, Escape, outside dismiss, `role="dialog"` +
/// `aria-labelledby`) comes from `dioxus-primitives`; this wrapper supplies the
/// Airflow recipe: top placement with a 64 px margin, an inset positioner
/// gutter, `bg` (not `bg.panel`) content, a tinted brand header, a static close
/// trigger, body padding 16, and a bordered footer only when actions exist.
///
/// The primitive only mounts its content after hydration, so SSR renders
/// nothing while `open` is false — which is also when a dialog has no business
/// in the first paint. [`DialogPreview`] exists for static screenshots.
///
/// Source: `theme.ts` dialog slot recipe overrides and
/// `airflow-core/src/airflow/ui/src/system-components/Modal/Modal.tsx`.
#[component]
pub fn Dialog(
    #[props(default)] open: bool,
    #[props(default)] on_open_change: Option<EventHandler<bool>>,
    #[props(default = "Close".to_string())] close_label: String,
    #[props(default)] title: Option<String>,
    #[props(default)] children: Element,
    #[props(default)] footer: Option<Element>,
    #[props(default)] size: DialogSize,
    #[props(default)] hide_close: bool,
    #[props(extends = GlobalAttributes)] attributes: Vec<Attribute>,
) -> Element {
    if !open {
        return rsx! {};
    }
    let client_size = size.as_str();
    let title = title.clone();
    rsx! {
        DialogRoot {
            open: true,
            on_open_change: move |value| {
                if let Some(handler) = on_open_change {
                    handler.call(value);
                }
            },
            class: "airflow-dialog-overlay",
            DialogContent {
                class: format!("airflow-dialog airflow-dialog--{client_size}"),
                attributes: attributes,
                if title.is_some() || !hide_close {
                    div {
                        class: if hide_close {
                            "airflow-dialog-header airflow-dialog-header--no-close"
                        } else {
                            "airflow-dialog-header"
                        },
                        if let Some(title) = &title {
                            DialogTitle { class: "airflow-dialog-title", "{title}" }
                        }
                        if !hide_close {
                            button {
                                r#type: "button",
                                class: "airflow-dialog-close",
                                aria_label: close_label,
                                onclick: move |_| {
                                    if let Some(handler) = on_open_change {
                                        handler.call(false);
                                    }
                                },
                                {chakra_close(None)}
                            }
                        }
                    }
                }
                div { class: "airflow-dialog-body", {children} }
                if let Some(footer) = footer {
                    div { class: "airflow-dialog-footer", {footer} }
                }
            }
        }
    }
}

/// A static, non-interactive copy of the [`Dialog`] markup for the gallery and
/// future screenshot fixtures.
///
/// It shares every class with `Dialog`, but it has no focus trap or dismissal;
/// do not use it in the application. The primitives dialog mounts its content
/// in an effect, which SSR never runs, so a static page needs this surface to
/// screenshot the recipe.
#[component]
pub fn DialogPreview(
    #[props(default)] open: bool,
    #[props(default = "Close".to_string())] close_label: String,
    #[props(default)] title: Option<String>,
    #[props(default)] children: Element,
    #[props(default)] footer: Option<Element>,
    #[props(default)] size: DialogSize,
    #[props(default)] hide_close: bool,
    #[props(extends = GlobalAttributes)] attributes: Vec<Attribute>,
) -> Element {
    if !open {
        return rsx! {};
    }
    let size = size.as_str();
    rsx! {
        div { class: "airflow-dialog-overlay", "data-state": "open",
            div {
                class: format!("airflow-dialog airflow-dialog--{size}"),
                role: "dialog",
                aria_modal: "true",
                ..attributes,
                if title.is_some() || !hide_close {
                    div {
                        class: if hide_close {
                            "airflow-dialog-header airflow-dialog-header--no-close"
                        } else {
                            "airflow-dialog-header"
                        },
                        if let Some(title) = &title {
                            h2 { class: "airflow-dialog-title", "{title}" }
                        }
                        if !hide_close {
                            button {
                                r#type: "button",
                                class: "airflow-dialog-close",
                                aria_label: close_label,
                                {chakra_close(None)}
                            }
                        }
                    }
                }
                div { class: "airflow-dialog-body", {children} }
                if let Some(footer) = footer {
                    div { class: "airflow-dialog-footer", {footer} }
                }
            }
        }
    }
}

/// A [`Dialog`] with a cancel/confirm footer.
///
/// The confirm action runs `on_confirm` and then closes, which is the intended
/// upstream behavior: `ConfirmationModal`'s callers treat `onOpenChange` as the
/// close signal regardless of the details object it receives.
///
/// Source: `airflow-core/src/airflow/ui/src/components/ConfirmationModal.tsx`.
#[component]
pub fn ConfirmationModal(
    #[props(default)] open: bool,
    header: String,
    #[props(default)] on_open_change: Option<EventHandler<bool>>,
    #[props(default)] on_confirm: Option<EventHandler<()>>,
    #[props(default = "Confirm".to_string())] confirm_label: String,
    #[props(default = "Cancel".to_string())] cancel_label: String,
    #[props(default)] children: Element,
) -> Element {
    let cancel = move |_| {
        if let Some(handler) = on_open_change {
            handler.call(false);
        }
    };
    rsx! {
        Dialog {
            open,
            on_open_change,
            title: header,
            "data-testid": "confirmation-modal",
            footer: rsx! {
                Button {
                    "data-testid": "confirmation-confirm-button",
                    onclick: move |_| {
                        if let Some(handler) = on_confirm {
                            handler.call(());
                        }
                        if let Some(handler) = on_open_change {
                            handler.call(false);
                        }
                    },
                    {confirm_label}
                }
                Button {
                    "data-testid": "confirmation-cancel-button",
                    variant: ButtonVariant::Outline,
                    onclick: cancel,
                    {cancel_label}
                }
            },
            {children}
        }
    }
}
