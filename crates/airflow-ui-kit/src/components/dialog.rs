//! Chakra-style modal dialog and confirmation modal.

use dioxus::prelude::*;
#[cfg(target_arch = "wasm32")]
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
}

impl DialogSize {
    /// The CSS modifier segment.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sm => "sm",
            Self::Md => "md",
            Self::Lg => "lg",
            Self::Xl => "xl",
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
/// The primitive mounts its content in a hydration effect, so SSR renders no
/// dialog markup even while `open` is true. [`DialogPreview`] exists for static
/// screenshots.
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
    // The primitive mounts in a hydration effect, so SSR renders no dialog markup anyway. Its
    // `FOCUS_TRAP_JS` asset is only rewritten by `dx` in the wasm client; in the native server
    // binary it still carries the dx placeholder, so mounting `DialogRoot` on the server would
    // emit a broken `<script src="/assets/This should be replaced...">` into the SSR head.
    #[cfg(not(target_arch = "wasm32"))]
    {
        let _ = (
            on_open_change,
            close_label,
            title,
            children,
            footer,
            size,
            hide_close,
            attributes,
        );
        return rsx! {};
    }
    #[cfg(target_arch = "wasm32")]
    {
        let client_size = size.as_str();
        let title = title.clone();
        // The server renders no dialog markup; keep the first client render empty too, then mount
        // the primitive after hydration so both VDOM shapes match.
        let mut mounted = use_signal(|| false);
        use_effect(move || {
            if !mounted() {
                mounted.set(true);
            }
        });
        // `DialogContent` calls `window.createFocusTrap` from an effect as soon as it mounts, while
        // the primitive loads it via `document::Script`; wait for the script before mounting the
        // content so the first effect cannot race the asset request.
        let mut trap_ready = use_signal(|| false);
        use_effect(move || {
            if !mounted() || trap_ready() {
                return;
            }
            spawn(async move {
                let mut eval = dioxus::document::eval(
                    r#"const started = performance.now();
                    while (!window.createFocusTrap && performance.now() - started < 2000) {
                        await new Promise((resolve) => setTimeout(resolve, 10));
                    }
                    dioxus.send(true);"#,
                );
                let _ = eval.recv::<bool>().await;
                trap_ready.set(true);
            });
        });
        if !mounted() {
            return rsx! {};
        }
        rsx! {
            DialogRoot {
                open: true,
                on_open_change: move |value| {
                    if let Some(handler) = on_open_change {
                        handler.call(value);
                    }
                },
                class: "airflow-dialog-overlay",
                if trap_ready() {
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
