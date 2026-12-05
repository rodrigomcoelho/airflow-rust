//! Modal shell for create/edit forms.
//!
//! Upstream pages render entity forms in a Chakra modal with a cancel/save
//! footer and disable save while the form is pristine, invalid or a mutation is
//! pending (`ConnectionForm.tsx`, `PoolForm.tsx`, `VariableForm.tsx`). This
//! component packages that footer and leaves the fields to the caller.

use dioxus::prelude::*;

use crate::components::{Button, ButtonVariant, Dialog, DialogPreview};
use crate::icons_gen::fi_save;

/// A dialog with a cancel/save footer for a form.
#[component]
pub fn FormModal(
    #[props(default)] open: bool,
    title: String,
    #[props(default)] dirty: bool,
    #[props(default = true)] valid: bool,
    #[props(default)] pending: bool,
    #[props(default = "Save".to_string())] save_label: String,
    #[props(default = "Cancel".to_string())] cancel_label: String,
    #[props(default)] on_open_change: Option<EventHandler<bool>>,
    #[props(default)] on_submit: Option<EventHandler<()>>,
    children: Element,
) -> Element {
    let save_disabled = pending || !dirty || !valid;
    let close = move |_| {
        if let Some(handler) = on_open_change {
            handler.call(false);
        }
    };
    let submit = move |_| {
        if !save_disabled && let Some(handler) = on_submit {
            handler.call(());
        }
    };

    rsx! {
        Dialog {
            open,
            on_open_change,
            title,
            "data-testid": "form-modal",
            footer: rsx! {
                Button {
                    "data-testid": "form-modal-save",
                    disabled: save_disabled,
                    onclick: submit,
                    {fi_save(Some(15))}
                    "{save_label}"
                }
                Button {
                    "data-testid": "form-modal-cancel",
                    variant: ButtonVariant::Outline,
                    disabled: pending,
                    onclick: close,
                    "{cancel_label}"
                }
            },
            {children}
        }
    }
}

/// Static copy of [`FormModal`] for the gallery and screenshot fixtures.
///
/// Like [`crate::DialogPreview`], it has no focus trap or dismissal.
#[component]
pub fn FormModalPreview(
    #[props(default)] open: bool,
    title: String,
    #[props(default)] dirty: bool,
    #[props(default = true)] valid: bool,
    #[props(default)] pending: bool,
    #[props(default = "Save".to_string())] save_label: String,
    #[props(default = "Cancel".to_string())] cancel_label: String,
    children: Element,
) -> Element {
    let save_disabled = pending || !dirty || !valid;
    rsx! {
        DialogPreview {
            open,
            title,
            "data-testid": "form-modal",
            footer: rsx! {
                Button {
                    "data-testid": "form-modal-save",
                    disabled: save_disabled,
                    {fi_save(Some(15))}
                    "{save_label}"
                }
                Button {
                    "data-testid": "form-modal-cancel",
                    variant: ButtonVariant::Outline,
                    disabled: pending,
                    "{cancel_label}"
                }
            },
            {children}
        }
    }
}
