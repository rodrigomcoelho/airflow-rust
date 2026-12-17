//! Delete dialogs for the Variables page.
//!
//! Ports `pages/Variables/ManageVariable/DeleteVariableButton.tsx` and
//! `pages/Variables/DeleteVariablesButton.tsx` of Apache Airflow 3.4.0, including the bulk
//! response handling from `queries/useBulkDeleteVariables.ts`.

use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{
    ApiError, Button, ButtonSize, ButtonVariant, Dialog, ErrorAlert, Palette, ToastKind,
};
use dioxus::prelude::*;

use crate::data::error::QueryError;
use crate::data::hooks::{MutationOptions, use_mutation};
use crate::data::operations::VARIABLE_LIST;
use crate::data::server_fns::{self, VariableBulkAction, VariableBulkBody, VariableBulkResponse};
use crate::shell::{use_shell, use_toaster};

use super::icons::fi_trash;

/// The per-row delete action and its confirmation.
#[component]
pub(crate) fn DeleteVariableButton(delete_key: String, disabled: bool) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let label = shell.t("admin", "variables.delete.title");
    let mut open = use_signal(|| false);
    let mut open_signal = open;
    let resource_name = shell.t("admin", "variables.variable_one");
    let delete_title = shell.t_args(
        "common",
        "toaster.delete.success.title",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let delete_description = shell.t_args(
        "common",
        "toaster.delete.success.description",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let delete_error = shell.t_args(
        "common",
        "toaster.delete.error",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let key = delete_key.clone();
    let delete = use_mutation(
        move |()| {
            let key = key.clone();
            async move {
                server_fns::delete_variable(key)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![VARIABLE_LIST],
            on_success: Some(EventHandler::new(move |()| {
                toaster.push(
                    ToastKind::Success,
                    delete_title.clone(),
                    delete_description.clone(),
                );
                open_signal.set(false);
            })),
            on_error: Some(EventHandler::new(move |error: QueryError| {
                if error.status != Some(403) {
                    toaster.push(
                        ToastKind::Error,
                        delete_error.clone(),
                        error.message.clone(),
                    );
                }
            })),
        },
    );
    let pending = delete.is_pending();
    let modal_title = shell.t_args(
        "admin",
        "variables.delete.deleteVariable",
        &TranslateArgs::new().count(1.0),
    );
    let first = shell.t_args(
        "admin",
        "variables.delete.firstConfirmMessage",
        &TranslateArgs::new().count(1.0),
    );
    let second = shell.t("admin", "deleteActions.modal.secondConfirmMessage");
    let third = shell.t("admin", "deleteActions.modal.thirdConfirmMessage");
    let confirm = shell.t("admin", "deleteActions.modal.confirmButton");
    let cancel = shell.t("common", "modal.cancel");
    let key_for_code = delete_key.clone();
    rsx! {
        Button {
            size: ButtonSize::Sm,
            variant: ButtonVariant::Ghost,
            palette: Palette::Danger,
            class: "airflow-icon-button",
            disabled,
            "aria-label": label.clone(),
            title: label.clone(),
            onclick: move |_| open.set(true),
            {fi_trash(14)}
        }
        Dialog {
            open: open(),
            on_open_change: move |next| open.set(next),
            title: modal_title,
            "data-testid": "delete-dialog",
            footer: rsx! {
                Button {
                    palette: Palette::Danger,
                    disabled: pending,
                    "data-testid": "delete-confirm-button",
                    onclick: move |_| delete.mutate().call(()),
                    {fi_trash(14)}
                    strong { "{confirm}" }
                }
                Button {
                    variant: ButtonVariant::Outline,
                    disabled: pending,
                    onclick: move |_| open.set(false),
                    "{cancel}"
                }
            },
            p { class: "variables-delete-message",
                "{first}"
                br {}
                code { class: "variables-delete-code", "{key_for_code}" }
                br {}
                "{second}"
                strong { "{third}" }
            }
        }
    }
}

/// The selection bar's danger action and the bulk-delete confirmation.
#[component]
pub(crate) fn BulkDeleteVariablesButton(
    keys: Vec<String>,
    clear_selections: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let mut error = use_signal(|| None::<String>);
    let label = shell.t("admin", "deleteActions.button");
    let resource_name = shell.t("admin", "variables.variable_other");
    let success_title = shell.t_args(
        "common",
        "toaster.bulkDelete.success.title",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let keys_for_success = keys.join(", ");
    let count = keys.len();
    let resource_for_description = resource_name.clone();
    let success_description = shell.t_args(
        "common",
        "toaster.bulkDelete.success.description",
        &TranslateArgs::new()
            .count(count as f64)
            .var("resourceName", &resource_for_description)
            .var("keys", &keys_for_success),
    );

    let delete_keys = keys.clone();
    let bulk = use_mutation(
        move |()| {
            let keys = delete_keys.clone();
            async move {
                server_fns::bulk_variables(VariableBulkBody {
                    actions: vec![VariableBulkAction::Delete {
                        action_on_non_existence: server_fns::BulkOnNonExistence::Fail,
                        entities: keys,
                    }],
                })
                .await
                .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![VARIABLE_LIST],
            on_success: Some(EventHandler::new(move |response: VariableBulkResponse| {
                let Some(result) = response.delete else {
                    return;
                };
                if let Some(first) = result.errors.first() {
                    error.set(Some(first.error.clone()));
                } else if !result.success.is_empty() {
                    toaster.push(
                        ToastKind::Success,
                        success_title.clone(),
                        success_description.clone(),
                    );
                    clear_selections.call(());
                    open.set(false);
                }
            })),
            on_error: Some(EventHandler::new(move |failure: QueryError| {
                error.set(Some(failure.message));
            })),
        },
    );
    let pending = bulk.is_pending();
    let modal_title = shell.t_args(
        "admin",
        "variables.delete.deleteVariable",
        &TranslateArgs::new().count(count as f64),
    );
    let first = shell.t_args(
        "admin",
        "variables.delete.firstConfirmMessage",
        &TranslateArgs::new().count(count as f64),
    );
    let second = shell.t("admin", "deleteActions.modal.secondConfirmMessage");
    let third = shell.t("admin", "deleteActions.modal.thirdConfirmMessage");
    let confirm = shell.t("admin", "deleteActions.modal.confirmButton");
    let cancel = shell.t("common", "modal.cancel");
    let keys_for_code = keys.join(", ");
    let reset_error = move |_| error.set(None);
    rsx! {
        Button {
            palette: Palette::Danger,
            variant: ButtonVariant::Outline,
            onclick: move |_| open.set(true),
            {fi_trash(14)}
            "{label}"
        }
        Dialog {
            open: open(),
            on_open_change: move |next: bool| {
                if !next {
                    error.set(None);
                }
                open.set(next);
            },
            title: modal_title,
            "data-testid": "delete-dialog",
            footer: rsx! {
                Button {
                    palette: Palette::Danger,
                    disabled: pending,
                    "data-testid": "delete-confirm-button",
                    onclick: move |_| {
                        error.set(None);
                        bulk.mutate().call(());
                    },
                    {fi_trash(14)}
                    strong { "{confirm}" }
                }
                Button {
                    variant: ButtonVariant::Outline,
                    disabled: pending,
                    onclick: reset_error,
                    "{cancel}"
                }
            },
            p { class: "variables-delete-message",
                "{first}"
                br {}
                code { class: "variables-delete-code", "{keys_for_code}" }
                br {}
                "{second}"
                strong { "{third}" }
            }
            if let Some(message) = error() {
                ErrorAlert {
                    error: ApiError {
                        status: 0,
                        message,
                        detail: None,
                    },
                }
            }
        }
    }
}
