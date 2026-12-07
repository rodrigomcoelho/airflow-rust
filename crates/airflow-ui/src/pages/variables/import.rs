//! The Variables import dialog.
//!
//! Ports `pages/Variables/ImportVariablesButton.tsx` and `ImportVariablesForm.tsx` of Apache
//! Airflow 3.4.0: one JSON file, three conflict resolutions (`fail`/`overwrite`/`skip`), and the
//! same `BulkBody` create action the reference posts to `PATCH /api/v2/variables`.
//!
//! Airflow 3.4.0 has no export action on this page (upstream `pages/Variables` only imports), so
//! the unit ports the import half only.

use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{ApiError, Button, ButtonVariant, Dialog, ErrorAlert, ToastKind};
use dioxus::prelude::*;

use crate::data::error::QueryError;
use crate::data::hooks::{MutationOptions, use_mutation};
use crate::data::operations::VARIABLE_LIST;
use crate::data::server_fns::{
    self, BulkOnExistence, VariableBody, VariableBulkAction, VariableBulkBody, VariableBulkResponse,
};
use crate::shell::use_shell;

use super::icons::{fi_upload_cloud, lu_file_up};
use super::toast::use_toaster_or_default;

/// The add-import action and its dialog.
#[component]
pub(crate) fn ImportVariablesButton(disabled: bool) -> Element {
    let shell = use_shell();
    let label = shell.t("admin", "variables.import.title");
    let mut open = use_signal(|| false);
    let mut open_signal = open;
    rsx! {
        Button {
            variant: ButtonVariant::Outline,
            disabled,
            onclick: move |_| open.set(true),
            {fi_upload_cloud(14)}
            "{label}"
        }
        Dialog {
            open: open(),
            on_open_change: move |next| open.set(next),
            title: label.clone(),
            ImportVariablesForm { on_done: move |_| open_signal.set(false) }
        }
    }
}

/// `actionIfExistsOptions` (`ImportVariablesForm.tsx:55-77`).
const CONFLICT_OPTIONS: [(&str, &str); 3] = [
    ("fail", "variables.import.options.fail"),
    ("overwrite", "variables.import.options.overwrite"),
    ("skip", "variables.import.options.skip"),
];

fn on_existence(value: &str) -> BulkOnExistence {
    match value {
        "overwrite" => BulkOnExistence::Overwrite,
        "skip" => BulkOnExistence::Skip,
        _ => BulkOnExistence::Fail,
    }
}

/// The dialog body and the bulk import mutation (`ImportVariablesForm.tsx:79-221`).
#[component]
fn ImportVariablesForm(on_done: EventHandler<()>) -> Element {
    let shell = use_shell();
    let toaster = use_toaster_or_default();
    let mut conflict = use_signal(|| "fail".to_string());
    let mut file_name = use_signal(String::new);
    let mut file_size = use_signal(|| 0u64);
    let mut is_parsing = use_signal(|| false);
    let mut content = use_signal(|| None::<serde_json::Map<String, serde_json::Value>>);
    let mut error = use_signal(|| None::<String>);

    let parse_error = shell.t("admin", "variables.import.errorParsingJsonFile");
    let on_file = move |event: FormEvent| {
        let Some(file) = event.files().into_iter().next() else {
            return;
        };
        error.set(None);
        content.set(None);
        file_name.set(file.name());
        file_size.set(file.size());
        is_parsing.set(true);
        let mut is_parsing = is_parsing;
        let mut content = content;
        let mut error = error;
        let parse_error = parse_error.clone();
        spawn(async move {
            let parsed = file.read_string().await.ok().and_then(|text| {
                serde_json::from_str::<serde_json::Value>(&text)
                    .ok()
                    .and_then(|value| value.as_object().cloned())
            });
            match parsed {
                Some(map) => content.set(Some(map)),
                None => error.set(Some(parse_error)),
            }
            is_parsing.set(false);
        });
    };

    let resource_name = shell.t("admin", "variables.variable_other");
    let success_title = shell.t_args(
        "common",
        "toaster.import.success.title",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let resource_for_description = resource_name.clone();
    let bulk = use_mutation(
        move |body: VariableBulkBody| async move {
            server_fns::bulk_variables(body)
                .await
                .map_err(QueryError::from_server_fn)
        },
        MutationOptions {
            invalidate: vec![VARIABLE_LIST],
            on_success: Some(EventHandler::new(move |response: VariableBulkResponse| {
                let Some(result) = response.create else {
                    return;
                };
                if let Some(first) = result.errors.first() {
                    error.set(Some(first.error.clone()));
                } else if !result.success.is_empty() {
                    let description = shell.t_args(
                        "common",
                        "toaster.import.success.description",
                        &TranslateArgs::new()
                            .count(result.success.len() as f64)
                            .var("resourceName", &resource_for_description)
                            .var("keys", &result.success.join(", ")),
                    );
                    toaster.push(ToastKind::Success, success_title.clone(), description);
                    on_done.call(());
                }
            })),
            on_error: Some(EventHandler::new(move |failure: QueryError| {
                error.set(Some(failure.message));
            })),
        },
    );
    let pending = bulk.is_pending();
    let has_content = content().is_some();
    let selected = conflict();
    let selected_for_import = selected.clone();
    let import = move |_| {
        let Some(map) = content() else {
            return;
        };
        error.set(None);
        let entities = map
            .into_iter()
            .map(|(key, value)| VariableBody {
                key,
                value,
                description: None,
                team_name: None,
            })
            .collect();
        bulk.mutate().call(VariableBulkBody {
            actions: vec![VariableBulkAction::Create {
                action_on_existence: on_existence(&selected_for_import),
                entities,
            }],
        });
    };

    let upload_label = shell.t("admin", "variables.import.upload");
    let upload_placeholder = shell.t("admin", "variables.import.uploadPlaceholder");
    let parsing = shell.t("admin", "variables.import.parsingFile");
    let conflict_label = shell.t("admin", "variables.import.conflictResolution");
    let import_label = shell.t("admin", "variables.import.button");
    let options: Vec<(&str, String, String)> = CONFLICT_OPTIONS
        .iter()
        .map(|(value, key)| {
            (
                *value,
                shell.t("admin", &format!("{key}.title")),
                shell.t("admin", &format!("{key}.description")),
            )
        })
        .collect();
    let size = file_size();
    rsx! {
        div { class: "variables-upload",
            label { class: "variables-field-label", r#for: "variables-import-file", "{upload_label}" }
            input {
                id: "variables-import-file",
                class: "variables-file-input",
                r#type: "file",
                accept: "application/json",
                required: true,
                onchange: on_file,
            }
            label {
                class: "airflow-button airflow-button--outline airflow-button--sm variables-file-trigger",
                r#for: "variables-import-file",
                {lu_file_up(14)}
                "{upload_placeholder}"
            }
            if !file_name().is_empty() {
                div { class: "variables-file-item",
                    span { class: "variables-file-name", "{file_name()}" }
                    span { class: "variables-file-size", "{size} B" }
                    button {
                        r#type: "button",
                        class: "variables-file-remove",
                        aria_label: "Remove",
                        onclick: move |_| {
                            error.set(None);
                            content.set(None);
                            file_name.set(String::new());
                            file_size.set(0);
                        },
                        "×"
                    }
                }
            }
            if is_parsing() {
                div { class: "variables-parsing", "{parsing}" }
            }
        }
        fieldset { class: "variables-conflict",
            legend { class: "variables-field-label", "{conflict_label}" }
            div { class: "variables-conflict-options", role: "radiogroup",
                for (value, title, description) in options {
                    button {
                        r#type: "button",
                        role: "radio",
                        class: if value == selected { "variables-radio-card variables-radio-card--selected" } else { "variables-radio-card" },
                        aria_checked: value == selected,
                        onclick: move |_| conflict.set(value.to_string()),
                        span { class: "variables-radio-title", "{title}" }
                        span { class: "variables-radio-description", "{description}" }
                    }
                }
            }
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
        div { class: "variables-form-footer",
            span { class: "variables-form-spacer" }
            Button {
                disabled: !has_content || pending,
                onclick: import,
                {fi_upload_cloud(14)}
                "{import_label}"
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conflict_values_map_to_the_reference_actions() {
        assert_eq!(on_existence("fail"), BulkOnExistence::Fail);
        assert_eq!(on_existence("overwrite"), BulkOnExistence::Overwrite);
        assert_eq!(on_existence("skip"), BulkOnExistence::Skip);
        assert_eq!(on_existence("anything-else"), BulkOnExistence::Fail);
    }

    #[test]
    fn the_radio_cards_use_the_admin_keys() {
        assert_eq!(CONFLICT_OPTIONS[0].1, "variables.import.options.fail");
        assert_eq!(CONFLICT_OPTIONS[1].1, "variables.import.options.overwrite");
        assert_eq!(CONFLICT_OPTIONS[2].1, "variables.import.options.skip");
    }
}
