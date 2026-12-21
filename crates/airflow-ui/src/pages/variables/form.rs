//! Add/edit dialogs for the Variables page.
//!
//! Ports `pages/Variables/ManageVariable/{AddVariableButton,EditVariableButton,VariableForm}.tsx`
//! and `queries/use{Add,Edit}Variable.ts` of Apache Airflow 3.4.0. The edit dialog sends the same
//! `update_mask` as the reference: only the fields whose value differs from the opened row.

use airflow_ui_api::dto::admin::VariableResponse;
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{ApiError, Button, ButtonSize, ButtonVariant, Dialog, ErrorAlert, ToastKind};
use dioxus::prelude::*;

use crate::data::error::QueryError;
use crate::data::hooks::{MutationOptions, use_mutation};
use crate::data::operations::VARIABLE_LIST;
use crate::data::server_fns::{self, VariableBody, VariableUpdate};
use crate::shell::{use_shell, use_toaster};

use super::icons::{fi_edit, fi_save, md_add};

/// `VariableBody` of the form, before the empty-string to `undefined` conversion.
#[derive(Clone, Debug, PartialEq)]
struct FormBody {
    key: String,
    value: String,
    description: String,
    team_name: String,
}

/// `EditVariableButton.formatValue` (`EditVariableButton.tsx:36-44`).
fn format_value(value: &str) -> String {
    match serde_json::from_str::<serde_json::Value>(value) {
        Ok(parsed) => serde_json::to_string_pretty(&parsed).unwrap_or_else(|_| value.to_string()),
        Err(_) => value.to_string(),
    }
}

/// `VariableForm.getJsonParseError` (`VariableForm.tsx:38-46`), only for values that look like
/// JSON objects or arrays.
fn json_parse_error(value: &str) -> Option<String> {
    if !value.starts_with('{') && !value.starts_with('[') {
        return None;
    }
    serde_json::from_str::<serde_json::Value>(value)
        .err()
        .map(|error| error.to_string())
}

/// The per-row edit action and its dialog.
#[component]
pub(crate) fn EditVariableButton(
    variable: VariableResponse,
    disabled: bool,
    #[props(default)] multi_team: bool,
) -> Element {
    let shell = use_shell();
    let label = shell.t("admin", "variables.edit");
    let mut open = use_signal(|| false);
    let mut open_signal = open;
    rsx! {
        Button {
            size: ButtonSize::Sm,
            variant: ButtonVariant::Ghost,
            class: "airflow-icon-button",
            disabled,
            "aria-label": label.clone(),
            title: label.clone(),
            onclick: move |_| open.set(true),
            {fi_edit(14)}
        }
        Dialog {
            open: open(),
            on_open_change: move |next| open.set(next),
            title: label.clone(),
            VariableForm {
                initial: Some(variable.clone()),
                on_done: move |_| open_signal.set(false),
                multi_team,
            }
        }
    }
}

/// The add action and its dialog.
#[component]
pub(crate) fn AddVariableButton(
    disabled: bool,
    #[props(default)] multi_team: bool,
) -> Element {
    let shell = use_shell();
    let label = shell.t("admin", "variables.add");
    let mut open = use_signal(|| false);
    let mut open_signal = open;
    rsx! {
        Button {
            disabled,
            onclick: move |_| open.set(true),
            {md_add(14)}
            "{label}"
        }
        Dialog {
            open: open(),
            on_open_change: move |next| open.set(next),
            title: label.clone(),
            VariableForm {
                initial: None,
                on_done: move |_| open_signal.set(false),
                multi_team,
            }
        }
    }
}

/// The dialog body, field rules and save/reset footer (`VariableForm.tsx:48-159`).
#[component]
fn VariableForm(
    initial: Option<VariableResponse>,
    on_done: EventHandler<()>,
    #[props(default)] multi_team: bool,
) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let team_options = crate::pages::teams::use_team_options(multi_team)?;
    let initial_body = match &initial {
        Some(variable) => FormBody {
            key: variable.key.clone(),
            value: format_value(variable.value.as_deref().unwrap_or_default()),
            description: variable.description.clone().unwrap_or_default(),
            team_name: crate::pages::teams::initial_team(variable.team_name.as_deref(), multi_team),
        },
        None => FormBody {
            key: String::new(),
            value: String::new(),
            description: String::new(),
            team_name: String::new(),
        },
    };
    let is_edit = initial.is_some();

    let mut key = use_signal(|| initial_body.key.clone());
    let mut value = use_signal(|| initial_body.value.clone());
    let mut description = use_signal(|| initial_body.description.clone());
    let mut team_name = use_signal(|| initial_body.team_name.clone());
    let mut key_touched = use_signal(|| false);
    let mut value_touched = use_signal(|| false);

    let key_now = key();
    let value_now = value();
    let description_now = description();
    let team_now = team_name();
    let trimmed_key = key_now.trim();
    let key_error = if trimmed_key.is_empty() {
        Some(shell.t("admin", "variables.form.keyRequired"))
    } else if key_now.chars().count() > 250 {
        Some(shell.t("admin", "variables.form.keyMaxLength"))
    } else {
        None
    };
    let value_error = value_now
        .is_empty()
        .then(|| shell.t("admin", "variables.form.valueRequired"));
    let valid = key_error.is_none() && value_error.is_none();
    let dirty = key_now != initial_body.key
        || value_now != initial_body.value
        || description_now != initial_body.description
        || team_now != initial_body.team_name;

    let resource_name = shell.t("admin", "variables.variable_one");
    let create_title = shell.t_args(
        "common",
        "toaster.create.success.title",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let create_description = shell.t_args(
        "common",
        "toaster.create.success.description",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let update_title = shell.t_args(
        "common",
        "toaster.update.success.title",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let update_description = shell.t_args(
        "common",
        "toaster.update.success.description",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let initial_key = initial_body.key.clone();
    let initial_value = initial_body.value.clone();
    let initial_description = initial_body.description.clone();
    let initial_team = initial_body.team_name.clone();

    let add = use_mutation(
        move |body: VariableBody| async move {
            server_fns::create_variable(body)
                .await
                .map_err(QueryError::from_server_fn)
        },
        MutationOptions {
            invalidate: vec![VARIABLE_LIST],
            on_success: Some(EventHandler::new(move |_: VariableResponse| {
                toaster.push(
                    ToastKind::Success,
                    create_title.clone(),
                    create_description.clone(),
                );
                on_done.call(());
            })),
            ..Default::default()
        },
    );
    let edit = use_mutation(
        move |body: VariableUpdate| async move {
            let key = body.key.clone();
            server_fns::update_variable(key, body)
                .await
                .map_err(QueryError::from_server_fn)
        },
        MutationOptions {
            invalidate: vec![VARIABLE_LIST],
            on_success: Some(EventHandler::new(move |_: VariableResponse| {
                toaster.push(
                    ToastKind::Success,
                    update_title.clone(),
                    update_description.clone(),
                );
                on_done.call(());
            })),
            ..Default::default()
        },
    );
    let pending = if is_edit {
        edit.is_pending()
    } else {
        add.is_pending()
    };
    let error = if is_edit { edit.error() } else { add.error() };
    let save_disabled = pending || !dirty || !valid;

    let save = move |_| {
        if save_disabled {
            return;
        }
        let body = FormBody {
            key: key(),
            value: value(),
            description: description(),
            team_name: team_name(),
        };
        if is_edit {
            let update = variable_update(
                &initial_key,
                &initial_value,
                &initial_description,
                &initial_team,
                body,
            );
            edit.mutate().call(update);
        } else {
            add.mutate().call(VariableBody {
                key: body.key,
                value: serde_json::Value::String(body.value),
                description: Some(body.description).filter(|value| !value.is_empty()),
                team_name: (!body.team_name.is_empty()).then_some(body.team_name),
            });
        }
    };
    let reset = move |_| {
        key.set(initial_body.key.clone());
        value.set(initial_body.value.clone());
        description.set(initial_body.description.clone());
        team_name.set(initial_body.team_name.clone());
        key_touched.set(false);
        value_touched.set(false);
        add.reset();
        edit.reset();
    };

    let key_label = shell.t("admin", "columns.key");
    let value_label = shell.t("admin", "columns.value");
    let description_label = shell.t("admin", "columns.description");
    let reset_label = shell.t("common", "reset");
    let save_label = shell.t("admin", "formActions.save");
    let invalid_json = shell.t("admin", "variables.form.invalidJson");
    let json_error = json_parse_error(&value_now);
    rsx! {
        div { class: "variables-field",
            label { class: "variables-field-label", r#for: "variable-key",
                "{key_label}"
                span { class: "airflow-field-required", aria_hidden: "true", "*" }
            }
            input {
                id: "variable-key",
                class: "airflow-input",
                r#type: "text",
                value: key_now,
                disabled: is_edit,
                required: true,
                aria_invalid: key_touched() && key_error.is_some(),
                oninput: move |event| {
                    key_touched.set(true);
                    key.set(event.value());
                },
            }
            if let Some(error) = key_error.clone().filter(|_| key_touched()) {
                div { class: "variables-field-error", role: "alert", "{error}" }
            }
        }
        div { class: "variables-field variables-field--spaced",
            label { class: "variables-field-label", r#for: "variable-value",
                "{value_label}"
                span { class: "airflow-field-required", aria_hidden: "true", "*" }
            }
            textarea {
                id: "variable-value",
                class: "airflow-textarea",
                rows: 3,
                value: value_now,
                required: true,
                aria_invalid: value_touched() && value_error.is_some(),
                oninput: move |event| {
                    value_touched.set(true);
                    value.set(event.value());
                },
            }
            if let Some(error) = json_error {
                div { class: "variables-json-warning", role: "status",
                    "{invalid_json}: {error}"
                }
            }
            if let Some(error) = value_error.clone().filter(|_| value_touched()) {
                div { class: "variables-field-error", role: "alert", "{error}" }
            }
        }
        div { class: "variables-field variables-field--spaced",
            label { class: "variables-field-label", r#for: "variable-description",
                "{description_label}"
            }
            textarea {
                id: "variable-description",
                class: "airflow-textarea",
                rows: 2,
                value: description_now,
                oninput: move |event| description.set(event.value()),
            }
        }
        if multi_team {
            div { class: "variables-field--spaced",
                crate::pages::teams::TeamSelector {
                    value: team_now,
                    options: team_options,
                    on_change: move |value| team_name.set(value),
                }
            }
        }
        if let Some(error) = error {
            div { class: "variables-form-error",
                ErrorAlert {
                    error: ApiError {
                        status: error.status.unwrap_or(0),
                        message: error.message.clone(),
                        detail: None,
                    },
                }
            }
        }
        div { class: "variables-form-footer",
            if dirty {
                Button {
                    variant: ButtonVariant::Outline,
                    onclick: reset,
                    "{reset_label}"
                }
            }
            span { class: "variables-form-spacer" }
            Button {
                disabled: save_disabled,
                onclick: save,
                {fi_save(14)}
                "{save_label}"
            }
        }
    }
}

/// `useEditVariable`'s `updateMask` (`useEditVariable.ts:83-97`): only the changed fields. An
/// empty description is omitted from the body, so the mask alone cannot clear it — the same
/// `model_fields_set` behavior as the reference.
fn variable_update(
    initial_key: &str,
    initial_value: &str,
    initial_description: &str,
    initial_team: &str,
    body: FormBody,
) -> VariableUpdate {
    let mut update_mask = Vec::new();
    if body.value != initial_value {
        update_mask.push("value".to_string());
    }
    if body.description != initial_description {
        update_mask.push("description".to_string());
    }
    if body.team_name != initial_team {
        update_mask.push("team_name".to_string());
    }
    VariableUpdate {
        key: initial_key.to_string(),
        value: serde_json::Value::String(body.value),
        description: Some(body.description)
            .filter(|value| !value.is_empty())
            .map(Some),
        team_name: (!body.team_name.is_empty()).then_some(body.team_name),
        update_mask,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(key: &str, value: &str, description: &str) -> FormBody {
        FormBody {
            key: key.to_string(),
            value: value.to_string(),
            description: description.to_string(),
            team_name: String::new(),
        }
    }

    #[test]
    fn unchanged_fields_are_left_out_of_the_update_mask() {
        let update = variable_update("k", "v", "old", "", body("k", "v", "old"));
        assert!(update.update_mask.is_empty());
        assert_eq!(update.value, serde_json::Value::String("v".to_string()));
    }

    #[test]
    fn only_the_changed_fields_are_masked_and_an_empty_description_is_omitted() {
        let update = variable_update("k", "v", "old", "", body("k", "next", ""));
        assert_eq!(update.update_mask, ["value", "description"]);
        assert_eq!(update.description, None);
    }

    #[test]
    fn team_changes_are_masked_and_an_explicit_clear_sends_null() {
        let mut unchanged = body("k", "v", "old");
        unchanged.team_name = "team_a".into();
        let update = variable_update("k", "v", "old", "team_a", unchanged);
        assert!(update.update_mask.is_empty());
        assert_eq!(update.team_name.as_deref(), Some("team_a"));

        let mut changed = body("k", "v", "old");
        changed.team_name = "team_b".into();
        let update = variable_update("k", "v", "old", "team_a", changed);
        assert_eq!(update.update_mask, ["team_name"]);
        assert_eq!(update.team_name.as_deref(), Some("team_b"));

        let cleared = variable_update("k", "v", "old", "team_a", body("k", "v", "old"));
        assert_eq!(cleared.update_mask, ["team_name"]);
        assert_eq!(cleared.team_name, None);
        assert!(serde_json::to_value(&cleared).unwrap()["team_name"].is_null());
    }

    #[test]
    fn json_values_are_pretty_printed_like_the_edit_dialog() {
        assert_eq!(format_value(r#"{"a":1}"#), "{\n  \"a\": 1\n}");
        assert_eq!(format_value("plain"), "plain");
        assert!(json_parse_error(r#"{"a":}"#).is_some());
        assert_eq!(json_parse_error("plain"), None);
        assert_eq!(json_parse_error("[1, 2]"), None);
    }
}

#[cfg(all(test, feature = "server"))]
mod ssr_tests {
    use super::*;
    use crate::pages::teams::test_support::{TeamFixture, render};

    fn variable(team_name: Option<&str>) -> VariableResponse {
        VariableResponse {
            key: "k".into(),
            value: Some("v".into()),
            description: None,
            is_encrypted: false,
            team_name: team_name.map(str::to_string),
        }
    }

    #[component]
    fn OffProbe() -> Element {
        rsx! {
            TeamFixture {
                VariableForm { initial: None, on_done: move |_| {}, multi_team: false }
            }
        }
    }

    #[component]
    fn OnProbe() -> Element {
        rsx! {
            TeamFixture {
                VariableForm { initial: None, on_done: move |_| {}, multi_team: true }
            }
        }
    }

    #[component]
    fn EditOnProbe() -> Element {
        rsx! {
            TeamFixture {
                VariableForm {
                    initial: Some(variable(Some("team_a"))),
                    on_done: move |_| {},
                    multi_team: true,
                }
            }
        }
    }

    #[tokio::test]
    async fn ssr_renders_the_team_selector_only_when_multi_team_is_on() {
        let off = render(OffProbe).await;
        assert!(!off.contains("team-selector"), "{off}");
        assert!(!off.contains("Select a team"), "{off}");
        assert!(!off.contains("Optional. Restrict"), "{off}");

        let on = render(OnProbe).await;
        assert!(on.contains(r#"data-testid="team-selector""#), "{on}");
        assert!(on.contains(">Team</label>"), "{on}");
        assert!(on.contains(">Select a team</option>"), "{on}");
        assert!(on.contains("Optional. Restrict usage to a specific team."), "{on}");
        assert!(on.contains(r#"<option value="team_a""#), "{on}");
        assert!(on.contains(r#"<option value="team_b""#), "{on}");

        let edit = render(EditOnProbe).await;
        assert!(
            edit.contains(r#"<option value="team_a" selected"#),
            "{edit}"
        );
    }
}
