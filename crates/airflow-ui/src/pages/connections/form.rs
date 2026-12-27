//! The connection form and per-row actions.
//!
//! Ports `pages/Connections/{AddConnectionButton,EditConnectionButton,DuplicateConnectionButton,
//! DeleteConnectionButton,DeleteConnectionsButton,TestConnectionButton,ConnectionForm}.tsx` of
//! Apache Airflow 3.4.0. The standard fields come from the hook metadata; the dynamic fields and
//! the `extra` JSON accordion are the kit's `ConfigForm` over `extra_fields` (editable JSON is a
//! textarea with validation, ADR-111).

use airflow_ui_api::dto::admin::{
    ConnectionResponse, ConnectionTestBody, ConnectionTestResponse,
};
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::forms::{
    ConfigForm, ConnectionField, ConnectionStandardFields, ConnectionStandardValues,
    ConnectionTypes, FormLabels, FormState, ParamsSpec, StandardFieldChange, StandardFieldSpec,
};
use airflow_ui_kit::{
    ApiError, Button, ButtonSize, ButtonVariant, Dialog, ErrorAlert, Palette, ToastKind,
};
use dioxus::prelude::*;
use serde_json::Value;

use crate::data::error::QueryError;
use crate::data::hooks::{MutationOptions, use_mutation};
use crate::data::operations::CONNECTION_LIST;
use crate::data::server_fns::{self, BulkDeleteBody, ConnectionBody, ConnectionUpdateBody};
use crate::shell::{use_shell, use_toaster};

/// The placeholder the API returns instead of a stored secret (`datamodels/connections.py:26`).
const REDACTED: &str = "***";

/// `useConnectionTypeMeta`'s error toast, once per page mount.
#[component]
pub(crate) fn MetaErrorToast(
    #[props(default)] error: Option<QueryError>,
    title: String,
) -> Element {
    let toaster = use_toaster();
    let mut reported = use_signal(|| false);
    use_effect(move || {
        if let Some(error) = error.clone()
            && !reported()
        {
            reported.set(true);
            toaster.push(ToastKind::Error, title.clone(), error.message.clone());
        }
    });
    rsx! {}
}

/// The form value shape: the inputs are strings, like the React form.
#[derive(Clone, Debug, Default, PartialEq)]
struct ConnectionFormValues {
    connection_id: String,
    conn_type: String,
    description: String,
    host: String,
    login: String,
    password: String,
    port: String,
    schema: String,
    extra: String,
    team_name: String,
}

impl ConnectionFormValues {
    fn blank() -> Self {
        Self {
            extra: "{}".to_string(),
            ..Self::default()
        }
    }

    /// `EditConnectionButton.tsx:38-51`; the team is only read when the selector is on.
    fn from_response(connection: &ConnectionResponse, multi_team: bool) -> Self {
        Self {
            connection_id: connection.connection_id.clone(),
            conn_type: connection.conn_type.clone(),
            description: connection.description.clone().unwrap_or_default(),
            host: connection.host.clone().unwrap_or_default(),
            login: connection.login.clone().unwrap_or_default(),
            password: connection.password.clone().unwrap_or_default(),
            port: connection
                .port
                .map(|port| port.to_string())
                .unwrap_or_default(),
            schema: connection.schema.clone().unwrap_or_default(),
            extra: match connection.extra.as_deref() {
                Some(extra) if !extra.is_empty() => extra.to_string(),
                _ => "{}".to_string(),
            },
            team_name: crate::pages::teams::initial_team(connection.team_name.as_deref(), multi_team),
        }
    }

    /// `DuplicateConnectionButton.tsx:47-68`: no copied id, and the `***` values are removed.
    fn duplicate(
        connection: &ConnectionResponse,
        extra: String,
        has_redacted: bool,
        multi_team: bool,
    ) -> Self {
        Self {
            connection_id: String::new(),
            conn_type: connection.conn_type.clone(),
            description: connection.description.clone().unwrap_or_default(),
            host: connection.host.clone().unwrap_or_default(),
            login: connection.login.clone().unwrap_or_default(),
            password: if has_redacted && connection.password.as_deref() == Some(REDACTED) {
                String::new()
            } else {
                connection.password.clone().unwrap_or_default()
            },
            port: connection
                .port
                .map(|port| port.to_string())
                .unwrap_or_default(),
            schema: connection.schema.clone().unwrap_or_default(),
            extra,
            team_name: crate::pages::teams::initial_team(connection.team_name.as_deref(), multi_team),
        }
    }
}

/// The accent-free body of a form value (`useAddConnection.ts:55-75`).
fn request_body(values: &ConnectionFormValues) -> ConnectionBody {
    ConnectionBody {
        connection_id: values.connection_id.clone(),
        conn_type: values.conn_type.clone(),
        description: non_empty(&values.description),
        host: non_empty(&values.host),
        login: non_empty(&values.login),
        password: non_empty(&values.password),
        schema: non_empty(&values.schema),
        port: values.port.trim().parse::<i32>().ok(),
        extra: extra_body(&values.extra),
        team_name: non_empty(&values.team_name),
    }
}

fn non_empty(value: &str) -> Option<String> {
    (!value.is_empty()).then(|| value.to_string())
}

/// `extra` is omitted only when it is the empty object, like the React mutation bodies; anything
/// else goes as typed for the server to validate.
fn extra_body(extra: &str) -> Option<String> {
    match serde_json::from_str::<Value>(extra) {
        Ok(Value::Object(object)) if object.is_empty() => None,
        _ => Some(extra.to_string()),
    }
}

/// `useEditConnection.tsx:73-93`: the fields the form changed.
fn update_mask(initial: &ConnectionFormValues, current: &ConnectionFormValues) -> Vec<String> {
    let mut mask = Vec::new();
    for (field, left, right) in [
        ("conn_type", &initial.conn_type, &current.conn_type),
        ("description", &initial.description, &current.description),
        ("host", &initial.host, &current.host),
        ("login", &initial.login, &current.login),
        ("password", &initial.password, &current.password),
        ("port", &initial.port, &current.port),
        ("schema", &initial.schema, &current.schema),
        ("extra", &initial.extra, &current.extra),
        ("team_name", &initial.team_name, &current.team_name),
    ] {
        if left != right {
            mask.push(field.to_string());
        }
    }
    mask
}

fn parse_extra(extra: &str) -> Result<Value, String> {
    serde_json::from_str(extra).map_err(|error| error.to_string())
}

fn pretty_extra(extra: &str) -> String {
    parse_extra(extra)
        .ok()
        .and_then(|value| serde_json::to_string_pretty(&value).ok())
        .unwrap_or_else(|| extra.to_string())
}

/// `useParamStore.setConf` over the type's `extra_fields`: the schema keeps its order, the stored
/// values win, and extra keys outside the schema are appended with a placeholder schema.
fn fields_for(types: &ConnectionTypes, conn_type: &str, extra: &Value) -> FormState {
    match types.get(conn_type) {
        Some(meta) => FormState::from_params(&meta.extra_fields.with_values(extra)),
        None => FormState::from_params(&ParamsSpec::new()),
    }
}

fn form_labels(shell: &crate::shell::ShellContext) -> FormLabels {
    FormLabels {
        show_password: shell.t("components", "passwordToggle.show"),
        hide_password: shell.t("components", "passwordToggle.hide"),
        ..FormLabels::default()
    }
}

/// The add action and its dialog (`AddConnectionButton.tsx`).
#[component]
pub(crate) fn AddConnectionButton(
    types: ConnectionTypes,
    #[props(default)] multi_team: bool,
) -> Element {
    let shell = use_shell();
    let label = shell.t("admin", "connections.add");
    let mut open = use_signal(|| false);
    let mut open_signal = open;
    rsx! {
        Button {
            onclick: move |_| open.set(true),
            {md_add(14)}
            "{label}"
        }
        Dialog {
            open: open(),
            on_open_change: move |next| open.set(next),
            title: label.clone(),
            ConnectionForm {
                initial: ConnectionFormValues::blank(),
                is_edit: false,
                types,
                on_done: move |_| open_signal.set(false),
                multi_team,
            }
        }
    }
}

/// The per-row edit action (`EditConnectionButton.tsx`).
#[component]
pub(crate) fn EditConnectionButton(
    connection: ConnectionResponse,
    types: ConnectionTypes,
    disabled: bool,
    #[props(default)] multi_team: bool,
) -> Element {
    let shell = use_shell();
    let label = shell.t("admin", "connections.edit");
    let mut open = use_signal(|| false);
    let mut open_signal = open;
    let initial = ConnectionFormValues::from_response(&connection, multi_team);
    rsx! {
        Button {
            size: ButtonSize::Sm,
            variant: ButtonVariant::Ghost,
            disabled,
            "aria-label": label.clone(),
            title: label.clone(),
            onclick: move |_| open.set(true),
            {fi_edit(16)}
        }
        Dialog {
            open: open(),
            on_open_change: move |next| open.set(next),
            title: label.clone(),
            ConnectionForm {
                initial,
                is_edit: true,
                types,
                on_done: move |_| open_signal.set(false),
                multi_team,
            }
        }
    }
}

/// The per-row duplicate action (`DuplicateConnectionButton.tsx`).
#[component]
pub(crate) fn DuplicateConnectionButton(
    connection: ConnectionResponse,
    types: ConnectionTypes,
    disabled: bool,
    #[props(default)] multi_team: bool,
) -> Element {
    let shell = use_shell();
    let label = shell.t("admin", "connections.duplicate");
    let mut open = use_signal(|| false);
    let mut open_signal = open;

    let mut has_redacted = connection.password.as_deref() == Some(REDACTED);
    let extra = match connection.extra.as_deref() {
        Some(extra) if !extra.is_empty() => strip_redacted(extra).unwrap_or_else(|| {
            has_redacted = true;
            "{}".to_string()
        }),
        _ => "{}".to_string(),
    };
    let initial = ConnectionFormValues::duplicate(&connection, extra, has_redacted, multi_team);
    let alert = shell.t(
        "admin",
        "connections.form.helperTextForDuplicatedRedactedFields",
    );
    rsx! {
        Button {
            size: ButtonSize::Sm,
            variant: ButtonVariant::Ghost,
            disabled,
            "aria-label": label.clone(),
            title: label.clone(),
            onclick: move |_| open.set(true),
            {fi_copy(16)}
        }
        Dialog {
            open: open(),
            on_open_change: move |next| open.set(next),
            title: label.clone(),
            if has_redacted {
                div { class: "airflow-alert connections-info-alert", role: "status", "{alert}" }
            }
            ConnectionForm {
                initial,
                is_edit: false,
                types,
                on_done: move |_| open_signal.set(false),
                multi_team,
            }
        }
    }
}

/// Remove `***` values from an object, the `JSON.parse` reviver in
/// `DuplicateConnectionButton.tsx:40-49`. `None` means the stored extra was not valid JSON.
fn strip_redacted(extra: &str) -> Option<String> {
    let value: Value = serde_json::from_str(extra).ok()?;
    serde_json::to_string(&strip_redacted_value(&value)).ok()
}

fn strip_redacted_value(value: &Value) -> Value {
    match value {
        Value::String(text) if text == REDACTED => Value::Null,
        Value::Object(map) => Value::Object(
            map.iter()
                .filter(|(_, value)| value.as_str() != Some(REDACTED))
                .map(|(key, value)| (key.clone(), strip_redacted_value(value)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(strip_redacted_value).collect()),
        other => other.clone(),
    }
}

/// The per-row delete action and confirmation (`DeleteConnectionButton.tsx`).
#[component]
pub(crate) fn DeleteConnectionButton(connection_id: String, disabled: bool) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let mut open_for_success = open;
    let label = shell.t("admin", "connections.delete.title");
    let name = connection_id.clone();
    let resource_name = shell.t("admin", "connections.connection_one");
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
    let delete = use_mutation(
        move |()| {
            let name = name.clone();
            async move {
                server_fns::delete_connection(name)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![CONNECTION_LIST],
            on_success: Some(EventHandler::new(move |()| {
                toaster.push(
                    ToastKind::Success,
                    delete_title.clone(),
                    delete_description.clone(),
                );
                open_for_success.set(false);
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
    let title = shell.t_args(
        "admin",
        "connections.delete.deleteConnection",
        &TranslateArgs::new().count(1.0),
    );
    let first = shell.t_args(
        "admin",
        "connections.delete.firstConfirmMessage",
        &TranslateArgs::new().count(1.0),
    );
    let second = shell.t("admin", "deleteActions.modal.secondConfirmMessage");
    let third = shell.t("admin", "deleteActions.modal.thirdConfirmMessage");
    let confirm = shell.t("admin", "deleteActions.modal.confirmButton");
    let cancel = shell.t("common", "modal.cancel");
    rsx! {
        Button {
            size: ButtonSize::Sm,
            variant: ButtonVariant::Ghost,
            palette: Palette::Danger,
            disabled,
            "aria-label": label.clone(),
            title: label.clone(),
            onclick: move |_| open.set(true),
            {fi_trash(16)}
        }
        Dialog {
            open: open(),
            on_open_change: move |next| open.set(next),
            title,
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
                    "data-testid": "delete-cancel-button",
                    onclick: move |_| open.set(false),
                    "{cancel}"
                }
            },
            div { class: "connections-delete-message",
                "{first}"
                br {}
                code { class: "connections-delete-code", "{connection_id}" }
                br {}
                "{second}"
                strong { "{third}" }
            }
        }
    }
}

/// The bulk delete action in the selection bar (`DeleteConnectionsButton.tsx`).
#[component]
pub(crate) fn DeleteConnectionsButton(
    connection_ids: Vec<String>,
    on_cleared: EventHandler<()>,
) -> Element {
    if connection_ids.is_empty() {
        return rsx! {};
    }
    let shell = use_shell();
    let toaster = use_toaster();
    let mut open = use_signal(|| false);
    let mut open_for_success = open;
    let mut error = use_signal(|| None::<QueryError>);
    let mut error_for_callback = error;
    let count = connection_ids.len();
    let ids = connection_ids.clone();
    let resource_name = shell.t("admin", "connections.connection_other");
    let keys = connection_ids.join(", ");
    let success_title = shell.t_args(
        "common",
        "toaster.bulkDelete.success.title",
        &TranslateArgs::new().var("resourceName", &resource_name),
    );
    let success_description = shell.t_args(
        "common",
        "toaster.bulkDelete.success.description",
        &TranslateArgs::new()
            .count(count as f64)
            .var("resourceName", &resource_name)
            .var("keys", keys.as_str()),
    );
    let bulk = use_mutation(
        move |body: BulkDeleteBody| async move {
            server_fns::bulk_delete_connections(body)
                .await
                .map_err(QueryError::from_server_fn)
        },
        MutationOptions {
            invalidate: vec![CONNECTION_LIST],
            on_success: Some(EventHandler::new(
                move |result: server_fns::BulkDeleteResponse| {
                    let result = result.into_result();
                    if let Some(first) = result.errors.first() {
                        error_for_callback.set(Some(QueryError::from_status(
                            first.status_code,
                            first.error.clone(),
                        )));
                        return;
                    }
                    if !result.success.is_empty() {
                        toaster.push(
                            ToastKind::Success,
                            success_title.clone(),
                            success_description.clone(),
                        );
                        on_cleared.call(());
                        open_for_success.set(false);
                    }
                },
            )),
            on_error: Some(EventHandler::new(move |failure: QueryError| {
                error_for_callback.set(Some(failure));
            })),
        },
    );
    let pending = bulk.is_pending();
    let title = shell.t_args(
        "admin",
        "connections.delete.deleteConnection",
        &TranslateArgs::new().count(count as f64),
    );
    let first = shell.t_args(
        "admin",
        "connections.delete.firstConfirmMessage",
        &TranslateArgs::new().count(count as f64),
    );
    let second = shell.t("admin", "deleteActions.modal.secondConfirmMessage");
    let third = shell.t("admin", "deleteActions.modal.thirdConfirmMessage");
    let confirm = shell.t("admin", "deleteActions.modal.confirmButton");
    let cancel = shell.t("common", "modal.cancel");
    let button_label = shell.t("admin", "deleteActions.button");
    let joined = connection_ids.join(", ");
    rsx! {
        Button {
            variant: ButtonVariant::Outline,
            palette: Palette::Red,
            "aria-label": button_label.clone(),
            onclick: move |_| open.set(true),
            {fi_trash(14)}
            "{button_label}"
        }
        Dialog {
            open: open(),
            on_open_change: move |next: bool| {
                if !next {
                    error.set(None);
                }
                open.set(next);
            },
            title,
            footer: rsx! {
                Button {
                    palette: Palette::Red,
                    disabled: pending,
                    onclick: move |_| bulk.mutate().call(BulkDeleteBody { connection_ids: ids.clone() }),
                    {fi_trash(14)}
                    "{confirm}"
                }
                Button {
                    variant: ButtonVariant::Outline,
                    disabled: pending,
                    onclick: move |_| open.set(false),
                    "{cancel}"
                }
            },
            div { class: "connections-delete-message",
                "{first}"
                br {}
                code { class: "connections-delete-code", "{joined}" }
                br {}
                "{second}"
                strong { "{third}" }
            }
            if let Some(error) = error() {
                ErrorAlert {
                    error: ApiError {
                        status: error.status.unwrap_or(0),
                        message: error.message,
                        detail: None,
                    },
                }
            }
        }
    }
}

/// The per-row test action (`TestConnectionButton.tsx`).
#[component]
pub(crate) fn TestConnectionButton(
    connection: ConnectionResponse,
    test_connection: String,
) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let option = match test_connection.as_str() {
        "Enabled" => "enabled",
        "Hidden" => "hidden",
        _ => "disabled",
    };
    let label = if option == "enabled" {
        shell.t("admin", "connections.test")
    } else {
        shell.t("admin", "connections.testDisabled")
    };
    let success_title = shell.t("admin", "connections.testSuccess.title");
    let error_title = shell.t("admin", "connections.testError.title");
    let error_title_for_error = error_title.clone();
    // `defaultIcon`, `connectedIcon`, `disconnectedIcon` in the React component.
    let mut icon = use_signal(|| 0u8);
    // Only the id: the server tests the stored connection, secrets included.
    let body = ConnectionTestBody::stored(connection.connection_id.clone());
    let test = use_mutation(
        move |body: ConnectionTestBody| async move {
            server_fns::test_connection(body)
                .await
                .map_err(QueryError::from_server_fn)
        },
        MutationOptions {
            invalidate: Vec::new(),
            on_success: Some(EventHandler::new(move |result: ConnectionTestResponse| {
                icon.set(if result.status { 1 } else { 2 });
                if result.status {
                    toaster.push(ToastKind::Success, success_title.clone(), result.message);
                } else {
                    toaster.push(ToastKind::Error, error_title.clone(), result.message);
                }
            })),
            on_error: Some(EventHandler::new(move |error: QueryError| {
                icon.set(2);
                if error.status != Some(403) {
                    toaster.push(
                        ToastKind::Error,
                        error_title_for_error.clone(),
                        error.message.clone(),
                    );
                }
            })),
        },
    );
    let pending = test.is_pending();
    let display = if option == "hidden" {
        "none"
    } else {
        "inline-flex"
    };
    let disabled = option == "disabled";
    let click_body = body.clone();
    rsx! {
        Button {
            size: ButtonSize::Sm,
            variant: ButtonVariant::Ghost,
            disabled: disabled || pending,
            style: "display:{display}",
            "aria-label": label.clone(),
            title: label.clone(),
            onclick: move |_| test.mutate().call(click_body.clone()),
            if pending {
                span { class: "airflow-spinner", aria_hidden: "true" }
            } else if icon() == 1 {
                span { class: "connections-test-icon connections-test-icon--ok", {fi_wifi(16)} }
            } else if icon() == 2 {
                span { class: "connections-test-icon connections-test-icon--ko", {fi_wifi_off(16)} }
            } else {
                {fi_activity(16)}
            }
        }
    }
}

/// The shared dialog body (`ConnectionForm.tsx`).
#[component]
fn ConnectionForm(
    initial: ConnectionFormValues,
    is_edit: bool,
    types: ConnectionTypes,
    on_done: EventHandler<()>,
    #[props(default)] multi_team: bool,
) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let team_options = crate::pages::teams::use_team_options(multi_team)?;
    let labels = form_labels(&shell);
    let initial_extra = parse_extra(&initial.extra);
    let initial_extra_value = initial_extra.clone().unwrap_or(Value::Null);
    let mut values = use_signal(|| initial.clone());
    let mut extra_text = use_signal(|| pretty_extra(&initial.extra));
    let extra_error = use_signal(|| None::<String>);
    let mut fields = use_signal(|| fields_for(&types, &initial.conn_type, &initial_extra_value));
    let mut connection_id_touched = use_signal(|| false);
    let conn_type_touched = use_signal(|| false);

    let current = values();
    let connection_id_error = if current.connection_id.is_empty() {
        Some(shell.t("admin", "connections.form.connectionIdRequired"))
    } else if current.connection_id.trim().is_empty() {
        Some(shell.t("admin", "connections.form.connectionIdRequirement"))
    } else {
        None
    };
    let type_error = current
        .conn_type
        .is_empty()
        .then(|| shell.t("admin", "connections.form.connectionTypeRequired"));
    let port_invalid =
        !current.port.trim().is_empty() && current.port.trim().parse::<i32>().is_err();
    let fields_state = fields();
    let flexible_error = !fields_state.is_valid();
    let extra_differs = match (&initial_extra, parse_extra(&extra_text())) {
        (Ok(left), Ok(right)) => left != &right,
        _ => extra_text() != initial.extra,
    };
    let dirty = current != initial || extra_differs;
    // A stored `extra` that is not JSON must not block edits to the other fields.
    let extra_invalid = extra_differs
        && !extra_text().trim().is_empty()
        && parse_extra(&extra_text()).is_err();
    let valid = connection_id_error.is_none()
        && type_error.is_none()
        && !port_invalid
        && !flexible_error
        && !extra_invalid;

    let selected_meta = types.get(&current.conn_type).cloned();
    let standard_fields: Vec<StandardFieldSpec> = selected_meta
        .as_ref()
        .map(|meta| meta.standard_fields.clone())
        .unwrap_or_default();
    let standard_values = ConnectionStandardValues {
        description: current.description.clone(),
        schema: current.schema.clone(),
        host: current.host.clone(),
        port: current.port.clone(),
        login: current.login.clone(),
        password: current.password.clone(),
    };
    let default_section = selected_meta
        .as_ref()
        .map(|meta| {
            shell.t_args(
                "admin",
                "connections.form.connectionTypeFields",
                &TranslateArgs::new().var("connectionType", types.hook_name(&meta.connection_type)),
            )
        })
        .unwrap_or_default();
    let helper = shell.t("admin", "connections.form.helperText");
    let helper_redacted = shell.t("admin", "connections.form.helperTextForRedactedFields");
    let standard_heading = shell.t("admin", "connections.form.standardFields");
    let extra_json = shell.t("admin", "connections.form.extraFieldsJson");
    let type_label = shell.t("admin", "connections.columns.connectionType");
    let id_label = shell.t("admin", "connections.columns.connectionId");
    let select_type = shell.t("admin", "connections.form.selectConnectionType");
    let save_label = shell.t("admin", "formActions.save");
    let show_standard = !current.conn_type.is_empty();

    let resource_name = shell.t("admin", "connections.connection_one");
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
    let create = use_mutation(
        move |body: ConnectionBody| async move {
            server_fns::create_connection(body)
                .await
                .map_err(QueryError::from_server_fn)
        },
        MutationOptions {
            invalidate: vec![CONNECTION_LIST],
            on_success: Some(EventHandler::new(move |_: ConnectionResponse| {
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
    let edit_id = initial.connection_id.clone();
    let edit_initial = initial.clone();
    let edit = use_mutation(
        move |body: ConnectionUpdateBody| {
            let connection_id = edit_id.clone();
            async move {
                server_fns::update_connection(connection_id, body)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![CONNECTION_LIST],
            on_success: Some(EventHandler::new(move |_: ConnectionResponse| {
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
        create.is_pending()
    };
    let error = if is_edit {
        edit.error()
    } else {
        create.error()
    };
    let save_disabled = pending || !dirty || !valid;
    let save = move |_| {
        if save_disabled {
            return;
        }
        let mut current = values();
        current.extra = extra_text();
        let body = request_body(&current);
        if is_edit {
            edit.mutate().call(ConnectionUpdateBody {
                update_mask: update_mask(&edit_initial, &current),
                connection: body,
            });
        } else {
            create.mutate().call(body);
        }
    };
    let types_for_select = types.clone();
    let mut on_type_change = move |next: String| {
        let mut next_values = values();
        next_values.conn_type = next.clone();
        values.set(next_values);
        let extra = parse_extra(&extra_text()).unwrap_or(Value::Null);
        fields.set(fields_for(&types_for_select, &next, &extra));
    };
    let on_standard_change = move |change: StandardFieldChange| {
        let mut next = values();
        next.set(change.field, change.value.clone());
        values.set(next);
    };
    let on_field_input = move |(name, input): (String, airflow_ui_kit::forms::FieldInput)| {
        let mut next = fields();
        next.apply(&name, input);
        let values_json = Value::Object(next.values());
        extra_text
            .set(serde_json::to_string_pretty(&values_json).unwrap_or_else(|_| "{}".to_string()));
        fields.set(next);
    };
    let on_extra_input = move |text: String| {
        extra_text.set(text);
    };
    let mut fields_for_blur = fields;
    let mut extra_text_for_blur = extra_text;
    let mut extra_error_for_blur = extra_error;
    let types_for_blur = types.clone();
    let validate_extra = move |_| {
        let text = extra_text_for_blur();
        if text.trim().is_empty() {
            extra_error_for_blur.set(None);
            fields_for_blur.set(FormState::from_params(&ParamsSpec::new()));
            return;
        }
        match parse_extra(&text) {
            Ok(value) => {
                extra_error_for_blur.set(None);
                let pretty = serde_json::to_string_pretty(&value).unwrap_or(text);
                extra_text_for_blur.set(pretty);
                let conn_type = values().conn_type;
                fields_for_blur.set(fields_for(&types_for_blur, &conn_type, &value));
            }
            Err(error) => {
                extra_error_for_blur.set(Some(format!("Invalid JSON format: {error}")));
            }
        }
    };

    rsx! {
        div { class: "connections-form",
            div { class: "airflow-field connections-field",
                div { class: "airflow-field-label-wrap",
                    label { class: "airflow-field-label", r#for: "connection_id",
                        "{id_label}"
                        span { class: "airflow-field-required", aria_hidden: "true", "*" }
                    }
                }
                div { class: "airflow-field-control",
                    input {
                        id: "connection_id",
                        class: "airflow-input",
                        r#type: "text",
                        required: true,
                        disabled: is_edit,
                        value: current.connection_id.clone(),
                        aria_invalid: connection_id_touched() && connection_id_error.is_some(),
                        oninput: move |event| {
                            connection_id_touched.set(true);
                            let mut next = values();
                            next.connection_id = event.value();
                            values.set(next);
                        },
                    }
                    if let Some(error) = connection_id_error.clone().filter(|_| connection_id_touched()) {
                        div { class: "airflow-field-error", role: "alert", "{error}" }
                    }
                }
            }
            div { class: "airflow-field connections-field",
                div { class: "airflow-field-label-wrap",
                    label { class: "airflow-field-label", r#for: "conn_type",
                        "{type_label}"
                        span { class: "airflow-field-required", aria_hidden: "true", "*" }
                    }
                }
                div { class: "airflow-field-control",
                    // shortcut: a native select instead of chakra-react-select, like the kit's
                    // flexible-form dropdowns; upgrade when the kit owns an accessible combobox.
                    select {
                        id: "conn_type",
                        class: "airflow-select",
                        required: true,
                        value: current.conn_type.clone(),
                        onchange: move |event| on_type_change(event.value()),
                        option { value: "", "{select_type}" }
                        for (value, label) in types.select_options() {
                            option { value: value.clone(), selected: value == current.conn_type, "{label}" }
                        }
                    }
                    div { class: "airflow-field-helper", "{helper}" }
                    if let Some(error) = type_error.filter(|_| conn_type_touched()) {
                        div { class: "airflow-field-error", role: "alert", "{error}" }
                    }
                }
            }
            if show_standard {
                div { class: "connections-form-section",
                    h3 { class: "airflow-form-section-title", "{standard_heading}" }
                    ConnectionStandardFields {
                        fields: standard_fields,
                        values: standard_values,
                        labels,
                        on_change: on_standard_change,
                    }
                    ConfigForm {
                        fields: fields_state.fields().to_vec(),
                        default_section,
                        sub_header: is_edit.then(|| helper_redacted.clone()),
                        labels: form_labels(&shell),
                        conf: extra_text(),
                        conf_error: extra_error(),
                        conf_helper: is_edit.then(|| helper_redacted.clone()),
                        conf_label: extra_json,
                        on_input: on_field_input,
                        on_conf_input: on_extra_input,
                        on_conf_blur: validate_extra,
                    }
                }
            }
            if multi_team {
                crate::pages::teams::TeamSelector {
                    value: current.team_name.clone(),
                    options: team_options,
                    on_change: move |value| {
                        let mut next = values();
                        next.team_name = value;
                        values.set(next);
                    },
                }
            }
            if let Some(error) = error {
                ErrorAlert {
                    error: ApiError {
                        status: error.status.unwrap_or(0),
                        message: error.message,
                        detail: None,
                    },
                }
            }
            div { class: "connections-form-footer",
                Button {
                    disabled: save_disabled,
                    onclick: save,
                    {fi_save(14)}
                    "{save_label}"
                }
            }
        }
    }
}

impl ConnectionFormValues {
    fn set(&mut self, field: ConnectionField, value: impl Into<String>) {
        let value = value.into();
        match field {
            ConnectionField::Description => self.description = value,
            ConnectionField::Schema => self.schema = value,
            ConnectionField::Host => self.host = value,
            ConnectionField::Port => self.port = value,
            ConnectionField::Login => self.login = value,
            ConnectionField::Password => self.password = value,
        }
    }
}

fn icon(size: u32, view_box: &str, path: Element) -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "{size}",
            height: "{size}",
            view_box: "{view_box}",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            {path}
        }
    }
}

/// `FiEdit` (react-icons 5.7.0).
fn fi_edit(size: u32) -> Element {
    icon(
        size,
        "0 0 24 24",
        rsx! {
            path { d: "M11 4H4a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2v-7" }
            path { d: "M18.5 2.5a2.121 2.121 0 0 1 3 3L12 15l-4 1 1-4 9.5-9.5z" }
        },
    )
}

/// `FiCopy` (react-icons 5.7.0).
fn fi_copy(size: u32) -> Element {
    icon(
        size,
        "0 0 24 24",
        rsx! {
            rect { x: "9", y: "9", width: "13", height: "13", rx: "2", ry: "2" }
            path { d: "M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1" }
        },
    )
}

/// `FiTrash2` (react-icons 5.7.0).
fn fi_trash(size: u32) -> Element {
    icon(
        size,
        "0 0 24 24",
        rsx! {
            polyline { points: "3 6 5 6 21 6" }
            path { d: "M19 6v14a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V6m3 0V4a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v2" }
            line { x1: "10", y1: "11", x2: "10", y2: "17" }
            line { x1: "14", y1: "11", x2: "14", y2: "17" }
        },
    )
}

/// `FiSave` (react-icons 5.7.0).
fn fi_save(size: u32) -> Element {
    icon(
        size,
        "0 0 24 24",
        rsx! {
            path { d: "M19 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h11l5 5v11a2 2 0 0 1-2 2z" }
            polyline { points: "17 21 17 13 7 13 7 21" }
            polyline { points: "7 3 7 8 15 8" }
        },
    )
}

/// `FiActivity` (react-icons 5.7.0).
fn fi_activity(size: u32) -> Element {
    icon(
        size,
        "0 0 24 24",
        rsx! { polyline { points: "22 12 18 12 15 21 9 3 6 12 2 12" } },
    )
}

/// `FiWifi` (react-icons 5.7.0).
fn fi_wifi(size: u32) -> Element {
    icon(
        size,
        "0 0 24 24",
        rsx! {
            path { d: "M5 12.55a11 11 0 0 1 14.08 0" }
            path { d: "M1.42 9a16 16 0 0 1 21.16 0" }
            path { d: "M8.53 16.11a6 6 0 0 1 6.95 0" }
            line { x1: "12", y1: "20", x2: "12.01", y2: "20" }
        },
    )
}

/// `FiWifiOff` (react-icons 5.7.0).
fn fi_wifi_off(size: u32) -> Element {
    icon(
        size,
        "0 0 24 24",
        rsx! {
            line { x1: "1", y1: "1", x2: "23", y2: "23" }
            path { d: "M16.72 11.06A10.94 10.94 0 0 1 19 12.55" }
            path { d: "M5 12.55a10.94 10.94 0 0 1 5.17-2.39" }
            path { d: "M10.71 5.05A16 16 0 0 1 22.58 9" }
            path { d: "M1.42 9a15.91 15.91 0 0 1 4.7-2.88" }
            path { d: "M8.53 16.11a6 6 0 0 1 6.95 0" }
            line { x1: "12", y1: "20", x2: "12.01", y2: "20" }
        },
    )
}

/// `MdAdd` (react-icons 5.7.0). Material icons are filled paths, not strokes.
fn md_add(size: u32) -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "{size}",
            height: "{size}",
            view_box: "0 0 24 24",
            fill: "currentColor",
            path { fill: "none", d: "M0 0h24v24H0z" }
            path { d: "M19 13h-6v6h-2v-6H5v-2h6V5h2v6h6v2z" }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn response() -> ConnectionResponse {
        ConnectionResponse {
            connection_id: "http_default".into(),
            conn_type: "http".into(),
            description: Some("d".into()),
            host: Some("example.com".into()),
            login: Some("user".into()),
            schema: None,
            port: Some(8080),
            password: Some(REDACTED.into()),
            extra: Some(r#"{"timeout":30,"password":"***","nested":{"token":"***"}}"#.into()),
            team_name: None,
        }
    }

    #[test]
    fn invalid_and_cleared_extra_reach_the_server() {
        let mut values = ConnectionFormValues::blank();
        for text in [r#"{"token":"new",}"#, ""] {
            values.extra = text.to_string();
            assert_eq!(request_body(&values).extra.as_deref(), Some(text));
        }
        values.extra = "{}".to_string();
        assert_eq!(request_body(&values).extra, None);
    }

    #[test]
    fn duplicate_strips_masks_and_blanks_the_id_and_password() {
        let connection = response();
        let extra = strip_redacted(connection.extra.as_deref().unwrap()).unwrap();
        assert_eq!(extra, r#"{"timeout":30,"nested":{}}"#);
        let values = ConnectionFormValues::duplicate(&connection, extra, true, false);
        assert!(values.connection_id.is_empty());
        assert!(values.password.is_empty());
        assert_eq!(values.port, "8080");
    }

    #[test]
    fn test_button_payload_is_only_the_connection_id() {
        let body = ConnectionTestBody::stored("http_default");
        assert_eq!(
            serde_json::to_value(&body).unwrap(),
            serde_json::json!({"connection_id": "http_default"})
        );
    }

    #[test]
    fn edit_mask_only_lists_changed_fields() {
        let initial = ConnectionFormValues::from_response(&response(), false);
        assert!(update_mask(&initial, &initial).is_empty());
        let mut next = initial.clone();
        next.host = "other.invalid".into();
        next.port.clear();
        next.extra = "{}".into();
        assert_eq!(update_mask(&initial, &next), ["host", "port", "extra"]);
    }

    #[test]
    fn team_is_read_and_masked_only_in_multi_team() {
        let mut connection = response();
        connection.team_name = Some("team_a".into());

        let off = ConnectionFormValues::from_response(&connection, false);
        assert_eq!(off.team_name, "");
        assert!(update_mask(&off, &off).is_empty());
        assert_eq!(request_body(&off).team_name, None);
        let duplicate_off =
            ConnectionFormValues::duplicate(&connection, "{}".into(), false, false);
        assert_eq!(duplicate_off.team_name, "");

        let initial = ConnectionFormValues::from_response(&connection, true);
        assert_eq!(initial.team_name, "team_a");
        assert!(update_mask(&initial, &initial).is_empty());
        let mut next = initial.clone();
        next.team_name = "team_b".into();
        assert_eq!(update_mask(&initial, &next), ["team_name"]);
        assert_eq!(request_body(&next).team_name.as_deref(), Some("team_b"));
        next.team_name.clear();
        assert_eq!(update_mask(&initial, &next), ["team_name"]);
        let cleared = request_body(&next);
        assert_eq!(cleared.team_name, None);
        assert!(serde_json::to_value(&cleared).unwrap()["team_name"].is_null());

        let duplicate = ConnectionFormValues::duplicate(&connection, "{}".into(), false, true);
        assert_eq!(duplicate.team_name, "team_a");
    }

    #[test]
    fn request_body_omits_empty_values_and_the_empty_extra_object() {
        let mut values = ConnectionFormValues::blank();
        values.connection_id = "c".into();
        values.conn_type = "http".into();
        let body = request_body(&values);
        assert_eq!(body.description, None);
        assert_eq!(body.port, None);
        assert_eq!(body.extra, None);
        assert_eq!(body.team_name, None);

        values.extra = r#"{"a": 1}"#.into();
        values.port = "8080".into();
        let body = request_body(&values);
        assert_eq!(body.extra.as_deref(), Some(r#"{"a": 1}"#));
        assert_eq!(body.port, Some(8080));
    }

    #[test]
    fn params_merge_the_type_schema_with_stored_values() {
        let wire = serde_json::json!([{
            "connection_type": "http",
            "hook_class_name": "HttpHook",
            "default_conn_name": null,
            "hook_name": "HTTP",
            "standard_fields": null,
            "extra_fields": {
                "timeout": {"description": null, "schema": {"type": "integer"}, "value": 30}
            }
        }]);
        let items: Vec<airflow_ui_kit::forms::ConnectionHookMetaData> =
            serde_json::from_value(wire).unwrap();
        let types = ConnectionTypes::from_hook_meta(items);
        let meta = types.get("http").unwrap();
        let params = meta
            .extra_fields
            .with_values(&serde_json::json!({"timeout": 5, "custom": "x"}));
        assert_eq!(params.get("timeout").unwrap().value, serde_json::json!(5));
        assert_eq!(params.get("custom").unwrap().value, serde_json::json!("x"));
    }
}

#[cfg(all(test, feature = "server"))]
mod ssr_tests {
    use super::*;
    use crate::pages::teams::test_support::{TeamFixture, render};

    fn connection(team_name: Option<&str>) -> ConnectionResponse {
        ConnectionResponse {
            connection_id: "c".into(),
            conn_type: "http".into(),
            description: None,
            host: None,
            login: None,
            schema: None,
            port: None,
            password: None,
            extra: None,
            team_name: team_name.map(str::to_string),
        }
    }

    #[component]
    fn OffProbe() -> Element {
        rsx! {
            TeamFixture {
                ConnectionForm {
                    initial: ConnectionFormValues::blank(),
                    is_edit: false,
                    types: ConnectionTypes::from_hook_meta(Vec::new()),
                    on_done: move |_| {},
                    multi_team: false,
                }
            }
        }
    }

    #[component]
    fn OnProbe() -> Element {
        rsx! {
            TeamFixture {
                ConnectionForm {
                    initial: ConnectionFormValues::blank(),
                    is_edit: false,
                    types: ConnectionTypes::from_hook_meta(Vec::new()),
                    on_done: move |_| {},
                    multi_team: true,
                }
            }
        }
    }

    #[component]
    fn EditOnProbe() -> Element {
        rsx! {
            TeamFixture {
                ConnectionForm {
                    initial: ConnectionFormValues::from_response(&connection(Some("team_a")), true),
                    is_edit: true,
                    types: ConnectionTypes::from_hook_meta(Vec::new()),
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
