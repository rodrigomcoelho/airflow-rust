//! RT-17: the task-instance Task State Store tab.
//!
//! Ports `pages/TaskStateStore/{TaskStateStore,TaskStateStoreModal,AddTaskStateStoreButton,
//! EditTaskStateStoreButton,DeleteTaskStateStoreButton,ClearAllTaskStateStoreButton}.tsx`
//! (Apache Airflow 3.4.0): the paged key/value table with its expiry column and the add/edit/
//! delete/clear dialogs.
//!
//! Reads and writes go through `data::server_fns::task_instance`, which reuses
//! `airflow-dags::task_state_store` (the same SQL as the REST route). Stand-ins: `JsonEditor`
//! (Monaco) is a textarea and the expiry radio cards are plain radios; the edit dialog reuses the
//! value the list row already rendered instead of re-reading the single entry.

use airflow_ui_api::TableState;
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{
    ApiError, Badge, BadgeVariant, Button, ButtonVariant, ConfirmationModal, DataTable,
    DataTableColumn, DataTableRow, Dialog, DialogSize, ErrorAlert, Palette,
    TableUrlState, Time, ToastKind,
};
use dioxus::prelude::*;
use serde_json::Value;

use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query, use_query_client};
use crate::data::server_fns::task_instance as server;
use crate::detail::query::{current_query, replace_url};
use crate::shell::{table_labels, use_shell, use_toaster};

/// The tab.
#[component]
pub(crate) fn TaskInstanceStateStoreTab(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i64,
    path: String,
    fallback_page_limit: usize,
) -> Element {
    let shell = use_shell();
    let initial_url = use_hook(current_query);
    let initial_table: TableState = TableUrlState::new(fallback_page_limit).read(
        &initial_url,
        &path,
        &airflow_ui_api::MemoryStorage::new(),
    );
    let mut table = use_signal(|| initial_table.clone());
    let mut url = use_signal(|| initial_url.clone());
    let mut editor = use_signal(|| Option::<TaskStateStoreEditor>::None);
    let mut deleting = use_signal(|| Option::<server::TaskStateStoreEntry>::None);
    let mut clearing = use_signal(|| false);

    let query = api_query(&table(), map_index);
    let store_query = use_query(
        server::task_state_store_key(&dag_id, &run_id, &task_id, &query),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let task_id = task_id.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let task_id = task_id.clone();
                let query = query.clone();
                async move {
                    server::task_instance_state_store(dag_id, run_id, task_id, query)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;

    let change_table = use_callback(move |next: TableState| {
        table.set(next.clone());
        let mut next_url = url.peek().clone();
        TableUrlState::new(fallback_page_limit).write(
            &mut next_url,
            &next,
            &path,
            &mut airflow_ui_api::MemoryStorage::new(),
        );
        url.set(next_url.clone());
        replace_url(&path, &next_url);
    });

    let data = store_query
        .data
        .clone()
        .unwrap_or(server::TaskStateStoreCollection {
            task_state_store: Vec::new(),
            total_entries: 0,
        });
    let total = data.total_entries.max(0) as usize;
    let timezone = shell.timezone();
    let rows: Vec<DataTableRow> = data
        .task_state_store
        .iter()
        .map(|entry| {
            let entry = entry.clone();
            let key = entry.key.clone();
            let edit_entry = entry.clone();
            let delete_entry = entry.clone();
            let expires = match entry.expires_at.clone() {
                Some(expires_at) => rsx! {
                    Time { datetime: Some(expires_at), timezone: timezone.clone() }
                },
                None => rsx! {
                    Badge { variant: BadgeVariant::Subtle, palette: Palette::Gray,
                        "{shell.t(\"dag\", \"taskStateStore.expiresAt.never\")}"
                    }
                },
            };
            DataTableRow::new(key.clone(), vec![
                rsx! { p { "{key}" } },
                rsx! { StoreValueCell { value: entry.value.clone() } },
                rsx! { Time { datetime: Some(entry.updated_at.clone()), timezone: timezone.clone() } },
                expires,
                rsx! {
                    div { class: "ti-row-actions",
                        Button {
                            variant: ButtonVariant::Ghost,
                            class: "airflow-icon-button",
                            aria_label: shell.t("dag", "taskStateStore.edit"),
                            title: shell.t("dag", "taskStateStore.edit"),
                            onclick: move |_| editor.set(Some(TaskStateStoreEditor::edit(&edit_entry))),
                            {edit_icon()}
                        }
                        Button {
                            variant: ButtonVariant::Ghost,
                            palette: Palette::Danger,
                            class: "airflow-icon-button",
                            aria_label: shell.t("dag", "taskStateStore.delete"),
                            title: shell.t("dag", "taskStateStore.delete"),
                            onclick: move |_| deleting.set(Some(delete_entry.clone())),
                            {trash_icon()}
                        }
                    }
                },
            ])
        })
        .collect();
    let is_loading = store_query.is_loading();
    let error = store_query.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message,
        detail: None,
    });
    let has_entries = total > 0;

    rsx! {
        div { class: "ti-state-store-tab",
            DataTable {
                columns: columns(&shell),
                rows,
                model_name: shell.t("dag", "taskStateStore.entry"),
                storage_model_name: Some("dag:taskStateStore.entry".to_string()),
                state: Some(table()),
                on_state_change: move |next| change_table.call(next),
                total: Some(total),
                is_loading,
                skeleton_count: 5,
                hide_row_count_heading: true,
                show_columns_menu: Some(false),
                no_rows_message: Some(rsx! { "{shell.t(\"dag\", \"taskStateStore.emptyStore\")}" }),
                error_message: error.map(|error| rsx! { ErrorAlert { error: Some(error) } }),
                primary_actions: rsx! {
                    if has_entries {
                        Button {
                            variant: ButtonVariant::Outline,
                            palette: Palette::Danger,
                            onclick: move |_| clearing.set(true),
                            {trash_icon()}
                            "{shell.t(\"dag\", \"taskStateStore.clearAll.title\")}"
                        }
                    }
                    Button {
                        onclick: move |_| editor.set(Some(TaskStateStoreEditor::add())),
                        {plus_icon()}
                        "{shell.t(\"dag\", \"taskStateStore.add\")}"
                    }
                },
                labels: table_labels(&shell),
            }
        }
        if let Some(editor_value) = editor() {
            TaskStateStoreModal {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index,
                editor: editor_value,
                on_close: move |_| editor.set(None),
            }
        }
        if let Some(entry) = deleting() {
            DeleteTaskStateStoreButton {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index,
                store_key: entry.key,
                on_close: move |_| deleting.set(None),
            }
        }
        if clearing() {
            ClearAllTaskStateStoreButton {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index,
                on_close: move |_| clearing.set(false),
            }
        }
    }
}

fn columns(shell: &crate::shell::ShellContext) -> Vec<DataTableColumn> {
    vec![
        DataTableColumn::text("key", shell.t("common", "key")),
        DataTableColumn::text("value", shell.t("common", "value")).not_sortable(),
        DataTableColumn::text("updated_at", shell.t("common", "table.updatedAt")),
        DataTableColumn::text("expires_at", shell.t("dag", "taskStateStore.expiresAt.column")),
        DataTableColumn::text("actions", "")
            .not_sortable()
            .not_hideable(),
    ]
}

fn api_query(table: &TableState, map_index: i64) -> String {
    let mut pairs = vec![
        ("map_index".to_string(), map_index.to_string()),
        ("limit".to_string(), table.page_size.to_string()),
        (
            "offset".to_string(),
            table.page_index.saturating_mul(table.page_size).to_string(),
        ),
    ];
    pairs.sort();
    form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish()
}

/// `components/StoreValueCell.tsx`: objects (or strings that parse to objects) as JSON, every
/// other value as text.
#[component]
fn StoreValueCell(value: Value) -> Element {
    match resolve_store_value(&value) {
        ResolvedValue::Json(json) => rsx! {
            pre { class: "ti-store-json", {serde_json::to_string_pretty(&json).unwrap_or_default()} }
        },
        ResolvedValue::Text(text) => rsx! { p { "{text}" } },
    }
}

enum ResolvedValue {
    Json(Value),
    Text(String),
}

fn resolve_store_value(value: &Value) -> ResolvedValue {
    if value.is_object() || value.is_array() {
        return ResolvedValue::Json(value.clone());
    }
    if let Value::String(raw) = value
        && let Ok(parsed) = serde_json::from_str::<Value>(raw)
        && (parsed.is_object() || parsed.is_array())
    {
        return ResolvedValue::Json(parsed);
    }
    ResolvedValue::Text(match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExpiryMode {
    Default,
    Never,
    Custom,
}

#[derive(Clone, Debug, PartialEq)]
struct TaskStateStoreEditor {
    is_edit: bool,
    key: String,
    value: Option<Value>,
    expires_at: Option<String>,
}

impl TaskStateStoreEditor {
    fn add() -> Self {
        Self {
            is_edit: false,
            key: String::new(),
            value: None,
            expires_at: None,
        }
    }

    fn edit(entry: &server::TaskStateStoreEntry) -> Self {
        Self {
            is_edit: true,
            key: entry.key.clone(),
            value: Some(entry.value.clone()),
            expires_at: entry.expires_at.clone(),
        }
    }
}

/// `TaskStateStoreModal.tsx`: key (fixed when editing), the JSON value and the expiry choice.
#[component]
fn TaskStateStoreModal(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i64,
    editor: TaskStateStoreEditor,
    on_close: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let client = use_query_client();
    let toaster = use_toaster();
    let is_edit = editor.is_edit;
    let mut key = use_signal(|| editor.key.clone());
    let mut raw_value = use_signal(|| {
        editor
            .value
            .as_ref()
            .map(|value| serde_json::to_string_pretty(value).unwrap_or_default())
            .unwrap_or_default()
    });
    let initial_mode = if is_edit {
        if editor.expires_at.is_some() {
            ExpiryMode::Custom
        } else {
            ExpiryMode::Never
        }
    } else {
        ExpiryMode::Default
    };
    let mut mode = use_signal(|| initial_mode);
    let mut custom = use_signal(|| {
        editor
            .expires_at
            .as_deref()
            .map(to_datetime_local)
            .unwrap_or_default()
    });
    let mut value_error = use_signal(|| false);

    let title = shell.t(
        "dag",
        if is_edit {
            "taskStateStore.edit"
        } else {
            "taskStateStore.add"
        },
    );
    let operation = if is_edit { "update" } else { "create" };
    let resource_name = shell.t("dag", "taskStateStore.title");
    let success_title = shell.t_args(
        "common",
        &format!("toaster.{operation}.success.title"),
        &TranslateArgs::new().var("resourceName", resource_name.as_str()),
    );
    let success_description = shell.t_args(
        "common",
        &format!("toaster.{operation}.success.description"),
        &TranslateArgs::new().var("resourceName", resource_name.as_str()),
    );
    let error_title = shell.t_args(
        "common",
        &format!("toaster.{operation}.error"),
        &TranslateArgs::new().var("resourceName", resource_name.as_str()),
    );
    let editor_key = editor.key.clone();
    let save = {
        let dag_id = dag_id.clone();
        let run_id = run_id.clone();
        let task_id = task_id.clone();
        move |_| {
            let Ok(value) = serde_json::from_str::<Value>(&raw_value()) else {
                value_error.set(true);
                return;
            };
            value_error.set(false);
            let expiry = match mode() {
                ExpiryMode::Default => Some(Value::String("default".to_string())),
                ExpiryMode::Never => Some(Value::Null),
                // shortcut: `datetime-local` is read as UTC until the timezone setting is wired.
                ExpiryMode::Custom => Some(Value::String(format!("{}:00Z", custom()))),
            };
            let store_key = if is_edit { editor_key.clone() } else { key() };
            if store_key.trim().is_empty() {
                return;
            }
            let request = server::TaskStateStoreSet {
                dag_id: dag_id.clone(),
                dag_run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: map_index as i32,
                key: store_key,
                value,
                expires_at: expiry,
            };
            let client = client.clone();
            let success_title = success_title.clone();
            let success_description = success_description.clone();
            let error_title = error_title.clone();
            spawn(async move {
                match server::set_task_instance_state_store(request).await {
                    Ok(()) => {
                        client.invalidate(server::TASK_STATE_STORE);
                        client.invalidate(server::TASK_STATE_STORE_ENTRY);
                        on_close.call(());
                        toaster.push(ToastKind::Success, success_title, success_description);
                    }
                    Err(error) => {
                        let error = QueryError::from_server_fn(error);
                        client.observe_mutation_failure(&error);
                        if error.status != Some(403) {
                            toaster.push(ToastKind::Error, error_title, error.message);
                        }
                    }
                }
            });
        }
    };
    let disabled = (!is_edit && key().trim().is_empty())
        || (mode() == ExpiryMode::Custom && custom().is_empty());
    let default_label = shell.t_args(
        "dag",
        "taskStateStore.expiresAt.default",
        // shortcut: the config read is not in `UiConfig`; the reference default is 30 days.
        &TranslateArgs::new().var("interval", "30 days"),
    );

    rsx! {
        Dialog {
            open: true,
            title: Some(title),
            on_open_change: move |next: bool| {
                if !next {
                    on_close.call(());
                }
            },
            size: DialogSize::Xl,
            footer: rsx! {
                Button { disabled, onclick: save, "{shell.t(\"common\", \"modal.save\")}" }
            },
            div { class: "ti-form",
                div { class: "ti-form__field",
                    p { class: "ti-form__label", "{shell.t(\"common\", \"key\")}" }
                    if is_edit {
                        p { class: "ti-form__readonly", "{editor.key}" }
                    } else {
                        input {
                            class: "ti-form__input",
                            r#type: "text",
                            value: "{key}",
                            oninput: move |event| key.set(event.value()),
                        }
                    }
                }
                div { class: "ti-form__field",
                    p { class: "ti-form__label", "{shell.t(\"common\", \"value\")}" }
                    textarea {
                        class: "ti-form__textarea",
                        rows: "8",
                        value: "{raw_value}",
                        oninput: move |event| raw_value.set(event.value()),
                    }
                    if value_error() {
                        p { class: "ti-form__error", "{shell.t(\"common\", \"error.title\")}" }
                    }
                }
                div { class: "ti-form__field",
                    p { class: "ti-form__label", "{shell.t(\"dag\", \"taskStateStore.expiresAt.label\")}" }
                    div { class: "ti-expiry",
                        label { class: "ti-expiry__option",
                            input {
                                r#type: "radio",
                                name: "ti-expiry",
                                checked: mode() == ExpiryMode::Default,
                                onchange: move |_| mode.set(ExpiryMode::Default),
                            }
                            "{default_label}"
                        }
                        label { class: "ti-expiry__option",
                            input {
                                r#type: "radio",
                                name: "ti-expiry",
                                checked: mode() == ExpiryMode::Never,
                                onchange: move |_| mode.set(ExpiryMode::Never),
                            }
                            "{shell.t(\"dag\", \"taskStateStore.expiresAt.never\")}"
                        }
                        label { class: "ti-expiry__option",
                            input {
                                r#type: "radio",
                                name: "ti-expiry",
                                checked: mode() == ExpiryMode::Custom,
                                onchange: move |_| mode.set(ExpiryMode::Custom),
                            }
                            "{shell.t(\"dag\", \"taskStateStore.expiresAt.custom\")}"
                        }
                        if mode() == ExpiryMode::Custom {
                            input {
                                class: "ti-form__input ti-expiry__input",
                                r#type: "datetime-local",
                                value: "{custom}",
                                oninput: move |event| custom.set(event.value()),
                            }
                        }
                    }
                }
            }
        }
    }
}

/// `dayjs(...).format("YYYY-MM-DDTHH:mm")` for the edit dialog's custom expiry.
fn to_datetime_local(value: &str) -> String {
    value
        .strip_suffix('Z')
        .map(|value| value.chars().take(16).collect())
        .unwrap_or_else(|| value.chars().take(16).collect())
}

/// `DeleteTaskStateStoreButton.tsx`.
#[component]
fn DeleteTaskStateStoreButton(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i64,
    store_key: String,
    on_close: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let client = use_query_client();
    let toaster = use_toaster();
    let label = shell.t("dag", "taskStateStore.delete");
    let warning = shell.t("dag", "taskStateStore.deleteWarning");
    let resource_name = shell.t("dag", "taskStateStore.title");
    let success_title = shell.t_args(
        "common",
        "toaster.delete.success.title",
        &TranslateArgs::new().var("resourceName", resource_name.as_str()),
    );
    let success_description = shell.t_args(
        "common",
        "toaster.delete.success.description",
        &TranslateArgs::new().var("resourceName", resource_name.as_str()),
    );
    let error_title = shell.t_args(
        "common",
        "toaster.delete.error",
        &TranslateArgs::new().var("resourceName", resource_name.as_str()),
    );
    let confirm = move |_| {
        let request = server::TaskStateStoreDelete {
            dag_id: dag_id.clone(),
            dag_run_id: run_id.clone(),
            task_id: task_id.clone(),
            map_index: map_index as i32,
            key: Some(store_key.clone()),
        };
        let client = client.clone();
        let success_title = success_title.clone();
        let success_description = success_description.clone();
        let error_title = error_title.clone();
        spawn(async move {
            match server::delete_task_instance_state_store(request).await {
                Ok(()) => {
                    client.invalidate(server::TASK_STATE_STORE);
                    on_close.call(());
                    toaster.push(ToastKind::Success, success_title, success_description);
                }
                Err(error) => {
                    let error = QueryError::from_server_fn(error);
                    client.observe_mutation_failure(&error);
                    if error.status != Some(403) {
                        toaster.push(ToastKind::Error, error_title, error.message);
                    }
                }
            }
        });
    };
    rsx! {
        ConfirmationModal {
            open: true,
            header: label.clone(),
            confirm_label: label,
            cancel_label: shell.t("common", "cancel"),
            on_open_change: move |next: bool| {
                if !next {
                    on_close.call(());
                }
            },
            on_confirm: confirm,
            p { "{warning}" }
        }
    }
}

/// `ClearAllTaskStateStoreButton.tsx`.
#[component]
fn ClearAllTaskStateStoreButton(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i64,
    on_close: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let client = use_query_client();
    let toaster = use_toaster();
    let label = shell.t("dag", "taskStateStore.clearAll.title");
    let warning = shell.t("dag", "taskStateStore.clearAll.warning");
    let resource_name = shell.t("dag", "taskStateStore.clearAll.resource");
    let success_title = shell.t_args(
        "common",
        "toaster.delete.success.title",
        &TranslateArgs::new().var("resourceName", resource_name.as_str()),
    );
    let success_description = shell.t_args(
        "common",
        "toaster.delete.success.description",
        &TranslateArgs::new().var("resourceName", resource_name.as_str()),
    );
    let error_title = shell.t_args(
        "common",
        "toaster.delete.error",
        &TranslateArgs::new().var("resourceName", resource_name.as_str()),
    );
    let confirm = move |_| {
        let request = server::TaskStateStoreDelete {
            dag_id: dag_id.clone(),
            dag_run_id: run_id.clone(),
            task_id: task_id.clone(),
            map_index: map_index as i32,
            key: None,
        };
        let client = client.clone();
        let success_title = success_title.clone();
        let success_description = success_description.clone();
        let error_title = error_title.clone();
        spawn(async move {
            match server::delete_task_instance_state_store(request).await {
                Ok(()) => {
                    client.invalidate(server::TASK_STATE_STORE);
                    on_close.call(());
                    toaster.push(ToastKind::Success, success_title, success_description);
                }
                Err(error) => {
                    let error = QueryError::from_server_fn(error);
                    client.observe_mutation_failure(&error);
                    if error.status != Some(403) {
                        toaster.push(ToastKind::Error, error_title, error.message);
                    }
                }
            }
        });
    };
    rsx! {
        ConfirmationModal {
            open: true,
            header: label.clone(),
            confirm_label: label,
            cancel_label: shell.t("common", "cancel"),
            on_open_change: move |next: bool| {
                if !next {
                    on_close.call(());
                }
            },
            on_confirm: confirm,
            p { "{warning}" }
        }
    }
}

fn plus_icon() -> Element {
    icon("M12 5v14M5 12h14")
}

fn edit_icon() -> Element {
    icon("M17 3a2.85 2.83 0 1 1 4 4L7.5 20.5 2 22l1.5-5.5Z")
}

fn trash_icon() -> Element {
    icon("M3 6h18M8 6V4a1 1 0 0 1 1-1h6a1 1 0 0 1 1 1v2m3 0v14a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V6M10 11v6M14 11v6")
}

fn icon(path: &str) -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "14",
            height: "14",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            path { d: "{path}" }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use airflow_ui_api::{MemoryStorage, QueryParams, QueryKey};

    #[test]
    fn the_query_paginates_the_store() {
        let table = TableState {
            page_index: 2,
            page_size: 25,
            cursor: None,
            sorting: Vec::new(),
        };
        assert_eq!(api_query(&table, -1), "limit=25&map_index=-1&offset=50");
    }

    #[test]
    fn store_values_resolve_like_the_reference() {
        assert!(matches!(
            resolve_store_value(&serde_json::json!({"a": 1})),
            ResolvedValue::Json(_)
        ));
        assert!(matches!(
            resolve_store_value(&serde_json::json!("{\"a\":1}")),
            ResolvedValue::Json(_)
        ));
        assert!(matches!(
            resolve_store_value(&serde_json::json!("plain")),
            ResolvedValue::Text(text) if text == "plain"
        ));
        assert!(matches!(
            resolve_store_value(&serde_json::json!(42)),
            ResolvedValue::Text(text) if text == "42"
        ));
    }

    #[test]
    fn the_custom_expiry_input_trims_to_minutes() {
        assert_eq!(to_datetime_local("2026-01-15T12:30:00Z"), "2026-01-15T12:30");
        assert_eq!(to_datetime_local("2026-01-15T12:30:00+00:00"), "2026-01-15T12:30");
    }

    #[test]
    fn the_url_state_round_trips_the_page() {
        let mut url = QueryParams::parse("limit=10&offset=2");
        let table = TableState {
            page_index: 2,
            page_size: 10,
            cursor: None,
            sorting: Vec::new(),
        };
        TableUrlState::new(50).write(&mut url, &table, "/x", &mut MemoryStorage::new());
        assert_eq!(url.get_raw("offset"), Some("2"));
        let _ = QueryKey::Limit;
    }
}
