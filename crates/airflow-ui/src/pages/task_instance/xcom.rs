//! RT-16: the task-instance XCom tab.
//!
//! Ports `pages/XCom/{XCom,XComEntry,XComFilters,XComModal,AddXComButton,EditXComButton,
//! DeleteXComButton}.tsx` (Apache Airflow 3.4.0) for the task-instance shape: the filtered list
//! (`key`, `timestamp`, `value`, actions), the filtered URL state, the per-entry value read, and
//! the add/edit/delete dialogs.
//!
//! Reads and writes go through `data::server_fns::task_instance` (native `airflow-api-core`).
//! Stand-ins: `JsonEditor` (Monaco) is a plain textarea; the value's expandable JSON tree is a
//! pretty/compact text block; the filter pills use the kit's nearest icon (no brackets glyph).

use airflow_ui_api::{QueryKey, TableState};
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::filters::presets::{
    delete_preset, has_preset_to_save, save_preset, toggle_default,
};
use airflow_ui_kit::filters::{FilterValue, FilterValues, apply_filter_values, read_filter_values};
use airflow_ui_kit::{
    ApiError, Button, ButtonSize, ButtonVariant, ConfirmationModal, DataTable, DataTableColumn,
    DataTableRow, Dialog, DialogSize, ErrorAlert, FilterBar, FilterConfig, FilterIcon, Palette,
    PresetFilter, PresetFiltersMenu, TableLabels, TableUrlState, Time, ToastKind,
};
use dioxus::prelude::*;
use serde_json::Value;

use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query, use_query_client};
use crate::data::server_fns::task_instance as server;
use crate::detail::query::{current_query, replace_url};
use crate::pages::runs::PageToaster;
use crate::shell::use_shell;

use super::details::CopyButton;

const KEY_PATTERN: &str = "key_pattern";

/// The tab. `fallback_page_limit` is the reference `[api] fallback_page_limit` page size.
#[component]
pub(crate) fn TaskInstanceXComTab(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i64,
    path: String,
    fallback_page_limit: usize,
) -> Element {
    let shell = use_shell();
    let filters = filter_configs(|namespace, key| shell.t(namespace, key));
    let initial_url = use_hook(current_query);
    let initial_table: TableState = TableUrlState::new(fallback_page_limit).read(
        &initial_url,
        &path,
        &airflow_ui_api::MemoryStorage::new(),
    );
    let mut table = use_signal(|| initial_table.clone());
    let mut values = use_signal(|| read_filter_values(&filters, &initial_url));
    let mut advanced = use_signal(|| initial_url.advanced_search(KEY_PATTERN).unwrap_or(false));
    let mut url = use_signal(|| initial_url.clone());
    let mut expanded = use_signal(|| false);
    let mut editor = use_signal(|| Option::<XComEditor>::None);
    let mut deleting = use_signal(|| Option::<server::TaskXComEntry>::None);

    let pairs = api_pairs(&table(), &values(), advanced());
    let query = form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish();
    let entries_query = use_query(
        server::xcom_entries_key(&dag_id, &run_id, &task_id, &query),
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
                    server::task_instance_xcom_entries(dag_id, run_id, task_id, query)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;

    let change_table = use_callback({
        let path = path.clone();
        move |next: TableState| {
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
        }
    });

    let filters_for_change = filters.clone();
    let change_filters = use_callback({
        let path = path.clone();
        move |next: FilterValues| {
        let mut next_table = table();
        next_table.page_index = 0;
        let mut next_url = url.peek().clone();
        apply_filter_values(&mut next_url, &filters_for_change, &next);
        TableUrlState::new(fallback_page_limit).write(
            &mut next_url,
            &next_table,
            &path,
            &mut airflow_ui_api::MemoryStorage::new(),
        );
        table.set(next_table);
        values.set(next);
        url.set(next_url.clone());
        replace_url(&path, &next_url);
        }
    });

    let change_advanced = use_callback({
        let path = path.clone();
        move |enabled: bool| {
        advanced.set(enabled);
        let mut next_url = url.peek().clone();
        next_url.set_advanced_search(QueryKey::KeyPattern.as_str(), enabled);
        url.set(next_url.clone());
        replace_url(&path, &next_url);
        }
    });

    // Preset filters: the reference menu is part of the filter bar. The store is in-memory until
    // the storage owner (FND-19) wires localStorage.
    // shortcut: session-only presets, wire them to localStorage with FND-19.
    let mut presets = use_signal(Vec::<PresetFilter>::new);
    let default_preset = use_signal(|| None::<String>);
    let preset_current = url();
    let filters_for_preset = filters.clone();
    let save_preset_filter = move |preset: PresetFilter| {
        let current = url.peek().clone();
        let mut next = presets();
        save_preset(&mut next, &preset.name, &current);
        presets.set(next);
    };
    let apply_preset_filter = {
        let path = path.clone();
        let filters = filters_for_preset.clone();
        move |preset: PresetFilter| {
            let next_url = preset.params();
            let next_table: TableState =
                TableUrlState::new(fallback_page_limit).read(
                    &next_url,
                    &path,
                    &airflow_ui_api::MemoryStorage::new(),
                );
            table.set(next_table);
            values.set(read_filter_values(&filters, &next_url));
            advanced.set(next_url.advanced_search(KEY_PATTERN).unwrap_or(false));
            url.set(next_url.clone());
            replace_url(&path, &next_url);
        }
    };
    let remove_preset_filter = {
        let mut presets = presets;
        let mut default_preset = default_preset;
        move |name: String| {
            let mut next = presets();
            let next_default = delete_preset(&mut next, default_preset.peek().as_deref(), &name);
            presets.set(next);
            default_preset.set(next_default);
        }
    };
    let pin_preset_filter = {
        let mut default_preset = default_preset;
        let path = path.clone();
        let filters = filters_for_preset.clone();
        move |name: String| {
            let next = toggle_default(default_preset.peek().as_deref(), &name);
            default_preset.set(next.clone());
            if let Some(preset) = next
                .as_deref()
                .and_then(|name| presets().into_iter().find(|preset| preset.name == name))
                && !has_preset_to_save(&url.peek())
            {
                let next_url = preset.params();
                let next_table: TableState =
                    TableUrlState::new(fallback_page_limit).read(
                        &next_url,
                        &path,
                        &airflow_ui_api::MemoryStorage::new(),
                    );
                table.set(next_table);
                values.set(read_filter_values(&filters, &next_url));
                advanced.set(next_url.advanced_search(KEY_PATTERN).unwrap_or(false));
                url.set(next_url.clone());
                replace_url(&path, &next_url);
            }
        }
    };

    let data = entries_query
        .data
        .clone()
        .unwrap_or(server::TaskXComCollection {
            xcom_entries: Vec::new(),
            total_entries: 0,
        });
    let total = data.total_entries.max(0) as usize;
    let timezone = shell.timezone();
    let rows: Vec<DataTableRow> = data
        .xcom_entries
        .iter()
        .map(|entry| {
            let entry = entry.clone();
            let key = entry.key.clone();
            let edit_entry = entry.clone();
            let delete_entry = entry.clone();
            DataTableRow::new(key.clone(), vec![
                rsx! { span { "{key}" } },
                rsx! { Time { datetime: entry.timestamp.clone(), timezone: timezone.clone() } },
                rsx! {
                    XComValue {
                        dag_id: dag_id.clone(),
                        run_id: run_id.clone(),
                        task_id: task_id.clone(),
                        map_index: entry.map_index,
                        xcom_key: entry.key.clone(),
                        open: expanded(),
                    }
                },
                rsx! {
                    div { class: "ti-row-actions",
                        Button {
                            variant: ButtonVariant::Ghost,
                            class: "airflow-icon-button",
                            aria_label: shell.t("browse", "xcom.edit.title"),
                            title: shell.t("browse", "xcom.edit.title"),
                            onclick: move |_| editor.set(Some(XComEditor::edit(&edit_entry))),
                            {edit_icon()}
                        }
                        Button {
                            variant: ButtonVariant::Ghost,
                            palette: Palette::Danger,
                            class: "airflow-icon-button",
                            aria_label: shell.t("browse", "xcom.delete.title"),
                            title: shell.t("browse", "xcom.delete.title"),
                            onclick: move |_| deleting.set(Some(delete_entry.clone())),
                            {trash_icon()}
                        }
                    }
                },
            ])
        })
        .collect();
    let is_loading = entries_query.is_loading();
    let error = entries_query.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message,
        detail: None,
    });
    let model_for_count = Callback::new(move |count: usize| {
        shell.t_args(
            "browse",
            "xcom.entry",
            &TranslateArgs::new().count(count as f64),
        )
    });
    let add_label = shell.t("browse", "xcom.add.title");

    rsx! {
        div { class: "ti-xcom-tab",
            DataTable {
                columns: columns(&shell),
                rows,
                model_name: shell.t("browse", "xcom.entry"),
                model_name_for_count: Some(model_for_count),
                model_name_no_count: Some(shell.t("browse", "xcom.entry_other")),
                state: Some(table()),
                on_state_change: move |next| change_table.call(next),
                total: Some(total),
                is_loading,
                skeleton_count: 5,
                error_message: error.map(|error| rsx! { ErrorAlert { error: Some(error) } }),
                filter_actions: rsx! {
                    FilterBar {
                        configs: filters.clone(),
                        initial_values: values(),
                        advanced_search: vec![(QueryKey::KeyPattern, advanced())],
                        on_advanced_search_change: move |(_, enabled)| change_advanced.call(enabled),
                        on_filters_change: move |next| change_filters.call(next),
                        labels: airflow_ui_kit::FilterBarLabels::default(),
                        preset_filters: rsx! {
                            PresetFiltersMenu {
                                presets: presets(),
                                default_preset: default_preset(),
                                current: preset_current.clone(),
                                on_save: save_preset_filter,
                                on_apply: apply_preset_filter,
                                on_delete: remove_preset_filter,
                                on_toggle_default: pin_preset_filter,
                            }
                        },
                    }
                },
                presentation_actions: rsx! {
                    if !is_loading && total > 0 {
                        div { class: "airflow-button-group",
                            Button {
                                size: ButtonSize::Sm,
                                variant: if expanded() { ButtonVariant::Solid } else { ButtonVariant::Outline },
                                class: "airflow-icon-button",
                                "data-testid": "expand-all-button",
                                aria_label: shell.t("common", "expandAllExtra"),
                                title: shell.t("common", "expandAllExtra"),
                                onclick: move |_| expanded.set(true),
                                {expand_icon()}
                            }
                            Button {
                                size: ButtonSize::Sm,
                                variant: if expanded() { ButtonVariant::Outline } else { ButtonVariant::Solid },
                                class: "airflow-icon-button",
                                "data-testid": "collapse-all-button",
                                aria_label: shell.t("common", "collapseAllExtra"),
                                title: shell.t("common", "collapseAllExtra"),
                                onclick: move |_| expanded.set(false),
                                {compress_icon()}
                            }
                        }
                    }
                },
                primary_actions: rsx! {
                    Button {
                        onclick: move |_| editor.set(Some(XComEditor::add(map_index as i32))),
                        {plus_icon()}
                        "{add_label}"
                    }
                },
                labels: TableLabels::default(),
            }
        }
        if let Some(editor_value) = editor() {
            XComModal {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                editor: editor_value,
                on_close: move |_| editor.set(None),
            }
        }
        if let Some(entry) = deleting() {
            DeleteXComButton {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                entry,
                on_close: move |_| deleting.set(None),
            }
        }
    }
}

fn columns(shell: &crate::shell::ShellContext) -> Vec<DataTableColumn> {
    vec![
        DataTableColumn::text("key", shell.t("browse", "xcom.columns.key")),
        DataTableColumn::text("timestamp", shell.t("browse", "xcom.columns.timestamp")),
        DataTableColumn::text("value", shell.t("browse", "xcom.columns.value")).not_sortable(),
        DataTableColumn::text("actions", "")
            .not_sortable()
            .not_hideable(),
    ]
}

/// `XComFilters.tsx`: the task-instance shape (Key, Logical Date, Run After, Map Index).
fn filter_configs(translate: impl Fn(&str, &str) -> String) -> Vec<FilterConfig> {
    vec![
        FilterConfig::advanced_text(QueryKey::KeyPattern, translate("admin", "columns.key"))
            .with_icon(FilterIcon::Search),
        FilterConfig::date_range(
            QueryKey::LogicalDateRange,
            translate("common", "logicalDate"),
            QueryKey::LogicalDateGte,
            QueryKey::LogicalDateLte,
        ),
        FilterConfig::date_range(
            QueryKey::RunAfterRange,
            translate("common", "dagRun.runAfter"),
            QueryKey::RunAfterGte,
            QueryKey::RunAfterLte,
        ),
        FilterConfig::number(QueryKey::MapIndex, translate("common", "mapIndex"))
            .with_min(-1.0),
    ]
}

/// The `GET …/xcomEntries` query of `XCom.tsx:226-260`.
fn api_pairs(table: &TableState, values: &FilterValues, advanced: bool) -> Vec<(String, String)> {
    let mut pairs = vec![
        ("limit".to_string(), table.page_size.to_string()),
        (
            "offset".to_string(),
            table.page_index.saturating_mul(table.page_size).to_string(),
        ),
        ("exclude_internal_keys".to_string(), "true".to_string()),
    ];
    if let Some(sort) = table.sorting.first() {
        pairs.push((
            "order_by".to_string(),
            format!("{}{}", if sort.desc { "-" } else { "" }, sort.id),
        ));
    }
    if let Some(FilterValue::Text(value)) = values.get(QueryKey::KeyPattern)
        && !value.is_empty()
    {
        pairs.push((
            (if advanced {
                "xcom_key_pattern"
            } else {
                "xcom_key_prefix_pattern"
            })
            .to_string(),
            value.clone(),
        ));
    }
    for (key, start_key, end_key) in [
        (
            QueryKey::LogicalDateRange,
            "logical_date_gte",
            "logical_date_lte",
        ),
        (QueryKey::RunAfterRange, "run_after_gte", "run_after_lte"),
    ] {
        if let Some(FilterValue::DateRange(range)) = values.get(key) {
            if let Some(value) = range.start_date.as_ref().filter(|value| !value.is_empty()) {
                pairs.push((start_key.to_string(), value.clone()));
            }
            if let Some(value) = range.end_date.as_ref().filter(|value| !value.is_empty()) {
                pairs.push((end_key.to_string(), value.clone()));
            }
        }
    }
    if let Some(value) = values.get(QueryKey::MapIndex) {
        let index = match value {
            FilterValue::Number(number) => Some(*number as i64),
            FilterValue::Text(text) => text.parse::<i64>().ok(),
            _ => None,
        };
        if let Some(index) = index {
            pairs.push(("map_index".to_string(), index.to_string()));
        }
    }
    pairs
}

/// The per-entry value read (`XComEntry.tsx`): text or a compact/pretty JSON block, plus a copy
/// control; a refused read becomes the reference's status marker.
#[component]
fn XComValue(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i32,
    xcom_key: String,
    open: bool,
) -> Element {
    let value_query = use_query(
        server::xcom_entry_key(&dag_id, &run_id, &task_id, &xcom_key, map_index),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let task_id = task_id.clone();
            let xcom_key = xcom_key.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let task_id = task_id.clone();
                let xcom_key = xcom_key.clone();
                async move {
                    server::task_instance_xcom_entry(dag_id, run_id, task_id, xcom_key, map_index)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    if value_query.is_loading() {
        return rsx! {
            span { class: "airflow-skeleton", "data-testid": "skeleton", style: "display:inline-block;height:10px;width:200px" }
        };
    }
    if let Some(error) = value_query.error.as_ref() {
        return rsx! {
            span { class: "ti-xcom-error", "data-testid": "xcom-entry-error",
                "{error.status.unwrap_or(0)}"
            }
        };
    }
    let Some(detail) = value_query.data.as_ref() else {
        return rsx! {};
    };
    let value = &detail.value;
    let formatted = if value.is_string() {
        value.as_str().unwrap_or_default().to_string()
    } else if open {
        serde_json::to_string_pretty(value).unwrap_or_default()
    } else {
        serde_json::to_string(value).unwrap_or_default()
    };
    rsx! {
        div { class: "ti-xcom-value", "data-testid": "xcom-value",
            p { class: "ti-xcom-value__text", "{formatted}" }
            if !value.is_null() {
                // XComEntry.tsx wraps the clipboard trigger in `ClipboardRoot`; the extra box is
                // what gives the value and the copy icon their separate text lines.
                div { CopyButton { value: formatted } }
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
struct XComEditor {
    is_edit: bool,
    key: String,
    map_index: i32,
}

impl XComEditor {
    fn add(map_index: i32) -> Self {
        Self {
            is_edit: false,
            key: String::new(),
            map_index,
        }
    }

    fn edit(entry: &server::TaskXComEntry) -> Self {
        Self {
            is_edit: true,
            key: entry.key.clone(),
            map_index: entry.map_index,
        }
    }
}

enum XComSave {
    Create(server::TaskXComCreate),
    Update(server::TaskXComUpdate),
}

/// `XComModal.tsx`: key (fixed when editing) and the JSON value.
#[component]
fn XComModal(
    dag_id: String,
    run_id: String,
    task_id: String,
    editor: XComEditor,
    on_close: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let client = use_query_client();
    let is_edit = editor.is_edit;
    let mut key = use_signal(|| editor.key.clone());
    let mut raw_value = use_signal(String::new);
    let mut loaded = use_signal(|| !is_edit);
    let mut value_error = use_signal(|| false);

    // The edit dialog reads the stored value (`XComModal.tsx:83-91`); the key is fixed.
    let entry_query = use_query(
        server::xcom_entry_key(&dag_id, &run_id, &task_id, &editor.key, editor.map_index),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let task_id = task_id.clone();
            let editor_key = editor.key.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let task_id = task_id.clone();
                let editor_key = editor_key.clone();
                async move {
                    server::task_instance_xcom_entry(
                        dag_id,
                        run_id,
                        task_id,
                        editor_key,
                        editor.map_index,
                    )
                    .await
                    .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: is_edit,
            ..QueryOptions::default()
        },
    )?;
    if is_edit
        && !loaded()
        && let Some(detail) = entry_query.data.as_ref()
    {
        raw_value.set(
            serde_json::to_string_pretty(&detail.value).unwrap_or_else(|_| "null".to_string()),
        );
        loaded.set(true);
    }

    let title = shell.t(
        "browse",
        if is_edit {
            "xcom.edit.title"
        } else {
            "xcom.add.title"
        },
    );
    let operation = if is_edit { "edit" } else { "add" };
    let success_title = shell.t("browse", &format!("xcom.{operation}.successTitle"));
    let success_description = shell.t("browse", &format!("xcom.{operation}.success"));
    let error_title = shell.t("browse", &format!("xcom.{operation}.errorTitle"));
    let error_description = shell.t("browse", &format!("xcom.{operation}.error"));
    let editor_key = editor.key.clone();
    let editor_map_index = editor.map_index;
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
            let request = if is_edit {
                XComSave::Update(server::TaskXComUpdate {
                    dag_id: dag_id.clone(),
                    dag_run_id: run_id.clone(),
                    task_id: task_id.clone(),
                    map_index: editor_map_index,
                    key: editor_key.clone(),
                    value,
                })
            } else {
                let key = key();
                if key.trim().is_empty() {
                    return;
                }
                XComSave::Create(server::TaskXComCreate {
                    dag_id: dag_id.clone(),
                    dag_run_id: run_id.clone(),
                    task_id: task_id.clone(),
                    map_index: editor_map_index,
                    key,
                    value,
                })
            };
            let client = client.clone();
            let success_title = success_title.clone();
            let success_description = success_description.clone();
            let error_title = error_title.clone();
            let error_description = error_description.clone();
            spawn(async move {
                let result = match request {
                    XComSave::Create(request) => {
                        server::create_task_instance_xcom(request).await.map(|_| ())
                    }
                    XComSave::Update(request) => {
                        server::update_task_instance_xcom(request).await.map(|_| ())
                    }
                };
                match result {
                    Ok(()) => {
                        client.invalidate(server::TASK_INSTANCE_XCOM);
                        client.invalidate(server::TASK_INSTANCE_XCOM_ENTRY);
                        on_close.call(());
                        push_toast(ToastKind::Success, success_title, success_description);
                    }
                    Err(_) => push_toast(ToastKind::Error, error_title, error_description),
                }
            });
        }
    };
    let disabled = !loaded() || (!is_edit && key().trim().is_empty());

    rsx! {
        Dialog {
            open: true,
            title: Some(title),
            on_open_change: move |next: bool| {
                if !next {
                    on_close.call(());
                }
            },
            size: DialogSize::Lg,
            footer: rsx! {
                Button { disabled, onclick: save, "{shell.t(\"common\", \"modal.save\")}" }
            },
            div { class: "ti-form",
                div { class: "ti-form__field",
                    p { class: "ti-form__label", "{shell.t(\"browse\", \"xcom.key\")}" }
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
                    p { class: "ti-form__label", "{shell.t(\"browse\", \"xcom.value\")}" }
                    textarea {
                        class: "ti-form__textarea",
                        rows: "10",
                        value: "{raw_value}",
                        oninput: move |event| raw_value.set(event.value()),
                    }
                    if value_error() {
                        p { class: "ti-form__error", "{shell.t(\"common\", \"error.title\")}" }
                    }
                }
            }
        }
    }
}

/// `DeleteXComButton.tsx`: the confirmation and the delete write.
#[component]
fn DeleteXComButton(
    dag_id: String,
    run_id: String,
    task_id: String,
    entry: server::TaskXComEntry,
    on_close: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let client = use_query_client();
    let label = shell.t("browse", "xcom.delete.title");
    let warning = shell.t("browse", "xcom.delete.warning");
    let success_title = shell.t("browse", "xcom.delete.successTitle");
    let success_description = shell.t("browse", "xcom.delete.success");
    let error_title = shell.t("browse", "xcom.delete.errorTitle");
    let error_description = shell.t("browse", "xcom.delete.error");
    let confirm = move |_| {
        let request = server::TaskXComDelete {
            dag_id: dag_id.clone(),
            dag_run_id: run_id.clone(),
            task_id: task_id.clone(),
            map_index: entry.map_index,
            key: entry.key.clone(),
        };
        let client = client.clone();
        let success_title = success_title.clone();
        let success_description = success_description.clone();
        let error_title = error_title.clone();
        let error_description = error_description.clone();
        spawn(async move {
            match server::delete_task_instance_xcom(request).await {
                Ok(()) => {
                    client.invalidate(server::TASK_INSTANCE_XCOM);
                    on_close.call(());
                    push_toast(ToastKind::Success, success_title, success_description);
                }
                Err(_) => push_toast(ToastKind::Error, error_title, error_description),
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

fn push_toast(kind: ToastKind, title: String, description: String) {
    let toaster = try_consume_context::<PageToaster>().unwrap_or_else(PageToaster::new);
    toaster.push(kind, title, description);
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

fn expand_icon() -> Element {
    fill_icon("M4 20h16v2H4zM4 2h16v2H4zm9 7h3l-4-4-4 4h3v6H8l4 4 4-4h-3z")
}

fn compress_icon() -> Element {
    fill_icon("M8 19h3v3h2v-3h3l-4-4zm8-15h-3V1h-2v3H8l4 4zM4 9v2h16V9zM4 12h16v2H4z")
}

fn fill_icon(path: &str) -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "14",
            height: "14",
            view_box: "0 0 24 24",
            fill: "currentColor",
            "aria-hidden": "true",
            "focusable": "false",
            path { d: "{path}" }
        }
    }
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
    use airflow_ui_api::{MemoryStorage, QueryParams, Sort};
    use airflow_ui_kit::filters::DateRangeValue;

    #[test]
    fn the_query_matches_the_reference_xcom_params() {
        let table = TableState {
            page_index: 1,
            page_size: 25,
            cursor: None,
            sorting: vec![Sort {
                id: "key".into(),
                desc: true,
            }],
        };
        let values = FilterValues::from_entries([
            (QueryKey::KeyPattern, FilterValue::text("return")),
            (
                QueryKey::LogicalDateRange,
                FilterValue::DateRange(DateRangeValue::new(
                    Some("2026-01-15T00:00:00Z".into()),
                    None,
                )),
            ),
            (QueryKey::MapIndex, FilterValue::number(-1.0)),
        ]);
        let pairs = api_pairs(&table, &values, true);
        assert!(pairs.contains(&("limit".into(), "25".into())));
        assert!(pairs.contains(&("offset".into(), "25".into())));
        assert!(pairs.contains(&("exclude_internal_keys".into(), "true".into())));
        assert!(pairs.contains(&("order_by".into(), "-key".into())));
        assert!(pairs.contains(&("xcom_key_pattern".into(), "return".into())));
        assert!(pairs.contains(&("logical_date_gte".into(), "2026-01-15T00:00:00Z".into())));
        assert!(pairs.contains(&("map_index".into(), "-1".into())));
    }

    #[test]
    fn a_prefix_search_uses_the_prefix_key() {
        let values = FilterValues::from_entries([(
            QueryKey::KeyPattern,
            FilterValue::text("return"),
        )]);
        let pairs = api_pairs(
            &TableState {
                page_index: 0,
                page_size: 50,
                cursor: None,
                sorting: Vec::new(),
            },
            &values,
            false,
        );
        assert!(pairs.contains(&("xcom_key_prefix_pattern".into(), "return".into())));
        assert!(!pairs.iter().any(|(key, _)| key == "xcom_key_pattern"));
    }

    #[test]
    fn the_filter_bar_keeps_the_reference_order() {
        let keys: Vec<QueryKey> = filter_configs(|_, key| key.to_string())
            .iter()
            .map(|config| config.key)
            .collect();
        assert_eq!(
            keys,
            [
                QueryKey::KeyPattern,
                QueryKey::LogicalDateRange,
                QueryKey::RunAfterRange,
                QueryKey::MapIndex,
            ]
        );
    }

    #[test]
    fn the_url_round_trips_the_table_keys() {
        let mut url = QueryParams::parse("unrelated=1");
        let table = TableState {
            page_index: 2,
            page_size: 10,
            cursor: None,
            sorting: vec![Sort {
                id: "timestamp".into(),
                desc: false,
            }],
        };
        TableUrlState::new(50).write(&mut url, &table, "/x", &mut MemoryStorage::new());
        assert_eq!(url.get_raw("offset"), Some("2"));
        assert_eq!(url.get_raw("limit"), Some("10"));
        assert_eq!(url.get_raw("unrelated"), Some("1"));
    }
}
