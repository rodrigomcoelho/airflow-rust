//! RT-16: the task-instance XCom tab.
//!
//! Ports `pages/XCom/{XCom,XComEntry,XComFilters,XComModal,AddXComButton,EditXComButton,
//! DeleteXComButton}.tsx` (Apache Airflow 3.4.0) for the task-instance shape: the filtered list
//! (`key`, `timestamp`, `value`, actions), the filtered URL state, and the add/edit/delete
//! actions. The value cell and the dialogs live in `pages/xcoms/shared` (RT-30); this tab keeps
//! its original text value cell (`preview: false`).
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
    ApiError, Button, ButtonSize, ButtonVariant, DataTable, DataTableColumn, DataTableRow,
    ErrorAlert, FilterBar, FilterConfig, FilterIcon, Palette, PresetFilter, PresetFiltersMenu,
    TableUrlState, Time,
};
use dioxus::prelude::*;

use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns::task_instance as server;
use crate::detail::query::{current_query, replace_url};
use crate::pages::xcoms::shared::{
    DeleteXComButton, XComEditor, XComModal, XComValue, compress_icon, edit_icon, expand_icon,
    plus_icon, trash_icon,
};
use crate::shell::{filter_bar_labels, table_labels, use_shell};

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
                        labels: filter_bar_labels(&shell),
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
                labels: table_labels(&shell),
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
        DataTableColumn::text("Value", shell.t("browse", "xcom.columns.value")).not_sortable(),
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
