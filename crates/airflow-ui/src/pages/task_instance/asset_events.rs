//! RT-18: the task-instance Asset Events tab.
//!
//! Ports `pages/TaskInstance/AssetEvents.tsx` over `components/Assets/AssetEvents.tsx` (Apache
//! Airflow 3.4.0): the name search, the card list of the events the task instance produced, the
//! created-run links and the newest/oldest sort.
//!
//! The table state and the search live in the URL (`offset`, `limit`, `sort`, `name_pattern`,
//! `advanced_search=name_pattern`); the read is `GET /api/v2/assets/events` narrowed to the
//! instance's `source_*` coordinates through `data::server_fns::task_instance`.

use airflow_ui_api::{QueryKey, Sort, TableState};
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{
    ApiError, DataTable, DataTableColumn, DataTableRow, ErrorAlert, SearchBar, StateBadge,
    TableDisplay, TableUrlState, format_number,
};
use dioxus::prelude::*;

use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns::dag::AssetEventCollection;
use crate::data::server_fns::task_instance as server;
use crate::detail::query::{current_query, replace_url};
use crate::pages::asset::events::{database_icon, AssetEventCard, SortMenu};
use crate::shell::{table_labels, use_shell};

const NAME_PATTERN: &str = "name_pattern";

/// The tab.
#[component]
pub(crate) fn TaskInstanceAssetEventsTab(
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
    let mut search = use_signal(|| initial_url.get(QueryKey::NamePattern).unwrap_or_default().to_string());
    let mut advanced = use_signal(|| initial_url.advanced_search(NAME_PATTERN).unwrap_or(false));
    let mut url = use_signal(|| initial_url.clone());

    let query = api_query(
        &table(),
        &search(),
        advanced(),
        &dag_id,
        &run_id,
        &task_id,
        map_index,
    );
    let events_query = use_query(
        server::asset_events_key(&dag_id, &run_id, &task_id, &query),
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
                    server::task_instance_asset_events(dag_id, run_id, task_id, query)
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

    let change_search = use_callback({
        let path = path.clone();
        move |value: String| {
        search.set(value.clone());
        let mut next_table = table();
        next_table.page_index = 0;
        let mut next_url = url.peek().clone();
        if value.is_empty() {
            next_url.remove(QueryKey::NamePattern);
        } else {
            next_url.set(QueryKey::NamePattern, value);
        }
        next_url.remove(QueryKey::Offset);
        TableUrlState::new(fallback_page_limit).write(
            &mut next_url,
            &next_table,
            &path,
            &mut airflow_ui_api::MemoryStorage::new(),
        );
        table.set(next_table);
        url.set(next_url.clone());
        replace_url(&path, &next_url);
        }
    });

    let change_advanced = use_callback({
        let path = path.clone();
        move |enabled: bool| {
        advanced.set(enabled);
        let mut next_url = url.peek().clone();
        next_url.set_advanced_search(QueryKey::NamePattern.as_str(), enabled);
        url.set(next_url.clone());
        replace_url(&path, &next_url);
        }
    });

    let sort = table()
        .sorting
        .first()
        .map(|sort| format!("{}{}", if sort.desc { "-" } else { "" }, sort.id))
        .unwrap_or_else(|| "-timestamp".to_string());
    let set_order = use_callback(move |order: String| {
        let desc = order.starts_with('-');
        let mut next = table();
        next.sorting = vec![Sort {
            id: order.trim_start_matches('-').to_string(),
            desc,
        }];
        next.page_index = 0;
        change_table.call(next);
    });

    let data = events_query.data.clone().unwrap_or(AssetEventCollection {
        asset_events: Vec::new(),
        total_entries: 0,
    });
    let total = data.total_entries.max(0) as usize;
    let timezone = shell.timezone();
    let rows: Vec<DataTableRow> = data
        .asset_events
        .iter()
        .map(|event| {
            DataTableRow::new(event.id.to_string(), Vec::new()).with_card(rsx! {
                AssetEventCard {
                    row: event.clone(),
                    timezone: timezone.clone(),
                    show_asset: true,
                }
            })
        })
        .collect();
    let is_loading = events_query.is_loading();
    let error = events_query.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message,
        detail: None,
    });
    let title = shell.t_args(
        "common",
        "createdAssetEvent",
        &TranslateArgs::new().count(data.total_entries as f64),
    );
    let model_name = shell.t_args(
        "common",
        "assetEvent",
        &TranslateArgs::new().count(data.total_entries as f64),
    );
    let placeholder = shell.t("assets", "searchPlaceholder");
    let clear_label = shell.t("dags", "search.clear");

    rsx! {
        div { class: "ti-asset-events",
            div { class: "ti-asset-events__search",
                SearchBar {
                    default_value: search(),
                    placeholder,
                    hotkey_disabled: true,
                    clear_label,
                    advanced_search: Some(advanced()),
                    on_change: move |value| change_search.call(value),
                    on_advanced_search_change: move |enabled| change_advanced.call(enabled),
                }
            }
            div { class: "asset-events-tab",
                div { class: "asset-events-body",
                    DataTable {
                        columns: Vec::<DataTableColumn>::new(),
                        rows,
                        model_name,
                        display_mode: TableDisplay::Card,
                        state: Some(table()),
                        on_state_change: move |next| change_table.call(next),
                        total: Some(total),
                        is_loading,
                        skeleton_count: 5,
                        hide_row_count_heading: true,
                        show_columns_menu: Some(false),
                        error_message: error.map(|error| rsx! { ErrorAlert { error: Some(error) } }),
                        no_rows_message: Some(rsx! { "{shell.t(\"dashboard\", \"noAssetEvents\")}" }),
                        heading_extra: rsx! {
                            div { class: "asset-events-heading",
                                StateBadge {
                                    palette: Some(airflow_ui_kit::Palette::Brand),
                                    size: airflow_ui_kit::BadgeSize::Md,
                                    show_icon: false,
                                    children: rsx! {
                                        {database_icon()}
                                        "{format_number(total)}"
                                    },
                                }
                                h2 { class: "asset-events-title", "{title}" }
                            }
                        },
                        presentation_actions: rsx! {
                            SortMenu { sort: sort.clone(), on_change: move |order| set_order.call(order) }
                        },
                        labels: table_labels(&shell),
                    }
                }
            }
        }
    }
}

/// The `GET /api/v2/assets/events` query of `TaskInstance/AssetEvents.tsx:57-72`.
fn api_query(
    table: &TableState,
    search: &str,
    advanced: bool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i64,
) -> String {
    let order_by = table
        .sorting
        .first()
        .map(|sort| format!("{}{}", if sort.desc { "-" } else { "" }, sort.id))
        .unwrap_or_else(|| "-timestamp".to_string());
    let mut pairs = vec![
        ("limit".to_string(), table.page_size.to_string()),
        (
            "offset".to_string(),
            table.page_index.saturating_mul(table.page_size).to_string(),
        ),
        ("order_by".to_string(), order_by),
        ("source_dag_id".to_string(), dag_id.to_string()),
        ("source_run_id".to_string(), run_id.to_string()),
        ("source_task_id".to_string(), task_id.to_string()),
        ("source_map_index".to_string(), map_index.to_string()),
    ];
    if !search.is_empty() {
        pairs.push((
            (if advanced {
                "name_pattern"
            } else {
                "name_prefix_pattern"
            })
            .to_string(),
            search.to_string(),
        ));
    }
    form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_query_carries_the_source_coordinates_and_default_sort() {
        let table = TableState {
            page_index: 1,
            page_size: 25,
            cursor: None,
            sorting: Vec::new(),
        };
        let query = api_query(&table, "", false, "dag", "run", "task", -1);
        assert!(query.contains("limit=25"));
        assert!(query.contains("offset=25"));
        assert!(query.contains("order_by=-timestamp"));
        assert!(query.contains("source_dag_id=dag"));
        assert!(query.contains("source_run_id=run"));
        assert!(query.contains("source_task_id=task"));
        assert!(query.contains("source_map_index=-1"));
        assert!(!query.contains("name_pattern"));
    }

    #[test]
    fn the_search_switches_between_match_and_prefix_keys() {
        let table = TableState {
            page_index: 0,
            page_size: 50,
            cursor: None,
            sorting: Vec::new(),
        };
        assert!(
            api_query(&table, "orders", false, "d", "r", "t", -1).contains("name_prefix_pattern=orders")
        );
        assert!(
            api_query(&table, "orders", true, "d", "r", "t", -1).contains("name_pattern=orders")
        );
    }
}
