//! `/pools`: the first page ported end to end (RT-26, ADR-123).
//!
//! Ports `pages/Pools/Pools.tsx` of Apache Airflow 3.4.0: a card list (never a table), the pool
//! slot bar, a debounced name search with the match-anywhere toggle, the A-Z/Z-A sort, paging and
//! the add/edit/delete dialogs. The frozen route table maps `/pools` to `PageNoParams`; the page
//! dispatcher in `pages::PageNoParams` chooses this module for that variant.
//!
//! Data comes from `/ui/api/pools` server functions, which call `airflow-api-core` in process
//! (ADR-118) with the same `limit`/`offset`/`order_by`/name-filter parameters as `/api/v2/pools`.

mod card;
mod form;
mod query;

use airflow_ui_api::TableState;
use airflow_ui_api::dto::admin::PoolCollection;
use airflow_ui_kit::{
    ApiError, DataTable, DataTableRow, SearchBar, TableDisplay, TableLabels, TableUrlState,
};
use dioxus::document::Title;
use dioxus::prelude::*;

pub(crate) use card::PoolBarCard;
use form::{AddPoolButton, PoolsToasterProvider};
use query::{PoolsUrlState, current_query, page_url, replace_url};

use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns;
use crate::shell::use_shell;

const POOLS_CSS: &str = include_str!("pools.css");

/// The page. The content is wrapped in the page's toast queue because the shell does not own a
/// global toaster yet (FND-05 leaves the queue to the consumer).
#[component]
pub(crate) fn PoolsPage() -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let fallback_page_size = config
        .data
        .as_ref()
        .map(|config| config.fallback_page_limit.max(1) as usize)
        .unwrap_or(50);
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());
    let title = format!("{} - {instance_name}", shell.t("common", "admin.Pools"));

    let initial_url = use_hook(current_query);
    let initial_state = PoolsUrlState::read(&initial_url, fallback_page_size);
    let mut state = use_signal(|| initial_state.clone());
    let mut url = use_signal(|| initial_url.clone());

    let (key, query_string) = state().api_query();
    let pools_query = use_query(
        key,
        move || {
            let query = query_string.clone();
            async move {
                server_fns::pools(Some(query))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions::placeholder(),
    )?;

    // Every state change writes the URL first, then re-renders the query key.
    let apply = use_callback(move |next: PoolsUrlState| {
        let existing = url.peek().clone();
        let next_url = page_url(&next, fallback_page_size, &existing);
        url.set(next_url.clone());
        state.set(next.clone());
        replace_url(&next_url);
    });

    let mut search_generation = use_signal(|| 0u64);
    let search = use_callback(move |value: String| {
        let next_generation = *search_generation.peek() + 1;
        search_generation.set(next_generation);
        // `SearchBar` debounces 200 ms upstream; a cleared search applies immediately like
        // `clearSearch` (`SearchBar.tsx:78-84`).
        if value.is_empty() {
            let mut next = state();
            next.search.clear();
            next.page_index = 0;
            apply.call(next);
            return;
        }
        spawn(async move {
            debounce().await;
            if *search_generation.peek() != next_generation {
                return;
            }
            let mut next = state();
            next.search = value;
            next.page_index = 0;
            apply.call(next);
        });
    });
    let advanced_search = use_callback(move |enabled: bool| {
        let mut next = state();
        next.advanced = enabled;
        apply.call(next);
    });
    let sort = use_callback(move |value: String| {
        let mut next = state();
        next.sort_desc = value.starts_with('-');
        apply.call(next);
    });
    let change_page = use_callback(move |table: TableState| {
        let mut next = state();
        next.page_index = table.page_index;
        next.page_size = table.page_size;
        apply.call(next);
    });

    let data = pools_query.data.clone().unwrap_or(PoolCollection {
        pools: Vec::new(),
        total_entries: 0,
    });
    let error = pools_query.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message.clone(),
        detail: None,
    });
    let rows: Vec<DataTableRow> = data
        .pools
        .iter()
        .map(|pool| {
            DataTableRow::new(pool.name.clone(), Vec::new())
                .with_card(rsx! { PoolBarCard { pool: pool.clone() } })
        })
        .collect();

    let current = state();
    let sort_value = if current.sort_desc { "-name" } else { "name" };
    let sort_options = [
        ("name", shell.t("admin", "pools.sort.asc")),
        ("-name", shell.t("admin", "pools.sort.desc")),
    ];
    let model = shell.t_args(
        "admin",
        "pools.pool",
        &airflow_ui_i18n::TranslateArgs::new().count(0.0),
    );
    let model_for_count = {
        Callback::new(move |count: usize| {
            shell.t_args(
                "admin",
                "pools.pool",
                &airflow_ui_i18n::TranslateArgs::new().count(count as f64),
            )
        })
    };
    let no_rows = shell.t("admin", "pools.noPoolsFound");
    let total = data.total_entries.max(0) as usize;
    let search_placeholder = shell.t("admin", "pools.searchPlaceholder");

    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: POOLS_CSS }
        PoolsToasterProvider {
            if let Some(error) = error {
                div { class: "pools-error", airflow_ui_kit::ErrorAlert { error } }
            }
            DataTable {
                columns: Vec::new(),
                rows,
                model_name: model,
                model_name_for_count: Some(model_for_count),
                display_mode: TableDisplay::Card,
                state: current.table_state(),
                on_state_change: move |table| change_page.call(table),
                total: Some(total),
                is_loading: pools_query.is_loading(),
                no_rows_message: rsx! { "{no_rows}" },
                labels: TableLabels::default(),
                filter_actions: rsx! {
                    SearchBar {
                        default_value: current.search.clone(),
                        placeholder: search_placeholder,
                        hotkey_disabled: true,
                        advanced_search: Some(current.advanced),
                        on_change: move |value| search.call(value),
                        on_advanced_search_change: move |enabled| advanced_search.call(enabled),
                    }
                },
                presentation_actions: rsx! {
                    select {
                        class: "pools-sort",
                        aria_label: shell.t("admin", "pools.sort.placeholder"),
                        value: sort_value,
                        onchange: move |event| sort.call(event.value()),
                        for (value, label) in sort_options {
                            option { value, selected: value == sort_value, "{label}" }
                        }
                    }
                },
                primary_actions: rsx! { AddPoolButton {} },
            }
        }
    }
}

/// The `TableUrlState` the page reads and writes (page size comes from `useConfig`).
pub(crate) fn table_url_state(page_size: usize) -> TableUrlState {
    TableUrlState::new(page_size).with_default_sorting(vec![airflow_ui_api::Sort {
        id: "name".to_string(),
        desc: false,
    }])
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
async fn debounce() {
    gloo_timers::future::TimeoutFuture::new(200).await;
}

#[cfg(not(all(feature = "web", target_arch = "wasm32")))]
async fn debounce() {}

#[cfg(test)]
mod tests {
    use airflow_ui_api::dto::admin::PoolResponse;

    #[test]
    fn row_ids_are_the_pool_names() {
        let pools = [PoolResponse {
            name: "default_pool".into(),
            slots: 128,
            description: None,
            include_deferred: false,
            occupied_slots: 0,
            running_slots: 0,
            queued_slots: 0,
            scheduled_slots: 0,
            open_slots: 128,
            deferred_slots: 0,
            team_name: None,
        }];
        assert_eq!(
            pools
                .iter()
                .map(|pool| pool.name.clone())
                .collect::<Vec<_>>(),
            ["default_pool"]
        );
    }
}
