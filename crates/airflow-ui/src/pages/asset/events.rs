//! The asset events tab (`pages/Asset/AssetEvents.tsx` and `components/Assets/{AssetEvents,
//! AssetEvent,TriggeredRuns}.tsx`).
//!
//! The tab is the reference card list: one card per event with the timestamp, the source (the
//! producing task's Dag or the API/Trigger marker), the runs the event created and the leftover
//! `extra` JSON. The filter bar owns the event date range, `dag_id` and `task_id`, and the sort
//! select switches the newest/oldest order.

use airflow_ui_api::QueryKey;
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::filters::{apply_filter_values, read_filter_values};
use airflow_ui_kit::filters::presets::{
    delete_preset, has_preset_to_save, save_preset, toggle_default,
};
use airflow_ui_kit::{
    ApiError, BadgeSize, DataTable, DataTableColumn, DataTableRow, ErrorAlert, FilterBar,
    FilterConfig, FilterIcon, Palette, PresetFilter, PresetFiltersMenu, StateBadge, TableDisplay,
    Time,
};
use dioxus::prelude::*;

use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns::asset as asset_api;
use crate::data::server_fns::dag::AssetEventCollection;
use crate::data::server_fns::{AssetEventDagRun, AssetEventRow};
use crate::shell::{filter_bar_labels, table_labels, use_shell};

use super::query::{AssetEventsUrlState, current_query, push_url, replace_url};

/// The events tab; `path` is the tab's URL, used to read and write the query string.
#[component]
pub(crate) fn AssetEventsTab(asset_id: String, path: String) -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let fallback_page_size = config
        .data
        .as_ref()
        .map(|config| config.fallback_page_limit.max(1) as usize)
        .unwrap_or(50);

    let initial_url = use_hook(current_query);
    let initial = AssetEventsUrlState::read(&initial_url, fallback_page_size, &path);
    let mut state = use_signal(|| initial.clone());
    let mut url = use_signal(|| initial_url.clone());

    let (key, query_string) = state().api_query(&asset_id);
    let events_query = use_query(
        key,
        move || {
            let query = query_string.clone();
            async move {
                asset_api::asset_events(query)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        // `placeholderData` is not set upstream, so a filter change shows the skeleton.
        QueryOptions::default(),
    )?;

    let apply = use_callback({
        let path = path.clone();
        move |(next, push): (AssetEventsUrlState, bool)| {
            let existing = url.peek().clone();
            let mut next_url = existing;
            next.write(&mut next_url, fallback_page_size, &path);
            url.set(next_url.clone());
            state.set(next.clone());
            if push {
                push_url(&path, &next_url);
            } else {
                replace_url(&path, &next_url);
            }
        }
    });

    let change_table = {
        use_callback(move |table: airflow_ui_api::TableState| {
            let mut next = state();
            next.page_index = table.page_index;
            next.page_size = table.page_size;
            next.sorting = table.sorting;
            apply.call((next, false));
        })
    };

    // FilterBar configs and the values the current URL describes. `useFiltersHandler` resets the
    // page index when a filter changes and debounces the write.
    let filters = filter_configs(&shell);
    let filter_values = read_filter_values(&filters, &url());
    let configs = filters.clone();
    let mut filter_generation = use_signal(|| 0u64);
    let change_filters = {
        let path = path.clone();
        use_callback(move |values: airflow_ui_kit::FilterValues| {
            let next_generation = *filter_generation.peek() + 1;
            filter_generation.set(next_generation);
            let configs = configs.clone();
            let path = path.clone();
            spawn(async move {
                debounce().await;
                if *filter_generation.peek() != next_generation {
                    return;
                }
                let mut next_url = url.peek().clone();
                apply_filter_values(&mut next_url, &configs, &values);
                let mut next = AssetEventsUrlState::read(&next_url, fallback_page_size, &path);
                next.page_index = 0;
                apply.call((next, true));
            });
        })
    };

    let sort = state()
        .sorting
        .first()
        .map(|sort| {
            format!(
                "{}{}",
                if sort.desc { "-" } else { "" },
                sort.id
            )
        })
        .unwrap_or_else(|| "-timestamp".to_string());
    let set_order = {
        use_callback(move |order: String| {
            let desc = order.starts_with('-');
            let mut next = state();
            next.sorting = vec![airflow_ui_api::Sort {
                id: order.trim_start_matches('-').to_string(),
                desc,
            }];
            next.page_index = 0;
            apply.call((next, false));
        })
    };

    let data = events_query.data.clone().unwrap_or(AssetEventCollection {
        asset_events: Vec::new(),
        total_entries: 0,
    });
    let error = events_query.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message.clone(),
        detail: None,
    });
    let timezone = shell.timezone();
    let rows: Vec<DataTableRow> = data
        .asset_events
        .iter()
        .map(|event| {
            let card = rsx! {
                AssetEventCard { row: event.clone(), timezone: timezone.clone() }
            };
            DataTableRow::new(event.id.to_string(), Vec::new()).with_card(card)
        })
        .collect();
    let total = data.total_entries.max(0) as usize;
    let is_loading = events_query.is_loading();
    let model_name = shell.t("common", "assetEvent_one");
    let no_rows = shell.t("dashboard", "noAssetEvents");
    let count_label = shell.t_args(
        "common",
        "assetEvent",
        &TranslateArgs::new().count(data.total_entries as f64),
    );

    // Preset filters: the menu is part of the reference filter bar. The store is in-memory until
    // the storage owner (FND-19) wires localStorage.
    // shortcut: session-only presets, wire them to localStorage with FND-19.
    let mut presets = use_signal(Vec::<PresetFilter>::new);
    let default_preset = use_signal(|| None::<String>);
    let preset_current = url();
    let save = move |preset: PresetFilter| {
        let current = url.peek().clone();
        let mut next = presets();
        save_preset(&mut next, &preset.name, &current);
        presets.set(next);
    };
    let apply_preset = {
        let path = path.clone();
        move |preset: PresetFilter| {
            let next_url = preset.params();
            let next = AssetEventsUrlState::read(&next_url, fallback_page_size, &path);
            apply.call((next, true));
        }
    };
    let remove_preset = {
        let mut presets = presets;
        let mut default_preset = default_preset;
        move |name: String| {
            let mut next = presets();
            let next_default = delete_preset(&mut next, default_preset.peek().as_deref(), &name);
            presets.set(next);
            default_preset.set(next_default);
        }
    };
    let pin_preset = {
        let mut default_preset = default_preset;
        let path = path.clone();
        move |name: String| {
            let next = toggle_default(default_preset.peek().as_deref(), &name);
            default_preset.set(next.clone());
            if let Some(preset) = next
                .as_deref()
                .and_then(|name| presets().into_iter().find(|preset| preset.name == name))
                && !has_preset_to_save(&url.peek())
            {
                let next_url = preset.params();
                let next_state = AssetEventsUrlState::read(&next_url, fallback_page_size, &path);
                apply.call((next_state, true));
            }
        }
    };

    rsx! {
        div { class: "asset-events-tab",
            div { class: "asset-events-body",
                DataTable {
                    columns: Vec::<DataTableColumn>::new(),
                    rows,
                    model_name: model_name.clone(),
                    display_mode: TableDisplay::Card,
                    error_message: error.map(|error| rsx! { ErrorAlert { error } }),
                    state: state().table_state(),
                    on_state_change: move |table| change_table.call(table),
                    total: Some(total),
                    is_loading,
                    skeleton_count: 5,
                    hide_row_count_heading: true,
                    show_columns_menu: Some(false),
                    no_rows_message: Some(rsx! { "{no_rows}" }),
                    heading_extra: rsx! {
                        div { class: "asset-events-heading",
                            StateBadge {
                                palette: Some(Palette::Brand),
                                size: BadgeSize::Md,
                                show_icon: false,
                                children: rsx! {
                                    {database_icon()}
                                    "{airflow_ui_kit::format_number(total)}"
                                },
                            }
                            h2 { class: "asset-events-title", "{count_label}" }
                        }
                    },
                    presentation_actions: rsx! {
                        SortMenu { sort: sort.clone(), on_change: move |order| set_order.call(order) }
                    },
                    filter_actions: rsx! {
                        FilterBar {
                            configs: filters.clone(),
                            initial_values: filter_values.clone(),
                            labels: filter_bar_labels(&shell),
                            on_filters_change: move |values| change_filters.call(values),
                            preset_filters: rsx! {
                                PresetFiltersMenu {
                                    presets: presets(),
                                    default_preset: default_preset(),
                                    current: preset_current.clone(),
                                    on_save: save,
                                    on_apply: apply_preset,
                                    on_delete: remove_preset,
                                    on_toggle_default: pin_preset,
                                }
                            },
                        }
                    },
                    labels: table_labels(&shell),
                }
            }
        }
    }
}

/// `AssetEvents.tsx:60-79`: the sort select in the table header.
#[component]
pub(crate) fn SortMenu(sort: String, on_change: EventHandler<String>) -> Element {
    let shell = use_shell();
    let mut open = use_signal(|| false);
    let newest = shell.t("dashboard", "sortBy.newestFirst");
    let oldest = shell.t("dashboard", "sortBy.oldestFirst");
    let placeholder = shell.t("dashboard", "sortBy.placeholder");
    let current = if sort.starts_with('-') {
        newest.clone()
    } else {
        oldest.clone()
    };
    rsx! {
        div { class: "asset-events-sort", "data-testid": "asset-sort-duration",
            div { class: "asset-events-sort__inner",
                button {
                    r#type: "button",
                    class: "asset-events-sort__trigger",
                    aria_label: placeholder,
                    aria_haspopup: "listbox",
                    aria_expanded: open(),
                    onclick: move |_| open.toggle(),
                    span { class: "asset-events-sort__value", "{current}" }
                    span { class: "asset-events-sort__indicator", aria_hidden: "true", {chevron_down()} }
                }
                if open() {
                    div { class: "asset-events-sort__menu", role: "listbox",
                        button {
                            r#type: "button",
                            role: "option",
                            class: "asset-events-sort__option",
                            onclick: move |_| {
                                on_change.call("-timestamp".to_string());
                                open.set(false);
                            },
                            "{newest}"
                        }
                        button {
                            r#type: "button",
                            role: "option",
                            class: "asset-events-sort__option",
                            onclick: move |_| {
                                on_change.call("timestamp".to_string());
                                open.set(false);
                            },
                            "{oldest}"
                        }
                    }
                }
            }
        }
    }
}

fn chevron_down() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "16",
            height: "16",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            path { d: "m6 9 6 6 6-6" }
        }
    }
}

/// `getTaskInstanceLink` (`utils/links.ts:31-60`) for a hand-built task instance. The region
/// query addresses the iteration that emitted a task-loop event; both coordinates come from the
/// same `task_instance` left join, so they are present together.
pub(crate) fn task_instance_link(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i32,
    region_id: Option<&str>,
    region_index: Option<i32>,
) -> String {
    let path = if map_index > -1 {
        format!("/dags/{dag_id}/runs/{run_id}/tasks/{task_id}/mapped/{map_index}")
    } else {
        format!("/dags/{dag_id}/runs/{run_id}/tasks/{task_id}")
    };
    match (region_id, region_index) {
        (Some(region_id), Some(region_index)) => {
            format!("{path}?region_id={region_id}&region_index={region_index}")
        }
        _ => path,
    }
}

/// `components/Assets/AssetEvent.tsx`: the shared event card. The asset link block is only shown
/// when the page does not scope the list to one asset (`assetId` undefined upstream).
#[component]
pub(crate) fn AssetEventCard(
    row: AssetEventRow,
    timezone: String,
    #[props(default)] show_asset: bool,
) -> Element {
    let shell = use_shell();
    let extra = row
        .extra
        .as_ref()
        .and_then(|value| value.as_object())
        .cloned()
        .unwrap_or_default();
    let source = if extra
        .get("from_rest_api")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
    {
        Some("API".to_string())
    } else if extra
        .get("from_trigger")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
    {
        Some("Trigger".to_string())
    } else {
        None
    };
    let rest = extra
        .iter()
        .filter(|(key, _)| key.as_str() != "from_rest_api" && key.as_str() != "from_trigger")
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<serde_json::Map<String, serde_json::Value>>();
    rsx! {
        div { class: "asset-event",
            p { class: "asset-event__time",
                Time { datetime: Some(row.timestamp.clone()), timezone: timezone.clone() }
            }
            if show_asset {
                div { class: "asset-event__asset",
                    {database_icon()}
                    a {
                        href: airflow_ui_api::with_base(format!("/assets/{}", row.asset_id)),
                        title: row.uri.clone().unwrap_or_default(),
                        {row.name.clone().unwrap_or_default()}
                    }
                }
            }
            div { class: "asset-event__source",
                div { "{shell.t(\"dashboard\", \"source\")}: " }
                if let Some(source) = source {
                    "{source}"
                } else {
                    a {
                        href: airflow_ui_api::with_base(task_instance_link(
                            row.source_dag_id.as_deref().unwrap_or_default(),
                            row.source_run_id.as_deref().unwrap_or_default(),
                            row.source_task_id.as_deref().unwrap_or_default(),
                            row.source_map_index,
                            row.source_region_id.as_deref(),
                            row.source_region_index,
                        )),
                        div { "{row.source_dag_id.clone().unwrap_or_default()}" }
                    }
                }
            }
            TriggeredRuns { runs: row.created_dagruns.clone() }
            if let Some(partition_key) = row.partition_key {
                div { class: "asset-event__partition",
                    "{shell.t(\"common\", \"dagRun.partitionKey\")}: {partition_key}"
                }
            }
            if !rest.is_empty() {
                div { class: "asset-event__json",
                    {json_block(&rest)}
                }
            }
        }
    }
}

fn json_block(value: &serde_json::Map<String, serde_json::Value>) -> Element {
    rsx! {
        pre { class: "asset-event__json-pre", {serde_json::to_string_pretty(&serde_json::Value::Object(value.clone())).unwrap_or_default()} }
    }
}

/// `components/Assets/TriggeredRuns.tsx`: created runs split into triggering and included.
#[component]
pub(crate) fn TriggeredRuns(runs: Vec<AssetEventDagRun>) -> Element {
    let shell = use_shell();
    if runs.is_empty() {
        return rsx! {};
    }
    let triggered = runs
        .iter()
        .filter(|run| run.triggering)
        .cloned()
        .collect::<Vec<_>>();
    let included = runs
        .iter()
        .filter(|run| !run.triggering)
        .cloned()
        .collect::<Vec<_>>();
    rsx! {
        div { class: "asset-event__runs",
            if !triggered.is_empty() {
                RunGroup { runs: triggered, prefix: shell.t("common", "triggered") }
            }
            if !included.is_empty() {
                RunGroup { runs: included, prefix: shell.t("common", "includedIn") }
            }
        }
    }
}

#[component]
fn RunGroup(runs: Vec<AssetEventDagRun>, prefix: String) -> Element {
    let shell = use_shell();
    if runs.len() == 1 {
        let run = &runs[0];
        return rsx! {
            div { class: "asset-event__run",
                p { "{prefix} {shell.t(\"common\", \"dagRun_one\")}" ": " }
                airflow_ui_kit::StateBadge {
                    state: run
                        .state
                        .as_deref()
                        .and_then(airflow_ui_kit::TaskState::from_api),
                }
                a { href: airflow_ui_api::with_base(format!("/dags/{}/runs/{}", run.dag_id, run.run_id)), "{run.dag_id}" }
            }
        };
    }
    rsx! {
        details { class: "asset-event__run",
            summary {
                {shell.t_args(
                    "common",
                    "dagRun_other",
                    &TranslateArgs::new().count(runs.len() as f64),
                )}
                " "
                "{prefix}"
            }
            for run in runs {
                div {
                    airflow_ui_kit::StateBadge {
                        state: run
                            .state
                            .as_deref()
                            .and_then(airflow_ui_kit::TaskState::from_api),
                    }
                    a { href: airflow_ui_api::with_base(format!("/dags/{}/runs/{}", run.dag_id, run.run_id)), "{run.dag_id}" }
                }
            }
        }
    }
}

fn filter_configs(shell: &crate::shell::ShellContext) -> Vec<FilterConfig> {
    vec![
        FilterConfig::date_range(
            QueryKey::AssetEventDateRange,
            shell.t("components", "backfill.dateRange"),
            QueryKey::StartDate,
            QueryKey::EndDate,
        ),
        FilterConfig::text(QueryKey::DagId, shell.t("common", "dagId")).without_hotkey(),
        FilterConfig::text(QueryKey::TaskId, shell.t("common", "taskId")).without_hotkey(),
        FilterConfig::text(QueryKey::SourceRunId, shell.t("common", "runId"))
            .without_hotkey()
            .with_icon(FilterIcon::BarChart),
        FilterConfig::number(QueryKey::SourceMapIndex, shell.t("common", "mapIndex"))
            .with_min(-1.0)
            .with_icon(FilterIcon::Brackets),
        FilterConfig::text(QueryKey::PartitionKey, shell.t("common", "dagRun.partitionKey"))
            .without_hotkey()
            .with_icon(FilterIcon::Search),
    ]
}

pub(crate) fn database_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "16",
            height: "16",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            ellipse { cx: "12", cy: "5", rx: "9", ry: "3" }
            path { d: "M3 5v14a9 3 0 0 0 18 0V5" }
            path { d: "M3 12a9 3 0 0 0 18 0" }
        }
    }
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
async fn debounce() {
    gloo_timers::future::TimeoutFuture::new(100).await;
}

#[cfg(not(all(feature = "web", target_arch = "wasm32")))]
async fn debounce() {}

#[cfg(test)]
mod tests {
    use super::*;

    #[component]
    fn FilterKeysProbe() -> Element {
        let shell = crate::shell::use_shell();
        let keys = filter_configs(&shell)
            .iter()
            .map(|config| config.key.as_str())
            .collect::<Vec<_>>()
            .join(",");
        rsx! { "{keys}" }
    }

    #[test]
    fn the_filter_bar_owns_the_reference_keys() {
        // The six configs map one-to-one onto `AssetEventsFilter.tsx`.
        let html = dioxus_ssr::render_element(rsx! {
            Fixture { FilterKeysProbe {} }
        });
        assert_eq!(
            html,
            "asset_event_date_range,dag_id,task_id,source_run_id,source_map_index,partition_key"
        );
    }

    #[test]
    fn the_source_link_addresses_the_loop_iteration() {
        assert_eq!(
            task_instance_link("producer", "run_1", "body.produce", -1, None, None),
            "/dags/producer/runs/run_1/tasks/body.produce"
        );
        assert_eq!(
            task_instance_link("producer", "run_1", "body.produce", -1, Some("r"), Some(2)),
            "/dags/producer/runs/run_1/tasks/body.produce?region_id=r&region_index=2"
        );
        assert_eq!(
            task_instance_link("producer", "run_1", "t", 3, Some("r"), Some(0)),
            "/dags/producer/runs/run_1/tasks/t/mapped/3?region_id=r&region_index=0"
        );
    }

    #[component]
    fn Fixture(children: Element) -> Element {
        use_context_provider(crate::data::QueryClient::new);
        let _ = crate::shell::provide_shell_with(
            crate::shell::preferences::Bootstrap::default(),
            crate::shell::model::ShellData::default(),
        );
        rsx! { {children} }
    }

    #[test]
    fn the_event_card_links_the_source_to_its_iteration() {
        let row = AssetEventRow {
            id: 1,
            asset_id: 2,
            name: None,
            uri: None,
            timestamp: "2026-01-15T06:00:40Z".into(),
            source_dag_id: Some("producer".into()),
            source_run_id: Some("run_1".into()),
            source_task_id: Some("body.produce".into()),
            source_map_index: -1,
            source_region_id: Some("01a1c466-2f84-76be-aac3-2aca74761c14".into()),
            source_region_index: Some(2),
            partition_key: None,
            extra: Some(serde_json::json!({})),
            created_dagruns: Vec::new(),
        };
        let html = dioxus_ssr::render_element(rsx! {
            Fixture {
                AssetEventCard { row, timezone: "UTC".to_string() }
            }
        });
        assert!(
            html.contains(
                r#"href="/dags/producer/runs/run_1/tasks/body.produce?region_id=01a1c466-2f84-76be-aac3-2aca74761c14&#38;region_index=2""#
            ),
            "{html}"
        );
    }
}
