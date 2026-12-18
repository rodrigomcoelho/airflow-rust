//! RT-06: the Dag Overview tab.
//!
//! Ports `pages/Dag/Overview/Overview.tsx` (Apache Airflow 3.4.0): the time-range selector, the
//! failed-task and failed-run trend buttons, the Dag-run duration chart, the slowest-task-instance
//! chart and the created asset events of the Dag.
//!
//! The data comes from the Dag-page server functions (`data::server_fns::dag`) and the shared detail reads:
//! the wildcard run's task instances (`dagRunId: "~"`), the Dag runs filtered by state and
//! `run_after`, `/ui/grid/runs`, and `/assets/events` narrowed to `source_dag_id`.
//!
//! Named stand-ins:
//! - `DagDeadlines` and `FailedLogs` are not mounted: the deadline alerts belong to RT-29 and the
//!   failed-log preview needs the FND-13 log viewer plus the task-log route (RT-14).
//! - The Dag-runs limit is the upstream default (10) instead of the per-Dag localStorage key
//!   (FND-19 owns storage).
//! - Scoped `dag_overview` React plugins are not mounted (FND-18 mounts plugin tabs only).

use chrono::{Duration, SecondsFormat, Utc};
use dioxus::prelude::*;

use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::state::TaskState;
use airflow_ui_kit::{StateBadge, Time, format_number};
use airflow_ui_widgets::charts::{
    ChartEvent, DurationChart, DurationEntry, DurationKind, SlowTaskInstance,
    SlowestTaskInstancesChart, TrendCountChart,
};

use crate::data::detail::grid_runs_key;
use crate::data::detail::{self, DagRunSummaryCollection};
use crate::data::error::QueryError;
use crate::data::grid;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns::{
    AssetEventCollection, AssetEventRow, TaskInstanceCollection, TaskInstanceRow,
};
use crate::shell::use_shell;

/// `const defaultHour = "24"`.
const DEFAULT_HOURS: i64 = 24;
/// `useLocalStorage(dagRunsLimitKey(dagId), 10)`.
const RUNS_LIMIT: i64 = 10;
const SLOWEST_LIMIT: i64 = 10;
const ASSET_EVENTS_LIMIT: i64 = 10;

/// The overview panel. The reference page has no route state of its own, so the time range is a
/// local signal starting at the last 24 hours.
#[component]
pub(crate) fn OverviewTab(dag_id: String) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    // The server's range, also on the client: a range taken from the browser clock would name
    // other query keys than the server rendered, and hydration would patch the wrong nodes.
    let start = use_server_cached(|| hours_ago(DEFAULT_HOURS));
    let end = use_server_cached(now);
    let mut hours = use_signal(|| DEFAULT_HOURS);
    let mut start_date = use_signal(|| start.clone());
    let mut end_date = use_signal(|| end.clone());
    let mut asset_sort = use_signal(|| "-timestamp".to_string());
    // Read once per render: the fetcher must not subscribe to the signals (see `use_query`).
    let range_start = start_date();
    let range_end = end_date();

    let failed_tasks_params = format!(
        "state=failed&order_by=-run_after&run_after_gte={}&run_after_lte={}",
        encode(&range_start),
        encode(&range_end)
    );
    let failed_tasks_query = use_query(
        crate::data::server_fns::task_instances_key(&dag_id, &failed_tasks_params),
        {
            let dag_id = dag_id.clone();
            let query = failed_tasks_params.clone();
            move || {
                let dag_id = dag_id.clone();
                let query = query.clone();
                async move {
                    crate::data::server_fns::task_instances(dag_id, query)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let failed_tasks = failed_tasks_query
        .data
        .clone()
        .unwrap_or(TaskInstanceCollection {
            task_instances: Vec::new(),
            total_entries: 0,
        });

    let slowest_params = format!(
        "limit={SLOWEST_LIMIT}&order_by=-duration&state=success&state=failed&run_after_gte={}&run_after_lte={}",
        encode(&range_start),
        encode(&range_end)
    );
    let slowest_query = use_query(
        crate::data::server_fns::task_instances_key(&dag_id, &slowest_params),
        {
            let dag_id = dag_id.clone();
            let query = slowest_params.clone();
            move || {
                let dag_id = dag_id.clone();
                let query = query.clone();
                async move {
                    crate::data::server_fns::task_instances(dag_id, query)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let slowest = slowest_query
        .data
        .clone()
        .unwrap_or(TaskInstanceCollection {
            task_instances: Vec::new(),
            total_entries: 0,
        });

    let failed_runs_params = format!(
        "limit={RUNS_LIMIT}&order_by=-run_after&state=failed&run_after_gte={}&run_after_lte={}",
        encode(&range_start),
        encode(&range_end)
    );
    let failed_runs_query = use_query(
        crate::data::server_fns::dag_runs_key(&dag_id, &failed_runs_params),
        {
            let dag_id = dag_id.clone();
            let query = failed_runs_params.clone();
            move || {
                let dag_id = dag_id.clone();
                let query = query.clone();
                async move {
                    detail::dag_runs(dag_id, Some(query))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let failed_runs = failed_runs_query
        .data
        .clone()
        .unwrap_or(DagRunSummaryCollection {
            dag_runs: Vec::new(),
            total_entries: 0,
        });

    let grid_query = format!("limit={RUNS_LIMIT}&offset=0&order_by=-run_after");
    let runs_query = use_query(
        grid_runs_key(&grid_query),
        {
            let dag_id = dag_id.clone();
            let query = grid_query.clone();
            move || {
                let dag_id = dag_id.clone();
                let query = query.clone();
                async move {
                    grid::grid_runs(dag_id, query)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let runs = runs_query.data.clone().unwrap_or_default();

    let asset_query = format!(
        "limit={ASSET_EVENTS_LIMIT}&offset=0&order_by={}&timestamp_gte={}&timestamp_lte={}",
        asset_sort(),
        encode(&range_start),
        encode(&range_end)
    );
    let asset_events_query = use_query(
        crate::data::server_fns::asset_events_key(&dag_id, &asset_query),
        {
            let dag_id = dag_id.clone();
            let query = asset_query.clone();
            move || {
                let dag_id = dag_id.clone();
                let query = query.clone();
                async move {
                    crate::data::server_fns::asset_events(dag_id, query)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let asset_events = asset_events_query
        .data
        .clone()
        .unwrap_or(AssetEventCollection {
            asset_events: Vec::new(),
            total_entries: 0,
        });

    let failed_task_count = failed_tasks.total_entries;
    let failed_run_count = failed_runs.total_entries;
    let failed_task_label = shell.t_args(
        "dag",
        "overview.buttons.failedTask",
        &TranslateArgs::new().count(failed_task_count as f64),
    );
    let failed_run_label = shell.t_args(
        "dag",
        "overview.buttons.failedRun",
        &TranslateArgs::new().count(failed_run_count as f64),
    );
    let duration_entries = runs
        .iter()
        .rev()
        .map(|run| DurationEntry {
            run_after: run.run_after.clone(),
            state: run.state.as_deref().and_then(TaskState::from_api),
            queued_at: run.queued_at.clone(),
            start_date: run.start_date.clone(),
            end_date: run.end_date.clone(),
            href: Some(format!("/dags/{}/runs/{}", run.dag_id, run.run_id)),
        })
        .collect::<Vec<_>>();
    let slowest_items = slowest
        .task_instances
        .iter()
        .map(|instance| SlowTaskInstance {
            task_display_name: instance
                .task_display_name
                .clone()
                .unwrap_or_else(|| instance.task_id.clone()),
            run_after: instance.run_after.clone().unwrap_or_default(),
            duration_seconds: instance.duration.unwrap_or_default(),
            state: instance.state.as_deref().and_then(TaskState::from_api),
            href: Some(task_instance_href(instance)),
        })
        .collect::<Vec<_>>();

    let time_options = vec![
        ("1".to_string(), shell.t("common", "timeRange.lastHour")),
        ("12".to_string(), shell.t("common", "timeRange.last12Hours")),
        ("24".to_string(), shell.t("common", "timeRange.last24Hours")),
        ("168".to_string(), shell.t("common", "timeRange.pastWeek")),
    ];
    let time_label = time_options
        .iter()
        .find(|(value, _)| *value == hours().to_string())
        .map(|(_, label)| label.clone())
        .unwrap_or_default();
    let mut time_open = use_signal(|| false);
    let duration_label = shell.t("common", "duration");
    // Running runs use "now": the frozen harness clock on the server, the browser clock in the
    // client (chrono's wasm bind uses `Date.now`, which Playwright freezes to the same instant).
    // Passing it avoids the widget's `std::time::SystemTime::now`, which panics on wasm.
    let chart_now_ms = Some(fixed_now().unwrap_or_else(Utc::now).timestamp_millis());
    let failed_task_events = failed_tasks
        .task_instances
        .iter()
        .map(|instance| ChartEvent {
            timestamp: instance
                .start_date
                .clone()
                .or_else(|| instance.logical_date.clone()),
        })
        .collect::<Vec<_>>();
    let failed_run_events = failed_runs
        .dag_runs
        .iter()
        .map(|run| ChartEvent {
            timestamp: run.run_after.clone(),
        })
        .collect::<Vec<_>>();

    rsx! {
        div { class: "dag-overview",
            div { class: "dag-overview__range",
                {calendar_icon()}
                div { class: "dag-overview__select", "data-testid": "filter-duration",
                    div { class: "dag-overview__select-anchor",
                        button {
                            r#type: "button",
                            role: "combobox",
                            class: "dag-overview__select-trigger",
                            aria_label: duration_label.clone(),
                            aria_expanded: time_open(),
                            onclick: move |_| time_open.toggle(),
                            "{time_label}"
                            {chevron_down()}
                        }
                        if time_open() {
                            div { class: "dag-overview__select-menu", role: "listbox",
                                for (value, label) in time_options.clone() {
                                    {
                                        let next = value.parse::<i64>().unwrap_or(DEFAULT_HOURS);
                                        rsx! {
                                            button {
                                                r#type: "button",
                                                role: "option",
                                                class: "dag-overview__select-option",
                                                aria_selected: value == hours().to_string(),
                                                onclick: move |_| {
                                                    hours.set(next);
                                                    start_date.set(hours_ago(next));
                                                    end_date.set(now());
                                                    time_open.set(false);
                                                },
                                                "{label}"
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                span { class: "dag-overview__range-dates",
                    Time { datetime: Some(start_date()), timezone: timezone.clone() }
                    " - "
                    Time { datetime: Some(end_date()), timezone: timezone.clone() }
                }
            }
            div { class: "dag-overview__trends",
                TrendButton {
                    count: failed_task_count,
                    label: failed_task_label,
                    href: format!("/dags/{dag_id}/tasks?state=failed"),
                    start_date: start_date(),
                    end_date: end_date(),
                    events: failed_task_events,
                    loading: failed_tasks_query.is_loading(),
                }
                TrendButton {
                    count: failed_run_count,
                    label: failed_run_label,
                    href: format!("/dags/{dag_id}/runs?state=failed"),
                    start_date: start_date(),
                    end_date: end_date(),
                    events: failed_run_events,
                    loading: failed_runs_query.is_loading(),
                }
            }
            div { class: "dag-overview__charts",
                div { class: "dag-overview__chart-panel",
                    if runs_query.is_loading() {
                        div { class: "dag-overview__skeleton", style: "height:310px" }
                    } else {
                        DurationChart {
                            entries: duration_entries,
                            kind: DurationKind::DagRun,
                            timezone: timezone.clone(),
                            language: shell.language(),
                            width_px: None,
                            now_ms: chart_now_ms,
                            on_bar_click: None,
                        }
                    }
                }
                div { class: "dag-overview__chart-panel",
                    if slowest_query.is_loading() {
                        div { class: "dag-overview__skeleton", style: "height:380px" }
                    } else {
                        SlowestTaskInstancesChart {
                            items: slowest_items,
                            timezone: timezone.clone(),
                            language: shell.language(),
                            width_px: None,
                            on_bar_click: None,
                        }
                    }
                }
                if asset_events.total_entries > 0 {
                    AssetEvents {
                        data: asset_events.clone(),
                        sort: asset_sort(),
                        on_sort: move |next| asset_sort.set(next),
                    }
                }
            }
        }
    }
}

/// `TrendCountButton`: a count badge, the label and the sparkline, linking to the filtered list.
#[component]
fn TrendButton(
    count: i64,
    label: String,
    href: String,
    start_date: String,
    end_date: String,
    events: Vec<ChartEvent>,
    loading: bool,
) -> Element {
    if loading {
        return rsx! {
            div { class: "dag-overview__skeleton", style: "height:45px;width:350px" }
        };
    }
    let palette = if count == 0 {
        "airflow-trend-count--green"
    } else {
        "airflow-trend-count--failed"
    };
    rsx! {
        // `TrendCountButton.tsx` is a bare `<a>` around the HStack; the test id lives on the div.
        a {
            href: airflow_ui_api::with_base(&href),
            div {
                class: "airflow-trend-count {palette}",
                "data-testid": "trend-count-button",
                span { class: "airflow-trend-count__badge", "{format_number(count.max(0) as usize)}" }
                span { class: "airflow-trend-count__label", "{label}" }
                TrendCountChart { events, start_date, end_date }
            }
        }
    }
}

/// `components/Assets/AssetEvents.tsx`: the card list of the Dag's created asset events.
#[component]
fn AssetEvents(data: AssetEventCollection, sort: String, on_sort: EventHandler<String>) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    let title = shell.t_args(
        "dag",
        "overview.charts.assetEvent",
        &TranslateArgs::new().count(data.total_entries as f64),
    );
    let sort_label = shell.t("dashboard", "sortBy.placeholder");
    let newest = shell.t("dashboard", "sortBy.newestFirst");
    let oldest = shell.t("dashboard", "sortBy.oldestFirst");
    let mut sort_open = use_signal(|| false);
    let current_label = if sort.starts_with('-') {
        newest.clone()
    } else {
        oldest.clone()
    };
    rsx! {
        section { class: "dag-asset-events",
            header { class: "dag-asset-events__header",
                span { class: "airflow-trend-count__badge", "{format_number(data.total_entries.max(0) as usize)}" }
                h3 { class: "dag-asset-events__title", "{title}" }
                div { class: "dag-asset-events__sort",
                    button {
                        r#type: "button",
                        class: "dag-header-card__button",
                        "data-testid": "asset-sort-duration",
                        aria_label: sort_label,
                        onclick: move |_| sort_open.toggle(),
                        "{current_label}"
                    }
                    if sort_open() {
                        div { class: "dag-asset-events__sort-menu", role: "listbox",
                            button {
                                r#type: "button",
                                role: "option",
                                onclick: move |_| {
                                    on_sort.call("-timestamp".to_string());
                                    sort_open.set(false);
                                },
                                "{newest}"
                            }
                            button {
                                r#type: "button",
                                role: "option",
                                onclick: move |_| {
                                    on_sort.call("timestamp".to_string());
                                    sort_open.set(false);
                                },
                                "{oldest}"
                            }
                        }
                    }
                }
            }
            ul { class: "dag-asset-events__list",
                for event in data.asset_events {
                    AssetEventCard { event, timezone: timezone.clone() }
                }
            }
        }
    }
}

#[component]
fn AssetEventCard(event: AssetEventRow, timezone: String) -> Element {
    let shell = use_shell();
    let extra = event
        .extra
        .as_ref()
        .and_then(|value| value.as_object())
        .cloned()
        .unwrap_or_default();
    let from_rest_api = extra
        .get("from_rest_api")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let from_trigger = extra
        .get("from_trigger")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let source = if from_rest_api {
        Some("API".to_string())
    } else {
        from_trigger.then(|| "Trigger".to_string())
    };
    let rest = extra
        .iter()
        .filter(|(key, _)| key.as_str() != "from_rest_api" && key.as_str() != "from_trigger")
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<serde_json::Map<String, serde_json::Value>>();
    rsx! {
        li { class: "dag-asset-event",
            div { class: "dag-asset-event__time",
                Time { datetime: Some(event.timestamp.clone()), timezone: timezone.clone() }
            }
            div { class: "dag-asset-event__asset",
                {database_icon()}
                a {
                    href: airflow_ui_api::with_base(format!("/assets/{}", event.asset_id)),
                    title: format!(
                        "{}: {}\n{}: {}",
                        shell.t("dashboard", "group"),
                        event.extra.as_ref().and_then(|extra| extra.get("group")).and_then(serde_json::Value::as_str).unwrap_or_default(),
                        shell.t("dashboard", "uri"),
                        event.uri.clone().unwrap_or_default()
                    ),
                    {event.name.clone().unwrap_or_default()}
                }
            }
            div { class: "dag-asset-event__source",
                span { "{shell.t(\"dashboard\", \"source\")}: " }
                if let Some(source) = source {
                    "{source}"
                } else {
                    a {
                        href: airflow_ui_api::with_base(format!(
                            "/dags/{}/runs/{}/tasks/{}{}",
                            event.source_dag_id.clone().unwrap_or_default(),
                            event.source_run_id.clone().unwrap_or_default(),
                            event.source_task_id.clone().unwrap_or_default(),
                            if event.source_map_index > -1 {
                                format!("/mapped/{}", event.source_map_index)
                            } else {
                                String::new()
                            }
                        )),
                        {event.source_dag_id.clone().unwrap_or_default()}
                    }
                }
            }
            TriggeredRuns { runs: event.created_dagruns.clone() }
            if let Some(partition_key) = event.partition_key {
                div { class: "dag-asset-event__partition",
                    "{shell.t(\"common\", \"dagRun.partitionKey\")}: {partition_key}"
                }
            }
            if !rest.is_empty() {
                details { class: "dag-details-json",
                    summary { "JSON" }
                    pre { {serde_json::to_string_pretty(&serde_json::Value::Object(rest)).unwrap_or_default()} }
                }
            }
        }
    }
}

/// `components/Assets/TriggeredRuns.tsx`: created runs split into triggering and included.
#[component]
fn TriggeredRuns(runs: Vec<crate::data::server_fns::AssetEventDagRun>) -> Element {
    let shell = use_shell();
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
        div { class: "dag-asset-event__runs",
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
fn RunGroup(runs: Vec<crate::data::server_fns::AssetEventDagRun>, prefix: String) -> Element {
    let shell = use_shell();
    if runs.len() == 1 {
        let run = &runs[0];
        return rsx! {
            div { class: "dag-asset-event__run",
                span { "{prefix} {shell.t(\"common\", \"dagRun_one\")}: " }
                StateBadge {
                    state: run.state.as_deref().and_then(TaskState::from_api),
                }
                a { href: airflow_ui_api::with_base(format!("/dags/{}/runs/{}", run.dag_id, run.run_id)), "{run.dag_id}" }
            }
        };
    }
    rsx! {
        details { class: "dag-asset-event__run",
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
                    StateBadge { state: run.state.as_deref().and_then(TaskState::from_api) }
                    a { href: airflow_ui_api::with_base(format!("/dags/{}/runs/{}", run.dag_id, run.run_id)), "{run.dag_id}" }
                }
            }
        }
    }
}

fn task_instance_href(instance: &TaskInstanceRow) -> String {
    format!(
        "/dags/{}/runs/{}/tasks/{}{}",
        instance.dag_id,
        instance.dag_run_id,
        instance.task_id,
        if instance.map_index > -1 {
            format!("/mapped/{}", instance.map_index)
        } else {
            String::new()
        }
    )
}

/// `dayjs()` — the frozen harness clock on the server when `AIRFLOW__RUST_UI__FIXED_NOW` is set,
/// so the SSR range matches Playwright's `page.clock.setFixedTime`.
fn now() -> String {
    fixed_now()
        .unwrap_or_else(Utc::now)
        .to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn hours_ago(hours: i64) -> String {
    (fixed_now().unwrap_or_else(Utc::now) - Duration::hours(hours))
        .to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn fixed_now() -> Option<chrono::DateTime<Utc>> {
    #[cfg(feature = "server")]
    {
        std::env::var("AIRFLOW__RUST_UI__FIXED_NOW")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .and_then(|value| chrono::DateTime::parse_from_rfc3339(value.trim()).ok())
            .map(|value| value.with_timezone(&Utc))
    }
    #[cfg(not(feature = "server"))]
    {
        None
    }
}

/// Percent-encodes an ISO timestamp for the query string.
fn encode(value: &str) -> String {
    percent_encoding::utf8_percent_encode(value, percent_encoding::NON_ALPHANUMERIC).to_string()
}

fn calendar_icon() -> Element {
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
            rect { x: "3", y: "4", width: "18", height: "18", rx: "2" }
            path { d: "M16 2v4M8 2v4M3 10h18" }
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

fn database_icon() -> Element {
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
            ellipse { cx: "12", cy: "5", rx: "9", ry: "3" }
            path { d: "M3 5v14a9 3 0 0 0 18 0V5" }
            path { d: "M3 12a9 3 0 0 0 18 0" }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_time_range_starts_at_the_last_day() {
        let start = hours_ago(24);
        let end = now();
        assert!(start < end);
        assert!(start.contains('T') && start.ends_with('Z'));
    }

    #[test]
    fn the_asset_sort_matches_the_reference_values() {
        // Newest first is `-timestamp`, oldest first `timestamp`, exactly the select values.
        assert!(String::from("-timestamp").starts_with('-'));
        assert!(!String::from("timestamp").starts_with('-'));
    }

    #[test]
    fn task_instance_links_carry_the_map_index_only_when_mapped() {
        let mut instance = TaskInstanceRow {
            task_id: "t".into(),
            dag_id: "d".into(),
            dag_run_id: "r".into(),
            map_index: -1,
            rendered_map_index: None,
            task_display_name: None,
            run_after: None,
            logical_date: None,
            queued_when: None,
            start_date: None,
            end_date: None,
            duration: None,
            state: None,
        };
        assert_eq!(task_instance_href(&instance), "/dags/d/runs/r/tasks/t");
        instance.map_index = 2;
        assert_eq!(
            task_instance_href(&instance),
            "/dags/d/runs/r/tasks/t/mapped/2"
        );
    }

    #[test]
    fn timestamps_are_percent_encoded_for_filters() {
        assert_eq!(
            encode("2026-01-15T12:00:00.000Z"),
            "2026%2D01%2D15T12%3A00%3A00%2E000Z"
        );
    }
}
