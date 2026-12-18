//! RT-21: the Task Overview tab (`pages/Task/Overview/Overview.tsx`, Apache Airflow 3.4.0).
//!
//! The time-range selector, the failed-task-instance trend button and the task-instance duration
//! chart. Reads go through the existing Dag-page server functions: the wildcard run's task
//! instances (`dagRunId: "~"`) filtered by `task_id` or `task_group_id`.
//!
//! Named stand-ins:
//! - `NeedsReviewButton` is not mounted (the HITL card belongs to the required-actions units);
//! - `LoopHistoryChart` needs the loop family the native API does not expose yet;
//! - scoped `task_overview` React plugins are not mounted (FND-18 mounts plugin tabs only).

use chrono::{Duration, SecondsFormat, Utc};
use dioxus::prelude::*;

use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::state::TaskState;
use airflow_ui_kit::{Time, format_number};
use airflow_ui_widgets::charts::{
    ChartEvent, DurationChart, DurationEntry, DurationKind, TrendCountChart,
};

use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns::{
    TaskInstanceCollection, TaskInstanceRow, task_instances, task_instances_key,
};
use crate::shell::use_shell;

/// `const defaultHour = "24"`.
const DEFAULT_HOURS: i64 = 24;
const CHART_LIMIT: i64 = 10;
const FAILED_LIMIT: i64 = 14;

/// The Overview tab of a task or task group route (no run in the URL).
#[component]
pub(crate) fn TaskOverview(dag_id: String, task_id: Option<String>, group_id: Option<String>) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    let clock = shell.data.read().now();
    // The server's range, also on the client (see the Dag overview).
    let start = use_server_cached(|| hours_ago(clock, DEFAULT_HOURS));
    let end = use_server_cached(|| iso(clock));
    let mut hours = use_signal(|| DEFAULT_HOURS);
    let mut start_date = use_signal(|| start.clone());
    let mut end_date = use_signal(|| end.clone());
    // Read once per render: the fetcher must not subscribe to the signals (see `use_query`).
    let range_start = start_date();
    let range_end = end_date();

    let scope = task_scope(task_id.as_deref(), group_id.as_deref());
    let chart_params = format!("limit={CHART_LIMIT}&sort=-run_after{scope}");
    let chart_query = use_query(
        task_instances_key(&dag_id, &chart_params),
        {
            let dag_id = dag_id.clone();
            let query = chart_params.clone();
            move || {
                let dag_id = dag_id.clone();
                let query = query.clone();
                async move {
                    task_instances(dag_id, query)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let instances = chart_query
        .data
        .clone()
        .unwrap_or(TaskInstanceCollection {
            task_instances: Vec::new(),
            total_entries: 0,
        });

    let failed_params = format!(
        "limit={FAILED_LIMIT}&state=failed{scope}&run_after_gte={}&run_after_lte={}",
        encode(&range_start),
        encode(&range_end)
    );
    let failed_query = use_query(
        task_instances_key(&dag_id, &failed_params),
        {
            let dag_id = dag_id.clone();
            let query = failed_params.clone();
            move || {
                let dag_id = dag_id.clone();
                let query = query.clone();
                async move {
                    task_instances(dag_id, query)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let failed = failed_query
        .data
        .clone()
        .unwrap_or(TaskInstanceCollection {
            task_instances: Vec::new(),
            total_entries: 0,
        });
    let failed_count = failed.total_entries;
    let failed_label = shell.t_args(
        "dag",
        "overview.buttons.failedTaskInstance",
        &TranslateArgs::new().count(failed_count as f64),
    );
    let failed_events = failed
        .task_instances
        .iter()
        .map(|instance| ChartEvent {
            timestamp: instance
                .start_date
                .clone()
                .or_else(|| instance.logical_date.clone()),
        })
        .collect::<Vec<_>>();
    let entries = instances
        .task_instances
        .iter()
        .rev()
        .map(|instance| DurationEntry {
            run_after: instance.run_after.clone().unwrap_or_default(),
            state: instance.state.as_deref().and_then(TaskState::from_api),
            queued_at: instance.queued_when.clone(),
            start_date: instance.start_date.clone(),
            end_date: instance.end_date.clone(),
            href: Some(task_instance_href(instance)),
        })
        .collect::<Vec<_>>();
    let base = task_path(&dag_id, task_id.as_deref(), group_id.as_deref());

    let time_options = vec![
        ("1".to_string(), shell.t("common", "timeRange.lastHour")),
        ("12".to_string(), shell.t("common", "timeRange.last12Hours")),
        ("24".to_string(), shell.t("common", "timeRange.last24Hours")),
        ("168".to_string(), shell.t("common", "timeRange.pastWeek")),
    ];
    let time_label = time_options
        .iter()
        .find(|(value, _)| value == &hours().to_string())
        .map(|(_, label)| label.clone())
        .unwrap_or_default();
    let mut time_open = use_signal(|| false);
    let duration_label = shell.t("common", "duration");
    let chart_now_ms = chrono::DateTime::parse_from_rfc3339(&end_date())
        .ok()
        .map(|value| value.timestamp_millis());
    let shell_for_click = shell;

    rsx! {
        div { class: "tp-overview",
            div { class: "tp-overview__range",
                div { class: "dashboard-time-range",
                    {calendar_icon("1em")}
                    div { class: "dashboard-time-select", "data-testid": "filter-duration",
                        div { class: "dashboard-select-anchor",
                            button {
                                r#type: "button",
                                class: "dashboard-select-trigger dashboard-time-trigger",
                                aria_label: duration_label,
                                aria_haspopup: "listbox",
                                aria_expanded: time_open(),
                                onclick: move |_| time_open.toggle(),
                                span { class: "dashboard-select-value", "{time_label}" }
                                span { class: "dashboard-select-indicator", aria_hidden: "true",
                                    {chevron_down()}
                                }
                            }
                            if time_open() {
                                div { class: "dashboard-select-popup", role: "listbox",
                                    for (value, label) in time_options {
                                        button {
                                            r#type: "button",
                                            role: "option",
                                            class: "dashboard-select-option",
                                            aria_selected: value == hours().to_string(),
                                            onclick: {
                                                let shell = shell_for_click;
                                                move |_| {
                                                    let next =
                                                        value.parse::<i64>().unwrap_or(DEFAULT_HOURS);
                                                    let now = shell.data.read().now();
                                                    hours.set(next);
                                                    start_date.set(hours_ago(now, next));
                                                    end_date.set(iso(now));
                                                    time_open.set(false);
                                                }
                                            },
                                            "{label}"
                                        }
                                    }
                                }
                            }
                        }
                    }
                    p { class: "dashboard-time-range-values",
                        Time { datetime: Some(start_date()), timezone: timezone.clone() }
                        " - "
                        Time { datetime: Some(end_date()), timezone: timezone.clone() }
                    }
                }
            }
            div { class: "tp-overview__trends",
                a {
                    href: airflow_ui_api::with_base(format!("{base}/task_instances?state=failed")),
                    div {
                        class: if failed_count == 0 {
                            "tp-trend tp-trend--green"
                        } else {
                            "tp-trend tp-trend--failed"
                        },
                        "data-testid": "trend-count-button",
                        span { class: "tp-trend__badge", "{format_number(failed_count.max(0) as usize)}" }
                        span { class: "tp-trend__label", "{failed_label}" }
                        TrendCountChart {
                            events: failed_events,
                            start_date: start_date(),
                            end_date: end_date(),
                        }
                    }
                }
            }
            div { class: "tp-chart-row",
                div { class: "tp-chart-panel",
                    if chart_query.is_loading() {
                        div { class: "tp-chart-skeleton", style: "height:310px" }
                    } else {
                        DurationChart {
                            entries,
                            kind: DurationKind::TaskInstance,
                            timezone: timezone.clone(),
                            language: shell.language(),
                            width_px: None,
                            now_ms: chart_now_ms,
                            on_bar_click: None,
                        }
                    }
                }
            }
        }
    }
}

/// `{task_id}` or `{task_group_id}` query fragment, the same pair `TaskInstances.tsx:435` sends.
fn task_scope(task_id: Option<&str>, group_id: Option<&str>) -> String {
    match (group_id, task_id) {
        (Some(group), _) => format!("&task_group_id={}", encode(group)),
        (None, Some(task)) => format!("&task_id={}", encode(task)),
        (None, None) => String::new(),
    }
}

pub(crate) fn task_path(dag_id: &str, task_id: Option<&str>, group_id: Option<&str>) -> String {
    match (group_id, task_id) {
        (Some(group), _) => format!("/dags/{dag_id}/tasks/group/{group}"),
        (None, Some(task)) => format!("/dags/{dag_id}/tasks/{task}"),
        (None, None) => format!("/dags/{dag_id}/tasks"),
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

fn iso(value: chrono::DateTime<Utc>) -> String {
    value.to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn hours_ago(now: chrono::DateTime<Utc>, hours: i64) -> String {
    iso(now - Duration::hours(hours))
}

fn encode(value: &str) -> String {
    percent_encoding::utf8_percent_encode(value, percent_encoding::NON_ALPHANUMERIC).to_string()
}

fn calendar_icon(size: &str) -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "{size}",
            height: "{size}",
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
