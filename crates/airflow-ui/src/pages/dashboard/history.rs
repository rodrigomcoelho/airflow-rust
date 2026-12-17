//! Historical metrics (`pages/Dashboard/HistoricalMetrics/*`).
//!
//! Two bordered cards with one bar per state. Dag runs always render their four states, including
//! zeros; task instances render only non-zero states, sorted with the reference's comparator
//! (`TaskInstanceMetrics.tsx:96-99`), whose V8 binary-insertion order is reproduced by
//! [`sort_task_states`] and pinned by a unit test.

use dioxus::prelude::*;

use airflow_ui_api::dto::dashboard::{AssetEventCollection, HistoricalMetricData};
use airflow_ui_kit::components::{BadgeSize, StateBadge};
use airflow_ui_kit::state::{Palette, TaskState};
use airflow_ui_kit::table::format_number;

use crate::shell::context::use_shell;

use super::assets::AssetEvents;
use super::icons::{fi_bar_chart, md_task, pi_books};

/// `DAGRUN_STATES` (`DagRunMetrics.tsx:37`).
pub(crate) const DAG_RUN_STATES: [&str; 4] = ["queued", "running", "success", "failed"];
/// `TASK_STATES` (`TaskInstanceMetrics.tsx:32-47`), before sorting.
pub(crate) const TASK_STATES: [&str; 14] = [
    "queued",
    "running",
    "success",
    "failed",
    "skipped",
    "removed",
    "scheduled",
    "restarting",
    "up_for_retry",
    "up_for_reschedule",
    "upstream_failed",
    "deferred",
    "awaiting_input",
    "no_status",
];

/// `TASK_STATES.sort((a, b) => counts[a] > counts[b] ? -1 : 1)`.
///
/// V8 uses binary insertion sort for this length. Reimplementing that search (rather than a
/// stable sort) reproduces the reference's equal-count order, which is visible in the bars.
pub(crate) fn sort_task_states(
    counts: &std::collections::BTreeMap<String, i64>,
) -> Vec<&'static str> {
    let mut states = TASK_STATES.to_vec();
    for index in 1..states.len() {
        let pivot = states[index];
        let (mut left, mut right) = (0, index);
        while left < right {
            let middle = (left + right) / 2;
            if count(counts, pivot) > count(counts, states[middle]) {
                right = middle;
            } else {
                left = middle + 1;
            }
        }
        states.copy_within(left..index, left + 1);
        states[left] = pivot;
    }
    states
}

fn count(counts: &std::collections::BTreeMap<String, i64>, state: &str) -> i64 {
    *counts.get(state).unwrap_or(&0)
}

#[component]
pub(crate) fn HistorySection(
    data: Option<HistoricalMetricData>,
    loading: bool,
    asset_events: Option<AssetEventCollection>,
    assets_loading: bool,
    asset_order: String,
    on_asset_order: EventHandler<String>,
    start_date: String,
) -> Element {
    let shell = use_shell();
    rsx! {
        div { class: "dashboard-history",
            div { class: "dashboard-section-heading",
                {pi_books("1em")}
                h2 { class: "dashboard-section-title", "{shell.t(\"dashboard\", \"history\")}" }
            }
            div { class: "dashboard-history-grid",
                div { class: "dashboard-history-metrics",
                    if loading {
                        div { class: "dashboard-metric-skeletons",
                            div { class: "dashboard-metric-skeleton" }
                            div { class: "dashboard-metric-skeleton" }
                        }
                    } else if let Some(data) = data {
                        DagRunMetrics { data: data.clone(), start_date: start_date.clone() }
                        TaskInstanceMetrics { data, start_date }
                    }
                }
                div { class: "dashboard-history-assets",
                    AssetEvents {
                        data: asset_events,
                        loading: assets_loading,
                        order: asset_order,
                        on_order: on_asset_order,
                    }
                }
            }
        }
    }
}

#[component]
fn DagRunMetrics(data: HistoricalMetricData, start_date: String) -> Element {
    let shell = use_shell();
    let total: i64 = data.dag_run_states.values().sum();
    rsx! {
        div { class: "dashboard-metric-card",
            div { class: "dashboard-metric-card-heading",
                {fi_bar_chart("1em")}
                h2 { class: "dashboard-metric-card-title",
                    {shell.t_args(
                        "common",
                        "dagRun_other",
                        &airflow_ui_i18n::TranslateArgs::new().count(2.0),
                    )}
                }
            }
            hr { class: "dashboard-separator" }
            div { class: "dashboard-metric-stack",
                for state in DAG_RUN_STATES {
                    MetricSection {
                        kind: "dag_runs",
                        state: state.to_string(),
                        runs: count(&data.dag_run_states, state),
                        total,
                        capped: data.dag_run_counts_are_lower_bounds
                            && count(&data.dag_run_states, state) > 0,
                        is_total_truncated: data.dag_run_counts_are_lower_bounds,
                        start_date: start_date.clone(),
                    }
                }
            }
        }
    }
}

#[component]
fn TaskInstanceMetrics(data: HistoricalMetricData, start_date: String) -> Element {
    let shell = use_shell();
    let total: i64 = data.task_instance_states.values().sum();
    let sorted = sort_task_states(&data.task_instance_states);
    rsx! {
        div { class: "dashboard-metric-card dashboard-metric-card--tasks",
            div { class: "dashboard-metric-card-heading",
                {md_task("1em")}
                h2 { class: "dashboard-metric-card-title",
                    {shell.t_args(
                        "common",
                        "taskInstance_other",
                        &airflow_ui_i18n::TranslateArgs::new().count(2.0),
                    )}
                }
            }
            hr { class: "dashboard-separator" }
            div { class: "dashboard-metric-stack",
                for state in sorted {
                    if count(&data.task_instance_states, state) > 0 {
                        MetricSection {
                            kind: "task_instances",
                            state: state.to_string(),
                            runs: count(&data.task_instance_states, state),
                            total,
                            capped: data.task_instance_counts_are_lower_bounds
                                && count(&data.task_instance_states, state) > 0,
                            is_total_truncated: data.task_instance_counts_are_lower_bounds,
                            start_date: start_date.clone(),
                        }
                    }
                }
            }
        }
    }
}

#[component]
fn MetricSection(
    kind: String,
    state: String,
    runs: i64,
    total: i64,
    capped: bool,
    is_total_truncated: bool,
    start_date: String,
) -> Element {
    let shell = use_shell();
    let state_width = if capped {
        100.0
    } else if total == 0 {
        0.0
    } else {
        (runs as f64 / total as f64) * 100.0
    };
    let percent = (!is_total_truncated).then(|| {
        if total == 0 {
            "0".to_string()
        } else {
            format!("{:.2}", (runs as f64 / total as f64) * 100.0)
        }
    });
    let task_state = TaskState::from_api(&state);
    let bar_palette = match task_state {
        Some(_) => task_state.map_or(Palette::None, TaskState::palette),
        None => Palette::NoStatus,
    };
    let state_param = if kind == "task_instances" {
        "task_state"
    } else {
        "state"
    };
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair(state_param, &state)
        .append_pair("start_date_gte", &start_date)
        .finish();
    let href = format!("/{kind}?{query}");
    let label = shell.t("common", &format!("states.{}", state));
    let count_text = format!(
        "{}{}",
        format_number(runs.max(0) as usize),
        if capped { "+" } else { "" }
    );
    let background = if state == "no_status" {
        "none".to_string()
    } else {
        format!("var(--chakra-colors-{}-solid)", bar_palette.as_str())
    };
    // `DagRunMetrics.tsx:91-99` / `TaskInstanceMetrics.tsx:116-124`: the used bar rounds its top
    // start corner, the rest bar the other one.
    let used_radius = if state_width >= 100.0 { "5px" } else { "0" };
    let rest_radius = if runs == 0 { "5px" } else { "0" };
    let used_style = format!(
        "width:{state_width}%;background:{background};border-start-end-radius:{used_radius};\
         border-end-end-radius:{used_radius};"
    );
    let rest_style =
        format!("border-start-start-radius:{rest_radius};border-end-start-radius:{rest_radius};");
    rsx! {
        div { class: "dashboard-metric",
            div { class: "dashboard-metric-row",
                div { class: "dashboard-metric-label-group",
                    a { class: "dashboard-metric-badge-link", href: airflow_ui_api::with_base(&href),
                        StateBadge {
                            state: task_state,
                            size: BadgeSize::Md,
                            // `state === "no_status" ? null : state`: `null` still renders the
                            // dashed-circle icon.
                            show_icon: true,
                            "{count_text}"
                        }
                    }
                    p { class: "dashboard-metric-label", "{label}" }
                }
                if let Some(percent) = percent {
                    p { class: "dashboard-metric-percent", "{percent}%" }
                }
            }
            div { class: "dashboard-metric-bar",
                div {
                    class: "dashboard-metric-bar-used",
                    style: used_style,
                }
                div {
                    class: "dashboard-metric-bar-rest",
                    style: rest_style,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn task_states_follow_js_binary_insertion_sort() {
        let counts = BTreeMap::from([
            ("success".to_string(), 9),
            ("failed".to_string(), 2),
            ("scheduled".to_string(), 2),
            ("upstream_failed".to_string(), 2),
            ("running".to_string(), 1),
            ("skipped".to_string(), 1),
            ("queued".to_string(), 1),
            ("up_for_retry".to_string(), 1),
            ("deferred".to_string(), 1),
            ("awaiting_input".to_string(), 1),
            ("no_status".to_string(), 0),
        ]);
        let sorted: Vec<&str> = sort_task_states(&counts)
            .into_iter()
            .filter(|state| count(&counts, state) > 0)
            .collect();
        assert_eq!(
            sorted,
            [
                "success",
                "failed",
                "scheduled",
                "upstream_failed",
                "queued",
                "running",
                "skipped",
                "up_for_retry",
                "deferred",
                "awaiting_input"
            ]
        );
    }

    #[test]
    fn zero_counts_keep_their_place_at_the_end() {
        let counts = BTreeMap::new();
        assert_eq!(sort_task_states(&counts), TASK_STATES);
    }
}
