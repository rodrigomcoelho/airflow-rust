//! RT-19: the aggregate mapped task-instance pages.
//!
//! Ports `pages/MappedTaskInstance/{MappedTaskInstance,Header,Details}.tsx` (Apache
//! Airflow 3.4.0): the `DetailsLayout` shell with the aggregate header card (the task's mapped
//! summary: per-state counts, start, end and duration) and the Task Instances list at `/mapped`
//! over the shared task-instance table scoped to the task.
//!
//! The `details` tab shares that shell and reads no task instance: it renders the run summary and
//! the task definition (`GET /api/v2/dags/{dag_id}/tasks/{task_id}`).
//!
//! Named stand-ins:
//! - the clear action confirms on the live mapped rows instead of porting the reference dialog's
//!   dry-run preview and future/past options (same stand-in as the task-group actions);
//! - plugin tabs come from the shared shell.

use std::collections::BTreeMap;

use airflow_ui_api::dto::grid::GridTaskInstanceSummary;
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{
    Button, ButtonSize, ButtonVariant, Dialog, DialogSize, Palette, StateBadge, TaskState, Time,
    format_number, render_duration,
};
use dioxus::document::Title;
use dioxus::prelude::*;

use crate::data::config::use_config;
use crate::data::detail;
use crate::data::error::QueryError;
use crate::data::hooks::{MutationOptions, QueryOptions, use_mutation, use_query};
use crate::data::runs_server as server;
use crate::data::server_fns::{
    TASK_INSTANCES, task_instances_scoped, task_instances_scoped_key,
};
use crate::detail::DetailsLayout;
use crate::detail::model::NavTab;
use crate::shell::use_shell;

use super::TASK_INSTANCE_CSS;
use super::details::Row;
use super::header::task_icon;

fn mapped_base(dag_id: &str, run_id: &str, task_id: &str) -> String {
    format!("/dags/{dag_id}/runs/{run_id}/tasks/{task_id}/mapped")
}

/// The aggregate mapped shell: header, tabs and the task-instance table or the Details tab.
#[component]
pub(crate) fn MappedTaskInstancesPage(
    dag_id: String,
    run_id: String,
    task_id: String,
    details: bool,
) -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());

    // `MappedTaskInstance.tsx`: the streamed run summary holds the aggregate the header and the
    // tab count render.
    let summaries_query = use_query(
        detail::grid_summaries_key(&dag_id, &run_id),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                async move {
                    detail::grid_summaries(dag_id, run_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let summary = summaries_query
        .data
        .as_ref()
        .and_then(|runs| runs.iter().find(|run| run.run_id == run_id))
        .and_then(|run| run.task_instances.iter().find(|ti| ti.task_id == task_id))
        .cloned();

    // `_build_ti_summaries` counts the states in row order; the summary map is sorted, so the
    // list read restores the reference order of the header stats.
    // shortcut: the first 100 rows order the stats; a task with later rows introducing a new
    // state first would order that tail differently. Raise the limit with the loop family.
    let order_params = format!("task_id={}&sort=id&limit=100", encode(&task_id));
    let order_query = use_query(
        task_instances_scoped_key(&dag_id, &run_id, &order_params),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let query = order_params.clone();
                async move {
                    task_instances_scoped(dag_id, run_id, query)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: summary.is_some(),
            ..QueryOptions::default()
        },
    )?;
    let mut state_order: Vec<String> = Vec::new();
    if let Some(collection) = order_query.data.as_ref() {
        for instance in &collection.task_instances {
            let state = instance.state.clone().unwrap_or_else(|| "none".to_string());
            if !state_order.contains(&state) {
                state_order.push(state);
            }
        }
    }

    let count = summary
        .as_ref()
        .and_then(|summary| summary.child_states.as_ref())
        .map(|states| states.values().sum())
        .unwrap_or(0);
    let base = mapped_base(&dag_id, &run_id, &task_id);
    let tabs = vec![
        NavTab::new(
            format!(
                "{} [{}]",
                shell.t("dag", "tabs.taskInstances"),
                format_number(count.max(0) as usize)
            ),
            base.clone(),
        ),
        NavTab::new(shell.t("dag", "tabs.details"), format!("{base}/details")),
    ];
    let current_path = if details { format!("{base}/details") } else { base.clone() };
    let child_states = ordered_states(summary.as_ref(), &state_order);
    let title = format!("{task_id} - {instance_name}");

    let header = summary.as_ref().map(|summary| {
        rsx! {
            MappedTaskInstancesHeader {
                summary: summary.clone(),
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                child_states: child_states.clone(),
            }
        }
    });

    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: "{TASK_INSTANCE_CSS}" }
        super::super::runs::PageToasterProvider {
            div { class: "ti-page", style: "display:contents",
                DetailsLayout {
                    dag_id: dag_id.clone(),
                    run_id: Some(run_id.clone()),
                    task_id: Some(task_id.clone()),
                    map_index: "-1".to_string(),
                    is_mapped_route: true,
                    tabs,
                    current_path,
                    plugin_destination: "task_instance".to_string(),
                    header,
                    if details {
                        MappedTaskDetails {
                            dag_id: dag_id.clone(),
                            task_id: task_id.clone(),
                            summary,
                            child_states,
                        }
                    } else {
                        crate::pages::runs::TaskInstancesTable {
                            dag_id: dag_id.clone(),
                            run_id: run_id.clone(),
                            task_id: task_id.clone(),
                            path: base.clone(),
                        }
                    }
                }
            }
        }
    }
}

/// `MappedTaskInstance/Details.tsx`: the run summary and the task definition.
#[component]
fn MappedTaskDetails(
    dag_id: String,
    task_id: String,
    summary: Option<GridTaskInstanceSummary>,
    child_states: Vec<(String, i64)>,
) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    let task_query = use_query(
        detail::task_key(&dag_id, &task_id),
        {
            let dag_id = dag_id.clone();
            let task_id = task_id.clone();
            move || {
                let dag_id = dag_id.clone();
                let task_id = task_id.clone();
                async move {
                    detail::task(dag_id, task_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let task = task_query.data.as_ref();
    let text = |value: Option<String>| value.unwrap_or_default();
    let number = |value: Option<f64>| value.map(|value| value.to_string()).unwrap_or_default();
    let state = summary.as_ref().and_then(|summary| summary.state.clone());
    let start = summary.as_ref().and_then(|summary| summary.min_start_date.clone());
    let end = summary.as_ref().and_then(|summary| summary.max_end_date.clone());
    // `getElapsedSeconds` counts an absent end date as still running.
    let now = shell.data.read().now().to_rfc3339();
    let duration = elapsed(
        start.as_deref(),
        Some(end.as_deref().unwrap_or(&now)),
        &shell.language(),
    );

    rsx! {
        div { class: "ti-details",
            table { class: "ti-table",
                tbody {
                    Row { label: shell.t("common", "overallStatus"),
                        span { class: "ti-state",
                            StateBadge { state: state.as_deref().and_then(TaskState::from_api) }
                            {state.clone().unwrap_or_else(|| shell.t("common", "states.no_status"))}
                        }
                    }
                    for (state, count) in &child_states {
                        Row { key: "{state}", label: count_label(&shell, state),
                            {state_count(state, *count)}
                        }
                    }
                    Row { label: shell.t("common", "taskId"), "{task_id}" }
                    Row { label: shell.t("common", "task.operator"),
                        {text(task.and_then(|task| task.operator_name.clone()))}
                    }
                    Row { label: shell.t("common", "task.triggerRule"),
                        {text(task.and_then(|task| task.trigger_rule.clone()))}
                    }
                    Row { label: shell.t("common", "dagDetails.owner"),
                        {text(task.and_then(|task| task.owner.clone()))}
                    }
                    Row { label: shell.t("common", "task.retries"),
                        {number(task.and_then(|task| task.retries))}
                    }
                    Row { label: shell.t("common", "taskInstance.pool"),
                        {text(task.and_then(|task| task.pool.clone()))}
                    }
                    Row { label: shell.t("common", "taskInstance.poolSlots"),
                        {number(task.and_then(|task| task.pool_slots))}
                    }
                    Row { label: shell.t("common", "taskInstance.queue"),
                        {text(task.and_then(|task| task.queue.clone()))}
                    }
                    Row { label: shell.t("common", "taskInstance.priorityWeight"),
                        {number(task.and_then(|task| task.priority_weight))}
                    }
                    Row { label: shell.t("common", "task.dependsOnPast"),
                        {text(task.map(|task| task.depends_on_past.to_string()))}
                    }
                    Row { label: shell.t("common", "task.waitForDownstream"),
                        {text(task.map(|task| task.wait_for_downstream.to_string()))}
                    }
                    Row { label: shell.t("common", "startDate"),
                        Time { datetime: start, timezone: timezone.clone() }
                    }
                    Row { label: shell.t("common", "endDate"),
                        Time { datetime: end, timezone: timezone.clone() }
                    }
                    Row { label: shell.t("common", "duration"), "{duration}" }
                    Row { label: shell.t("common", "taskInstance.dagVersion"),
                        {text(summary.and_then(|summary| summary.dag_version_number).map(|version| version.to_string()))}
                    }
                }
            }
        }
    }
}

/// `MappedTaskInstance/Header.tsx`: the task's summary, not one instance.
#[component]
fn MappedTaskInstancesHeader(
    summary: GridTaskInstanceSummary,
    dag_id: String,
    run_id: String,
    task_id: String,
    child_states: Vec<(String, i64)>,
) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    let count = child_states
        .iter()
        .map(|(_, count)| count)
        .sum::<i64>()
        .max(0);
    let title = format!(
        "{} [{}]",
        summary.task_display_name,
        format_number(count as usize)
    );
    let state = summary.state.as_deref().and_then(TaskState::from_api);
    let state_label = summary
        .state
        .as_deref()
        .map(|state| shell.t("common", &format!("states.{state}")))
        .unwrap_or_default();

    let mut stats: Vec<Element> = child_states
        .iter()
        .map(|(state, count)| stat_cell(count_label(&shell, state), state_count(state, *count)))
        .collect();
    stats.push(stat_cell(
        shell.t("common", "startDate"),
        rsx! { Time { datetime: summary.min_start_date.clone(), timezone: timezone.clone() } },
    ));
    stats.push(stat_cell(
        shell.t("common", "endDate"),
        rsx! { Time { datetime: summary.max_end_date.clone(), timezone: timezone.clone() } },
    ));
    if summary.max_end_date.is_some() {
        stats.push(stat_cell(
            shell.t("common", "duration"),
            rsx! { {elapsed(summary.min_start_date.as_deref(), summary.max_end_date.as_deref(), &shell.language())} },
        ));
    }

    rsx! {
        div { class: "ti-header",
            section { class: "ti-header-card", "data-testid": "header-card",
                div { class: "ti-header-card__top",
                    div { class: "ti-header-card__identity",
                        span { class: "ti-header-card__icon", aria_hidden: "true", {task_icon()} }
                        div { class: "ti-header-card__name",
                            div { class: "ti-header-card__type", {shell.t("common", "taskInstance_one")} }
                            h2 { class: "ti-header-card__title", "{title}" }
                        }
                        div { class: "ti-header-card__subtitle",
                            Time { datetime: summary.min_start_date.clone(), timezone: timezone.clone() }
                        }
                        if summary.state.is_some() {
                            StateBadge { state, children: Some(rsx! { "{state_label}" }) }
                        }
                    }
                    div { class: "ti-header-card__actions",
                        MappedClearButton {
                            dag_id,
                            run_id,
                            task_id,
                        }
                    }
                }
                div { class: "ti-header-card__stats",
                    for stat in stats {
                        {stat}
                    }
                }
            }
        }
    }
}

/// `components/Clear/TaskInstance/ClearTaskInstanceButton.tsx` with `allMapped`: the reference
/// sends the task id alone, which the row-level DTO cannot express, so the live mapped rows are
/// cleared one by one (the task-group actions use the same stand-in).
#[component]
fn MappedClearButton(dag_id: String, run_id: String, task_id: String) -> Element {
    let shell = use_shell();
    let mut open = use_signal(|| false);
    let mut open_for_success = open;
    let enabled = open();
    let label = shell.t("dags", "runAndTaskActions.clearAllMapped.buttonTooltip");
    let title = shell.t("dags", "runAndTaskActions.clearAllMapped.title");
    let cancel = shell.t("common", "modal.cancel");
    let confirm = shell.t("common", "modal.confirm");

    // shortcut: the dialog clears the first 100 mapped rows; upgrade with the bulk task_ids clear
    // when the DTO carries it.
    let list_params = format!("task_id={}&limit=100", encode(&task_id));
    let list_query = use_query(
        task_instances_scoped_key(&dag_id, &run_id, &list_params),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let query = list_params.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let query = query.clone();
                async move {
                    task_instances_scoped(dag_id, run_id, query)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled,
            ..QueryOptions::default()
        },
    )?;
    let instances = list_query
        .data
        .clone()
        .unwrap_or_else(airflow_ui_api::dto::runs::TaskInstanceCollection::empty);
    // The dialog names the rows it will send, not the endpoint's total: the request is capped at
    // the same 100 rows the list read below asks for.
    let affected = shell.t_args(
        "dags",
        "runAndTaskActions.affectedTasks.title",
        &TranslateArgs::new().count(instances.task_instances.len() as f64),
    );
    let request = airflow_ui_api::dto::runs::TaskInstanceClearRequest {
        task_instances: instances
            .task_instances
            .iter()
            .map(
                |ti| airflow_ui_api::dto::runs::TaskInstanceClearTarget {
                    dag_id: ti.dag_id.clone(),
                    dag_run_id: ti.dag_run_id.clone(),
                    task_id: ti.task_id.clone(),
                    map_index: ti.map_index,
                    region_id: ti.region_id.clone(),
                    region_index: ti.region_index,
                },
            )
            .collect(),
        dry_run: false,
        only_failed: false,
        include_upstream: false,
        include_downstream: false,
        include_future: false,
        include_past: false,
        prevent_running_task: false,
        note: None,
    };
    let clear = use_mutation(
        move |()| {
            let request = request.clone();
            async move {
                server::task_instances_clear(request)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        MutationOptions {
            invalidate: vec![TASK_INSTANCES],
            on_success: Some(EventHandler::new(move |_| open_for_success.set(false))),
            ..MutationOptions::default()
        },
    );

    rsx! {
        Button {
            variant: ButtonVariant::Outline,
            size: ButtonSize::Sm,
            class: "airflow-icon-button",
            aria_label: label.clone(),
            title: label,
            onclick: move |_| open.set(true),
            {redo_icon()}
        }
        Dialog {
            open: open(),
            title,
            size: DialogSize::Md,
            on_open_change: move |next| open.set(next),
            footer: rsx! {
                Button {
                    variant: ButtonVariant::Outline,
                    onclick: move |_| open.set(false),
                    "{cancel}"
                }
                Button {
                    disabled: clear.is_pending(),
                    onclick: move |_| clear.mutate().call(()),
                    "{confirm}"
                }
            },
            p { "{affected}" }
            if let Some(error) = clear.error() {
                p { "{error.message}" }
            }
        }
    }
}

/// The per-state counts in `state_order`; the states it does not name follow.
fn ordered_states(
    summary: Option<&GridTaskInstanceSummary>,
    state_order: &[String],
) -> Vec<(String, i64)> {
    let mut states: BTreeMap<String, i64> = summary
        .and_then(|summary| summary.child_states.clone())
        .unwrap_or_default();
    let mut ordered: Vec<(String, i64)> = state_order
        .iter()
        .filter_map(|state| states.remove_entry(state))
        .collect();
    ordered.extend(states);
    ordered
}

fn count_label(shell: &crate::shell::ShellContext, state: &str) -> String {
    let state_label = shell.t("common", &format!("states.{state}"));
    shell.t_args(
        "common",
        "total",
        &TranslateArgs::new().var("state", state_label.as_str()),
    )
}

fn state_count(state: &str, count: i64) -> Element {
    rsx! {
        div { class: "ti-mapped-count",
            {state_swatch(state)}
            "{format_number(count.max(0) as usize)}"
        }
    }
}

fn state_swatch(state: &str) -> Element {
    let palette = TaskState::from_api(state).map_or(Palette::None, TaskState::palette);
    rsx! {
        span {
            class: "ti-mapped-swatch",
            aria_hidden: "true",
            style: palette.css_vars(),
        }
    }
}

/// One labelled stat cell (`HeaderCard.tsx:71-85`).
fn stat_cell(label: String, value: Element) -> Element {
    rsx! {
        div { class: "ti-header-stat", "data-testid": "stat",
            div { class: "ti-header-stat__label", "{label}" }
            div { class: "ti-header-stat__value", {value} }
        }
    }
}

/// `formatElapsed(min_start_date, max_end_date)`.
fn elapsed(start: Option<&str>, end: Option<&str>, language: &str) -> String {
    let (Some(start), Some(end)) = (start, end) else {
        return String::new();
    };
    let (Some(start), Some(end)) = (
        airflow_ui_kit::parse_datetime(start),
        airflow_ui_kit::parse_datetime(end),
    ) else {
        return String::new();
    };
    let seconds = (end - start).num_milliseconds() as f64 / 1000.0;
    render_duration(Some(seconds), language).unwrap_or_default()
}

fn encode(value: &str) -> String {
    percent_encoding::utf8_percent_encode(value, percent_encoding::NON_ALPHANUMERIC).to_string()
}

fn redo_icon() -> Element {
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
            path { d: "M9 14 4 9l5-5" }
            path { d: "M4 9h10.5a5.5 5.5 0 0 1 0 11H11" }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_state_counts_keep_the_row_order_and_the_unseen_tail() {
        let summary: GridTaskInstanceSummary = serde_json::from_value(serde_json::json!({
            "task_id": "extract", "task_display_name": "extract", "state": "failed",
            "child_states": {"failed": 1, "running": 4, "success": 2},
            "min_start_date": null, "max_end_date": null
        }))
        .expect("summary");
        let order = ["success", "failed", "queued"].map(String::from);
        assert_eq!(
            ordered_states(Some(&summary), &order),
            [("success".into(), 2), ("failed".into(), 1), ("running".into(), 4)]
        );
        assert!(ordered_states(None, &order).is_empty());
    }

    #[test]
    fn the_elapsed_span_uses_the_shared_duration_format() {
        assert_eq!(
            elapsed(Some("2026-01-15T07:00:07Z"), Some("2026-01-15T07:00:15Z"), "en"),
            "8s"
        );
        assert_eq!(elapsed(None, Some("2026-01-15T07:00:15Z"), "en"), "");
    }
}
