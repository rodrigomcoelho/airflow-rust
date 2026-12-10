//! RT-19: the aggregate mapped task-instance pages.
//!
//! Ports `pages/MappedTaskInstance/{MappedTaskInstance,Header,Details}.tsx` (Apache Airflow
//! 3.4.0): the `DetailsLayout` shell with the aggregate header card (the task's mapped summary:
//! per-state counts, start, end and duration), the Task Instances list at `/mapped` (the shared
//! task-instance table scoped to the task) and the Details tab at `/mapped/details`.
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
use serde::{Deserialize, Serialize};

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
use super::header::task_icon;

/// Which aggregate mapped page a route renders.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MappedTab {
    /// The index route: the mapped task instances of the task in this run.
    Instances,
    /// `details`: the aggregate task metadata.
    Details,
}

impl MappedTab {
    fn path(self, dag_id: &str, run_id: &str, task_id: &str) -> String {
        let base = mapped_base(dag_id, run_id, task_id);
        match self {
            Self::Instances => base,
            Self::Details => format!("{base}/details"),
        }
    }
}

fn mapped_base(dag_id: &str, run_id: &str, task_id: &str) -> String {
    format!("/dags/{dag_id}/runs/{run_id}/tasks/{task_id}/mapped")
}

/// The aggregate mapped page: header, tabs and the selected tab's content.
#[component]
pub(crate) fn MappedTaskInstancesPage(
    dag_id: String,
    run_id: String,
    task_id: String,
    tab: MappedTab,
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

    // `Details.tsx` reads the full task; the shared detail read only keeps the breadcrumb fields.
    let task_query = use_query(
        mapped_task_key(&dag_id, &task_id),
        {
            let dag_id = dag_id.clone();
            let task_id = task_id.clone();
            move || {
                let dag_id = dag_id.clone();
                let task_id = task_id.clone();
                async move {
                    mapped_task(dag_id, task_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: tab == MappedTab::Details,
            ..QueryOptions::default()
        },
    )?;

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
    let current_path = tab.path(&dag_id, &run_id, &task_id);
    let title = format!("{task_id} - {instance_name}");

    let header = summary.as_ref().map(|summary| {
        rsx! {
            MappedTaskInstancesHeader {
                summary: summary.clone(),
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                state_order: state_order.clone(),
            }
        }
    });
    let content = match tab {
        MappedTab::Instances => rsx! {
            crate::pages::runs::TaskInstancesTable {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                path: base.clone(),
            }
        },
        MappedTab::Details => rsx! {
            MappedTaskDetailsTab {
                task_id: task_id.clone(),
                summary: summary.clone(),
                details: task_query.data.clone(),
                state_order: state_order.clone(),
            }
        },
    };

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
                    {content}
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
    state_order: Vec<String>,
) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    let count = child_states(&summary)
        .values()
        .copied()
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

    let mut stats = Vec::new();
    let states = child_states(&summary);
    for state in &state_order {
        if let Some(stat) = states.get(state).map(|count| state_stat(&shell, state, *count)) {
            stats.push(stat);
        }
    }
    for (state, count) in &states {
        if !state_order.contains(state) {
            stats.push(state_stat(&shell, state, *count));
        }
    }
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
            rsx! { {elapsed(summary.min_start_date.as_deref(), summary.max_end_date.as_deref())} },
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

/// `MappedTaskInstance/Details.tsx`: the aggregate metadata table.
#[component]
fn MappedTaskDetailsTab(
    task_id: String,
    summary: Option<GridTaskInstanceSummary>,
    details: Option<MappedTaskDetails>,
    state_order: Vec<String>,
) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    let states = summary
        .as_ref()
        .map(child_states)
        .unwrap_or_default();
    let state = summary
        .as_ref()
        .and_then(|summary| summary.state.as_deref())
        .and_then(TaskState::from_api);
    let state_text = summary
        .as_ref()
        .and_then(|summary| summary.state.clone())
        .unwrap_or_else(|| shell.t("common", "states.no_status"));
    let mut ordered: Vec<(String, i64)> = Vec::new();
    for state in &state_order {
        if let Some(count) = states.get(state) {
            ordered.push((state.clone(), *count));
        }
    }
    for (state, count) in &states {
        if !state_order.contains(state) {
            ordered.push((state.clone(), *count));
        }
    }
    let value = |value: Option<String>| value.unwrap_or_default();
    let number = |value: Option<f64>| number_text(value);
    let flag = |value: Option<bool>| value.map(|value| value.to_string()).unwrap_or_default();
    let task = details.as_ref();

    rsx! {
        div { class: "ti-details",
            table { class: "ti-table",
                tbody {
                    Row { label: shell.t("common", "overallStatus"),
                        span { class: "ti-state",
                            StateBadge { state }
                            "{state_text}"
                        }
                    }
                    for (state, count) in ordered {
                        Row { label: count_label(&shell, &state),
                            div { class: "ti-mapped-count",
                                {state_swatch(&state)}
                                "{format_number(count.max(0) as usize)}"
                            }
                        }
                    }
                    Row { label: shell.t("common", "taskId"), "{task_id}" }
                    Row { label: shell.t("common", "task.operator"), {value(task.and_then(|task| task.operator_name.clone()))} }
                    Row { label: shell.t("common", "task.triggerRule"), {value(task.and_then(|task| task.trigger_rule.clone()))} }
                    Row { label: shell.t("common", "dagDetails.owner"), {value(task.and_then(|task| task.owner.clone()))} }
                    Row { label: shell.t("common", "task.retries"), {number(task.and_then(|task| task.retries))} }
                    Row { label: shell.t("common", "taskInstance.pool"), {value(task.and_then(|task| task.pool.clone()))} }
                    Row { label: shell.t("common", "taskInstance.poolSlots"), {number(task.and_then(|task| task.pool_slots))} }
                    Row { label: shell.t("common", "taskInstance.queue"), {value(task.and_then(|task| task.queue.clone()))} }
                    Row { label: shell.t("common", "taskInstance.priorityWeight"), {number(task.and_then(|task| task.priority_weight))} }
                    Row { label: shell.t("common", "task.dependsOnPast"), {flag(task.and_then(|task| task.depends_on_past))} }
                    Row { label: shell.t("common", "task.waitForDownstream"), {flag(task.and_then(|task| task.wait_for_downstream))} }
                    Row { label: shell.t("common", "startDate"),
                        Time { datetime: summary.as_ref().and_then(|summary| summary.min_start_date.clone()), timezone: timezone.clone() }
                    }
                    Row { label: shell.t("common", "endDate"),
                        Time { datetime: summary.as_ref().and_then(|summary| summary.max_end_date.clone()), timezone: timezone.clone() }
                    }
                    Row { label: shell.t("common", "duration"),
                        {elapsed(
                            summary.as_ref().and_then(|summary| summary.min_start_date.as_deref()),
                            summary.as_ref().and_then(|summary| summary.max_end_date.as_deref()),
                        )}
                    }
                    Row { label: shell.t("common", "taskInstance.dagVersion"),
                        {summary.as_ref().and_then(|summary| summary.dag_version_number).map(|version| version.to_string()).unwrap_or_default()}
                    }
                }
            }
        }
    }
}

fn child_states(summary: &GridTaskInstanceSummary) -> BTreeMap<String, i64> {
    summary.child_states.clone().unwrap_or_default()
}

fn count_label(shell: &crate::shell::ShellContext, state: &str) -> String {
    let state_label = shell.t("common", &format!("states.{state}"));
    shell.t_args(
        "common",
        "total",
        &TranslateArgs::new().var("state", state_label.as_str()),
    )
}

fn state_stat(shell: &crate::shell::ShellContext, state: &str, count: i64) -> Element {
    stat_cell(
        count_label(shell, state),
        rsx! {
            div { class: "ti-mapped-count",
                {state_swatch(state)}
                "{format_number(count.max(0) as usize)}"
            }
        },
    )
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
fn elapsed(start: Option<&str>, end: Option<&str>) -> String {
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
    render_duration(Some(seconds)).unwrap_or_default()
}

/// Python renders whole numbers as floats; the reference prints them as numbers.
fn number_text(value: Option<f64>) -> String {
    value.map_or_else(String::new, |value| {
        if value.fract() == 0.0 {
            format!("{}", value as i64)
        } else {
            value.to_string()
        }
    })
}

fn encode(value: &str) -> String {
    percent_encoding::utf8_percent_encode(value, percent_encoding::NON_ALPHANUMERIC).to_string()
}

/// `GET /api/v2/dags/{dag_id}/tasks/{task_id}` (`routes/public/tasks.py`); the shared detail read
/// only parses the breadcrumb fields, so the aggregate Details tab reads the same endpoint here.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct MappedTaskDetails {
    #[serde(default)]
    pub operator_name: Option<String>,
    #[serde(default)]
    pub trigger_rule: Option<String>,
    #[serde(default)]
    pub owner: Option<String>,
    #[serde(default)]
    pub retries: Option<f64>,
    #[serde(default)]
    pub pool: Option<String>,
    #[serde(default)]
    pub pool_slots: Option<f64>,
    #[serde(default)]
    pub queue: Option<String>,
    #[serde(default)]
    pub priority_weight: Option<f64>,
    #[serde(default)]
    pub depends_on_past: Option<bool>,
    #[serde(default)]
    pub wait_for_downstream: Option<bool>,
}

pub fn mapped_task_key(dag_id: &str, task_id: &str) -> crate::data::QueryKey {
    crate::data::QueryKey::new("task_instance: mapped_task")
        .param("dag_id", dag_id)
        .param("task_id", task_id)
}

#[get("/ui/api/task_instance/mapped_task/{dag_id}/{task_id}")]
pub async fn mapped_task(
    dag_id: String,
    task_id: String,
) -> Result<MappedTaskDetails, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::{auth, server_fns};
        auth::require("can_read", "DAGs").await?;
        let body = airflow_api_core::ui::detail::task(&dag_id, &task_id)
            .await
            .map_err(server_fns::api_error)?
            .ok_or_else(|| {
                auth::server_error(
                    404,
                    format!(
                        "The Task with dag_id: `{dag_id}` and task_id: `{task_id}` was not found"
                    ),
                )
            })?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// The reference table's row: a label cell and a value cell.
#[component]
fn Row(label: String, children: Element) -> Element {
    rsx! {
        tr {
            td { class: "ti-table__label", "{label}" }
            td { {children} }
        }
    }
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
    fn every_aggregate_tab_has_its_path() {
        assert_eq!(
            MappedTab::Instances.path("etl", "run", "extract"),
            "/dags/etl/runs/run/tasks/extract/mapped"
        );
        assert_eq!(
            MappedTab::Details.path("etl", "run", "extract"),
            "/dags/etl/runs/run/tasks/extract/mapped/details"
        );
    }

    #[test]
    fn whole_numbers_lose_the_python_float_suffix() {
        assert_eq!(number_text(Some(0.0)), "0");
        assert_eq!(number_text(Some(1.0)), "1");
        assert_eq!(number_text(Some(1.5)), "1.5");
        assert_eq!(number_text(None), "");
    }

    #[test]
    fn the_elapsed_span_uses_the_shared_duration_format() {
        assert_eq!(
            elapsed(Some("2026-01-15T07:00:07Z"), Some("2026-01-15T07:00:15Z")),
            "8s"
        );
        assert_eq!(elapsed(None, Some("2026-01-15T07:00:15Z")), "");
    }
}
