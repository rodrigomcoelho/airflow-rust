//! RT-20: `/dags/:dag_id/runs/:run_id/tasks/group/:group_id` and its `iterations` tab.
//!
//! Ports `pages/GroupTaskInstance/{GroupTaskInstance,GroupTaskInstances,Header}.tsx` (Apache
//! Airflow 3.4.0): the `DetailsLayout` shell, the group header card (state, per-state counts,
//! dates, duration) and the Task Instances tab (the shared task-instance table scoped to the
//! group). `GroupTaskInstances.tsx` renders the same `TaskInstances` component as the global list,
//! so the tab mounts [`crate::pages::runs::TaskInstancesTable`] with the route's group.
//!
//! Named stand-ins:
//! - the `iterations` tab needs the loop summary read, which the native API does not expose yet
//!   (loops are not scheduled natively); it renders the reference's empty state;
//! - loop outcome stats and the loop documentation on the header wait for the same read;
//! - group clear/mark-as actions and the map-index switcher stay with their units.

use airflow_ui_api::dto::grid::{GridNode, GridTaskInstanceSummary};
use airflow_ui_i18n::TranslateArgs;
use dioxus::document::Title;
use dioxus::prelude::*;

use airflow_ui_kit::{Time, format_number, render_duration};

use crate::data::config::use_config;
use crate::data::detail;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::detail::DetailsLayout;
use crate::detail::model::NavTab;
use crate::shell::{ShellContext, use_shell};

use super::actions::GroupActions;
use super::card::{DocButton, Stat, card, group_icon};

/// Which tab of the in-run group page a route renders.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GroupTab {
    /// The index route: the group's task instances.
    TaskInstances,
    /// `iterations`: every pass of a looped group.
    Iterations,
}

impl GroupTab {
    fn path(self, dag_id: &str, run_id: &str, group_id: &str) -> String {
        let base = format!("/dags/{dag_id}/runs/{run_id}/tasks/group/{group_id}");
        match self {
            Self::TaskInstances => base,
            Self::Iterations => format!("{base}/iterations"),
        }
    }
}

/// The group page: header, tabs and the selected tab's content.
#[component]
pub(crate) fn GroupTaskInstancePage(
    dag_id: String,
    run_id: String,
    group_id: String,
    tab: GroupTab,
) -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());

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
    let summary: Option<GridTaskInstanceSummary> = summaries_query
        .data
        .as_ref()
        .and_then(|runs| runs.iter().find(|run| run.run_id == run_id))
        .and_then(|run| {
            run.task_instances
                .iter()
                .find(|ti| ti.task_id == group_id)
                .cloned()
        });

    let structure_query = use_query(detail::grid_structure_key("limit=1"), {
        let dag_id = dag_id.clone();
        move || {
            let dag_id = dag_id.clone();
            async move {
                crate::data::grid::grid_structure(dag_id, "limit=1".to_string())
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        }
    }, QueryOptions::default())?;
    let group_node = structure_query
        .data
        .as_ref()
        .and_then(|nodes| find_node(nodes, &group_id));
    let is_loop = group_node.is_some_and(|node| node.is_loop == Some(true));

    // `_build_ti_summaries` counts states in task-id order, so the header keeps that order; the
    // summary map itself is sorted, hence the extra ordered read. The list sorts by id, which
    // follows task creation order.
    // shortcut: the first 100 rows order the stats; a group whose later rows introduce a new
    // state first would order that tail differently. Raise the limit with the loop family.
    // `sort` is the list reader's order key (ascending id, i.e. task creation order).
    let order_params = format!("task_group_id={}&sort=id&limit=100", encode(&group_id));
    let order_query = use_query(
        crate::data::server_fns::task_instances_scoped_key(&dag_id, &run_id, &order_params),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let query = order_params.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let query = query.clone();
                async move {
                    crate::data::server_fns::task_instances_scoped(dag_id, run_id, query)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let state_order: Vec<String> = order_query
        .data
        .as_ref()
        .map(|collection| {
            let mut seen: Vec<String> = Vec::new();
            for instance in &collection.task_instances {
                let state = instance.state.clone().unwrap_or_else(|| "none".to_string());
                if !seen.contains(&state) {
                    seen.push(state);
                }
            }
            seen
        })
        .unwrap_or_default();

    let current_path = tab.path(&dag_id, &run_id, &group_id);
    let tabs = group_tabs(&shell, &dag_id, &run_id, &group_id, is_loop);
    let header = summary.as_ref().map(|summary| {
        group_header(
            &shell,
            summary,
            group_node,
            &state_order,
            (&dag_id, &run_id, &group_id),
        )
    });
    let title = format!("{group_id} - {instance_name}");

    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: super::TASK_PAGES_CSS }
        style { dangerous_inner_html: super::TIME_RANGE_CSS }
        style { dangerous_inner_html: airflow_ui_widgets::markdown::MARKDOWN_CSS }
        super::super::runs::PageToasterProvider {
            div { class: "tp-page tp-group-page", style: "display: contents",
            DetailsLayout {
                dag_id: dag_id.clone(),
                run_id: Some(run_id.clone()),
                group_id: Some(group_id.clone()),
                tabs,
                current_path: current_path.clone(),
                plugin_destination: String::new(),
                header,
                {
                    match tab {
                        GroupTab::TaskInstances => rsx! {
                            crate::pages::runs::TaskInstancesTable {
                                dag_id: dag_id.clone(),
                                run_id: run_id.clone(),
                                group_id: group_id.clone(),
                                path: current_path.clone(),
                            }
                        },
                        GroupTab::Iterations => rsx! {
                            IterationsTab {}
                        },
                    }
                }
            }
            }
        }
    }
}

/// `LoopIterations.tsx:81-86`: the empty state until the loop summary read lands.
#[component]
fn IterationsTab() -> Element {
    let shell = use_shell();
    let model = shell.t("dag", "loop.iterations");
    rsx! {
        p { class: "tp-iterations-empty",
            {
                shell.t_args(
                    "common",
                    "noItemsFound",
                    &TranslateArgs::new().var("modelName", model.as_str()),
                )
            }
        }
    }
}

fn group_tabs(
    shell: &ShellContext,
    dag_id: &str,
    run_id: &str,
    group_id: &str,
    is_loop: bool,
) -> Vec<NavTab> {
    let base = format!("/dags/{dag_id}/runs/{run_id}/tasks/group/{group_id}");
    let mut tabs = vec![NavTab::new(shell.t("dag", "tabs.taskInstances"), base.clone())];
    if is_loop {
        tabs.push(NavTab::new(
            shell.t("dag", "loop.iterations"),
            format!("{base}/iterations"),
        ));
    }
    tabs
}

fn group_header(
    shell: &ShellContext,
    summary: &GridTaskInstanceSummary,
    node: Option<&GridNode>,
    state_order: &[String],
    coordinates: (&str, &str, &str),
) -> Element {
    let (dag_id, run_id, group_id) = coordinates;
    let mut stats = Vec::new();
    if let Some(child_states) = &summary.child_states {
        for state in state_order {
            if let Some(count) = child_states.get(state) {
                stats.push(state_stat(shell, state, *count));
            }
        }
        for (state, count) in child_states {
            if !state_order.contains(state) {
                stats.push(state_stat(shell, state, *count));
            }
        }
    }
    stats.push(Stat {
        label: shell.t("common", "startDate"),
        value: rsx! {
            Time { datetime: summary.min_start_date.clone(), timezone: shell.timezone() }
        },
    });
    stats.push(Stat {
        label: shell.t("common", "endDate"),
        value: rsx! {
            Time { datetime: summary.max_end_date.clone(), timezone: shell.timezone() }
        },
    });
    if summary.max_end_date.is_some() {
        stats.push(Stat {
            label: shell.t("common", "duration"),
            value: rsx! { {elapsed(summary.min_start_date.as_deref(), summary.max_end_date.as_deref(), &shell.language())} },
        });
    }
    let doc = node.and_then(|node| node.doc_md.clone());
    let actions = rsx! {
        if let Some(doc) = doc {
            DocButton {
                label: shell.t("common", "docs.documentation"),
                title: shell.t("common", "taskGroup.documentation"),
                source: doc,
            }
        }
        GroupActions {
            dag_id: dag_id.to_string(),
            run_id: run_id.to_string(),
            group_id: group_id.to_string(),
        }
    };
    card(
        group_icon(),
        "taskGroup",
        summary.task_display_name.clone(),
        Some(rsx! {
            Time { datetime: summary.min_start_date.clone(), timezone: shell.timezone() }
        }),
        summary.state.as_deref(),
        stats,
        Some(actions),
    )
}

fn state_stat(shell: &ShellContext, state: &str, count: i64) -> Stat {
    let state_label = shell.t("common", &format!("states.{state}"));
    Stat {
        label: shell.t_args(
            "common",
            "total",
            &TranslateArgs::new().var("state", state_label.as_str()),
        ),
        value: rsx! { {format_number(count.max(0) as usize)} },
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

fn find_node<'a>(nodes: &'a [GridNode], target: &str) -> Option<&'a GridNode> {
    nodes.iter().find_map(|node| {
        if node.id == target {
            return Some(node);
        }
        node.children
            .as_deref()
            .and_then(|children| find_node(children, target))
    })
}

fn encode(value: &str) -> String {
    percent_encoding::utf8_percent_encode(value, percent_encoding::NON_ALPHANUMERIC).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_group_paths_round_trip() {
        assert_eq!(
            GroupTab::TaskInstances.path("d", "r", "g"),
            "/dags/d/runs/r/tasks/group/g"
        );
        assert_eq!(
            GroupTab::Iterations.path("d", "r", "g"),
            "/dags/d/runs/r/tasks/group/g/iterations"
        );
    }
}
