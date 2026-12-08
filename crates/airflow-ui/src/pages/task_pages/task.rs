//! RT-21: `/dags/:dag_id/tasks/:task_id` and `/dags/:dag_id/tasks/group/:group_id`.
//!
//! Ports `pages/Task/{Task,Header,GroupTaskHeader}.tsx` (Apache Airflow 3.4.0): the
//! `DetailsLayout` shell, the task header card (or the task-group header), the tab strip and the
//! Overview tab ([`super::overview`]).
//!
//! The other tabs (`task_instances`, `required_actions`, `events`, plugin) keep the React SPA:
//! ownership names the two index shapes exactly, so an unported tab still falls back on a full
//! page load. The tab strip uses native anchors for the same reason, exactly like the Dag shell.
//!
//! Named stand-ins:
//! - the loop outcome stats and `LoopHistoryChart` need the loop family the native API does not
//!   expose yet, so a looped group shows no loop stats;
//! - group clear/mark-as actions stay with the row-action unit (they need the group clear and
//!   `taskGroupInstances` patch dialogs);
//! - the `NeedsReviewButton` card belongs to the HITL units.

use airflow_ui_api::dto::grid::GridNode;
use airflow_ui_i18n::TranslateArgs;
use dioxus::document::Title;
use dioxus::prelude::*;

use crate::data::config::use_config;
use crate::data::detail::{self, TaskSummary};
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns::TaskHitl;
use crate::detail::DetailsLayout;
use crate::detail::model::NavTab;
use crate::shell::use_shell;

use super::card::{DocButton, Stat, card, group_icon, task_icon};
use super::overview::{TaskOverview, task_path};

/// The Task page: header, tabs and the Overview content.
#[component]
pub(crate) fn TaskPage(
    dag_id: String,
    task_id: Option<String>,
    group_id: Option<String>,
) -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());

    let task_query = use_query(
        detail::task_key(&dag_id, task_id.as_deref().unwrap_or_default()),
        {
            let dag_id = dag_id.clone();
            let task_id = task_id.clone();
            move || {
                let dag_id = dag_id.clone();
                let task_id = task_id.clone().unwrap_or_default();
                async move {
                    detail::task(dag_id, task_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: task_id.is_some(),
            ..QueryOptions::default()
        },
    )?;
    let task = task_query.data.clone();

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
    }, QueryOptions {
        enabled: group_id.is_some(),
        ..QueryOptions::default()
    })?;
    let group = group_id
        .as_deref()
        .zip(structure_query.data.as_ref())
        .and_then(|(id, nodes)| find_node(nodes, id));

    // `useRequiredActionTabs`: the collection answers both "is there a HITL detail" and how many
    // answers still wait; a refused read hides the tab like an empty one.
    let hitl_params = match (task_id.as_deref(), group_id.as_deref()) {
        (Some(task), None) => format!("limit=100&task_id={}", encode(task)),
        (None, Some(group)) => {
            format!("limit=100&task_id_prefix_pattern={}", encode(group))
        }
        _ => String::new(),
    };
    let hitl_query = use_query(
        crate::data::server_fns::task_hitl_key(&dag_id, &hitl_params),
        {
            let dag_id = dag_id.clone();
            let query = hitl_params.clone();
            move || {
                let dag_id = dag_id.clone();
                let query = query.clone();
                async move {
                    crate::data::server_fns::task_hitl(dag_id, Some(query))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let hitl: Option<TaskHitl> = hitl_query.data.as_ref().map(|collection| TaskHitl {
        total_entries: collection.total_entries,
        pending_actions: collection
            .hitl_details
            .iter()
            .filter(|detail| {
                matches!(
                    detail.task_instance.state.as_deref(),
                    Some("deferred" | "awaiting_input")
                ) && !detail.response_received
            })
            .count() as i64,
    });

    let current_path = task_path(&dag_id, task_id.as_deref(), group_id.as_deref());
    let tabs = visible_tabs(&shell, task_tabs(&shell, &current_path, group_id.is_some()), hitl.as_ref());
    // `Task.tsx:70-71`: the header renders only when the record or the group node exists.
    let header = match (&task, group) {
        (Some(task), _) => Some(task_header(&shell, task)),
        (None, Some(node)) => Some(group_header(&shell, node)),
        (None, None) => None,
    };
    let display = group_id
        .clone()
        .or_else(|| task_id.clone())
        .unwrap_or_default();
    let model = group_id
        .as_ref()
        .map(|_| shell.t("common", "taskGroup_one"))
        .unwrap_or_else(|| shell.t("common", "task_one"));
    let missing = task_id.is_some()
        && !task_query.is_loading()
        && task_query.data.is_none()
        && task_query.error.is_none()
        && group_id.is_none();

    rsx! {
        Title { "{display} - {instance_name}" }
        style { dangerous_inner_html: super::TASK_PAGES_CSS }
        style { dangerous_inner_html: super::DAG_OVERVIEW_CSS }
        style { dangerous_inner_html: airflow_ui_widgets::markdown::MARKDOWN_CSS }
        super::super::runs::PageToasterProvider {
            DetailsLayout {
                dag_id: dag_id.clone(),
                task_id: task_id.clone(),
                group_id: group_id.clone(),
                tabs,
                current_path,
                plugin_destination: "task".to_string(),
                header,
                if missing {
                    h1 { class: "tp-missing",
                        {
                            shell.t_args(
                                "common",
                                "noItemsFound",
                                &TranslateArgs::new().var("modelName", model.as_str()),
                            )
                        }
                    }
                } else {
                    TaskOverview {
                        dag_id: dag_id.clone(),
                        task_id: task_id.clone(),
                        group_id: group_id.clone(),
                    }
                }
            }
        }
    }
}

fn task_header(shell: &crate::shell::ShellContext, task: &TaskSummary) -> Element {
    let title = match (&task.task_display_name, task.is_mapped) {
        (Some(name), true) => format!("{name} [ ]"),
        (Some(name), false) => name.clone(),
        (None, true) => format!("{} [ ]", task.task_id),
        (None, false) => task.task_id.clone(),
    };
    let stats = vec![
        Stat {
            label: shell.t("common", "task.operator"),
            value: rsx! { {task.operator_name.clone().unwrap_or_default()} },
        },
        Stat {
            label: shell.t("common", "task.triggerRule"),
            value: rsx! { {task.trigger_rule.clone().unwrap_or_default()} },
        },
    ];
    let actions = task.doc_md.as_ref().map(|doc| {
        rsx! {
            DocButton {
                label: shell.t("common", "docs.documentation"),
                title: shell.t("common", "task.documentation"),
                source: doc.clone(),
            }
        }
    });
    card(task_icon(), "task", title, None, None, stats, actions)
}

fn group_header(shell: &crate::shell::ShellContext, node: &GridNode) -> Element {
    let actions = node.doc_md.as_ref().map(|doc| {
        rsx! {
            DocButton {
                label: shell.t("common", "docs.documentation"),
                title: shell.t("common", "taskGroup.documentation"),
                source: doc.clone(),
            }
        }
    });
    card(
        group_icon(),
        "taskGroup",
        node.label.clone(),
        None,
        None,
        Vec::new(),
        actions,
    )
}

#[cfg(test)]
fn placeholder_group(group: &str) -> GridNode {
    GridNode {
        id: group.to_string(),
        label: group.to_string(),
        children: None,
        is_mapped: None,
        is_loop: None,
        loop_max_iterations: None,
        loop_exit_task_id: None,
        loop_exit_criteria_doc: None,
        setup_teardown_type: None,
        doc_md: None,
    }
}

/// `getGroupTask`: breadth-first, with the reference's shortcut for a qualified id.
fn find_node<'a>(nodes: &'a [GridNode], target: &str) -> Option<&'a GridNode> {
    let root = target.split('.').next().unwrap_or(target);
    let mut queue: Vec<&GridNode> = nodes.iter().collect();
    while let Some(node) = queue.first().copied() {
        queue.remove(0);
        if node.id == target {
            return Some(node);
        }
        if let Some(children) = &node.children {
            if node.id == root
                && target.contains('.')
                && let Some(child) = children.iter().find(|child| child.id == target)
            {
                return Some(child);
            }
            queue.extend(children);
        }
    }
    None
}

/// The tab list of `Task.tsx:44-56`: Overview, Task Instances, Required Actions and, for a task
/// only, the Audit Log. Plugin tabs are appended by the shell.
fn task_tabs(
    shell: &crate::shell::ShellContext,
    base: &str,
    is_group: bool,
) -> Vec<NavTab> {
    let mut tabs = vec![
        NavTab::new(shell.t("dag", "tabs.overview"), base.to_string()),
        NavTab::new(
            shell.t("dag", "tabs.taskInstances"),
            format!("{base}/task_instances"),
        ),
        NavTab::new(
            shell.t("dag", "tabs.requiredActions"),
            format!("{base}/required_actions"),
        ),
    ];
    if !is_group {
        tabs.push(NavTab::new(
            shell.t("dag", "tabs.auditLog"),
            format!("{base}/events"),
        ));
    }
    tabs
}

/// `useRequiredActionTabs`: hide the Required Actions tab without a HITL detail and label it with
/// the pending count when some wait.
fn visible_tabs(
    shell: &crate::shell::ShellContext,
    mut tabs: Vec<NavTab>,
    hitl: Option<&TaskHitl>,
) -> Vec<NavTab> {
    let has_data = hitl.is_some_and(|hitl| hitl.total_entries > 0);
    if !has_data {
        tabs.retain(|tab| !tab.href.ends_with("/required_actions"));
        return tabs;
    }
    let pending = hitl.map(|hitl| hitl.pending_actions).unwrap_or(0);
    if pending > 0
        && let Some(tab) = tabs
            .iter_mut()
            .find(|tab| tab.href.ends_with("/required_actions"))
    {
        tab.label = shell.t_args(
            "hitl",
            "requiredActionCount",
            &TranslateArgs::new().count(pending as f64),
        );
    }
    tabs
}

fn encode(value: &str) -> String {
    percent_encoding::utf8_percent_encode(value, percent_encoding::NON_ALPHANUMERIC).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: &str, children: Vec<GridNode>) -> GridNode {
        GridNode {
            id: id.to_string(),
            label: id.to_string(),
            children: Some(children),
            ..placeholder_group(id)
        }
    }

    #[test]
    fn a_group_is_found_at_any_depth() {
        let tree = vec![node(
            "a",
            vec![node("inner", vec![]), node("a.b", vec![node("leaf", vec![])])],
        )];
        assert_eq!(find_node(&tree, "a").map(|node| node.id.as_str()), Some("a"));
        assert_eq!(
            find_node(&tree, "leaf").map(|node| node.id.as_str()),
            Some("leaf")
        );
        assert_eq!(find_node(&tree, "missing"), None);
    }

    #[test]
    fn the_task_paths_are_relative_to_the_task_kind() {
        assert_eq!(task_path("d", Some("t"), None), "/dags/d/tasks/t");
        assert_eq!(task_path("d", None, Some("g")), "/dags/d/tasks/group/g");
    }
}
