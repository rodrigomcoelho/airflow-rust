//! RT-20 and RT-21: a task group in a run and tasks (or groups) outside a run.
//!
//! Ports `pages/GroupTaskInstance/*`, `pages/Task/{Task,Header,GroupTaskHeader}.tsx`,
//! `pages/Task/Overview/Overview.tsx`, `pages/TaskInstances/TaskInstances.tsx`,
//! `pages/HITLTaskInstances/HITLTaskInstances.tsx` and `pages/Events/Events.tsx` (Apache Airflow
//! 3.4.0): the `DetailsLayout` shell, the group and task header cards, the tab strip and the
//! `task_instances`, `required_actions` and `events` tabs.
//!
//! Ownership names the exact shapes (one `:param` segment each), never a prefix: the tab strip
//! links stay native anchors, and the unported plugin subtrees keep falling back to React on a
//! full page load, exactly like the Dag shell.
//!
//! Named stand-ins are listed on the page modules; the loop family (iterations rows, outcome
//! stats, loop history) has no native read yet.

mod actions;
mod card;
mod group;
mod overview;
mod task;

use dioxus::prelude::*;

use crate::Route;

use group::GroupTab;
use task::TaskTab;

/// No prefix: owning one would capture the family's unported plugin tabs.
pub(crate) const OWNED_PREFIXES: &[&str] = &[];
pub(crate) const OWNED_ROUTES: &[&str] = &[
    "/dags/:dag_id/runs/:run_id/tasks/group/:group_id",
    "/dags/:dag_id/runs/:run_id/tasks/group/:group_id/iterations",
    "/dags/:dag_id/tasks/:task_id",
    "/dags/:dag_id/tasks/:task_id/events",
    "/dags/:dag_id/tasks/:task_id/required_actions",
    "/dags/:dag_id/tasks/:task_id/task_instances",
    "/dags/:dag_id/tasks/group/:group_id",
    "/dags/:dag_id/tasks/group/:group_id/required_actions",
    "/dags/:dag_id/tasks/group/:group_id/task_instances",
];

/// The page recipes; every selector is scoped under `tp-`.
pub(crate) const TASK_PAGES_CSS: &str = include_str!("task_pages.css");
/// The dashboard's verified TimeRangeSelector recipes: the task Overview mounts the same control.
pub(crate) const TIME_RANGE_CSS: &str = include_str!("../dashboard/dashboard.css");

pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
        Route::GroupTaskInstances {
            dag_id,
            run_id,
            group_id,
        } => Some(rsx! {
            group::GroupTaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                group_id: group_id.clone(),
                tab: GroupTab::TaskInstances,
            }
        }),
        Route::GroupTaskInstanceIterations {
            dag_id,
            run_id,
            group_id,
        } => Some(rsx! {
            group::GroupTaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                group_id: group_id.clone(),
                tab: GroupTab::Iterations,
            }
        }),
        Route::TaskOverview { dag_id, task_id } => Some(rsx! {
            task::TaskPage {
                dag_id: dag_id.clone(),
                task_id: Some(task_id.clone()),
                group_id: None,
                tab: TaskTab::Overview,
            }
        }),
        Route::TaskTaskInstances { dag_id, task_id } => Some(rsx! {
            task::TaskPage {
                dag_id: dag_id.clone(),
                task_id: Some(task_id.clone()),
                group_id: None,
                tab: TaskTab::TaskInstances,
            }
        }),
        Route::TaskRequiredActions { dag_id, task_id } => Some(rsx! {
            task::TaskPage {
                dag_id: dag_id.clone(),
                task_id: Some(task_id.clone()),
                group_id: None,
                tab: TaskTab::RequiredActions,
            }
        }),
        Route::TaskEvents { dag_id, task_id } => Some(rsx! {
            task::TaskPage {
                dag_id: dag_id.clone(),
                task_id: Some(task_id.clone()),
                group_id: None,
                tab: TaskTab::Events,
            }
        }),
        Route::TaskGroupOverview { dag_id, group_id } => Some(rsx! {
            task::TaskPage {
                dag_id: dag_id.clone(),
                task_id: None,
                group_id: Some(group_id.clone()),
                tab: TaskTab::Overview,
            }
        }),
        Route::TaskGroupTaskInstances { dag_id, group_id } => Some(rsx! {
            task::TaskPage {
                dag_id: dag_id.clone(),
                task_id: None,
                group_id: Some(group_id.clone()),
                tab: TaskTab::TaskInstances,
            }
        }),
        Route::TaskGroupRequiredActions { dag_id, group_id } => Some(rsx! {
            task::TaskPage {
                dag_id: dag_id.clone(),
                task_id: None,
                group_id: Some(group_id.clone()),
                tab: TaskTab::RequiredActions,
            }
        }),
        _ => None,
    }
}

#[cfg(all(test, feature = "server"))]
mod server_tests {
    use crate::server::{is_server_fn, test_ssr::get};
    use dioxus::server::axum::http::{Method, StatusCode};

    #[tokio::test]
    async fn ssr_renders_the_task_shells() {
        for path in [
            "/dags/canary/runs/scheduled__1/tasks/group/group_a",
            "/dags/canary/runs/scheduled__1/tasks/group/group_a/iterations",
            "/dags/canary/tasks/extract",
            "/dags/canary/tasks/extract/task_instances",
            "/dags/canary/tasks/extract/required_actions",
            "/dags/canary/tasks/extract/events",
            "/dags/canary/tasks/group/group_a",
            "/dags/canary/tasks/group/group_a/task_instances",
            "/dags/canary/tasks/group/group_a/required_actions",
        ] {
            let (status, content_type, body) = get(path).await;
            assert_eq!(status, StatusCode::OK, "{path}");
            assert!(content_type.starts_with("text/html"), "{path}");
            assert!(body.contains(r#"data-testid="main-panel""#), "{path}: {body}");
            assert!(body.contains(r#"data-testid="details-panel""#), "{path}: {body}");
            // Without a token every data server function answers 401; the shell still renders.
            assert!(body.contains("401"), "{path}: {body}");
        }
    }

    #[test]
    fn the_task_page_reads_are_registered() {
        assert!(is_server_fn(&Method::GET, "/ui/api/task_pages/hitl/{dag_id}"));
        assert!(is_server_fn(
            &Method::GET,
            "/ui/api/task_pages/task_instances/{dag_id}/{run_id}"
        ));
    }
}
