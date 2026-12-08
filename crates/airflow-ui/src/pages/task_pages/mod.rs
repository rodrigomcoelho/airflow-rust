//! RT-20/RT-21: task groups in a run and tasks (or task groups) outside a run.
//!
//! Ports `pages/GroupTaskInstance/*` and `pages/Task/*` of Apache Airflow 3.4.0. The two route
//! families share the `DetailsLayout` shell and the `HeaderCard` recipe, so one unit owns them:
//!
//! - `group`: `/dags/{dag}/runs/{run}/tasks/group/{group}` and its `iterations` tab (RT-20);
//! - `task`: `/dags/{dag}/tasks/{task}` and `/dags/{dag}/tasks/group/{group}` (RT-21).
//!
//! Ownership names the exact shapes (one `:param` segment each), never a prefix: every unported
//! tab of the families (`task_instances`, `required_actions`, `events`, plugin) keeps falling back
//! to React on a full page load, exactly like the Dag and task-instance shells.
//!
//! Named stand-ins are listed on each page module; the loop family (iterations, outcome stats,
//! loop history) has no native read yet.

mod actions;
mod card;
mod group;
mod overview;
mod task;

use dioxus::prelude::*;

use crate::Route;

use group::GroupTab;

/// No prefix: owning one would capture the families' unported tabs.
pub(crate) const OWNED_PREFIXES: &[&str] = &[];
pub(crate) const OWNED_ROUTES: &[&str] = &[
    "/dags/:dag_id/runs/:run_id/tasks/group/:group_id",
    "/dags/:dag_id/runs/:run_id/tasks/group/:group_id/iterations",
    "/dags/:dag_id/tasks/:task_id",
    "/dags/:dag_id/tasks/group/:group_id",
];

/// The page recipes; scoped under `tp-` plus the shared `dag-overview` selectors it reuses.
pub(crate) const TASK_PAGES_CSS: &str = include_str!("task_pages.css");
/// The Dag Overview recipes: the task Overview renders the same range selector and trend button.
pub(crate) const DAG_OVERVIEW_CSS: &str = include_str!("../dag/dag.css");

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
            }
        }),
        Route::TaskGroupOverview { dag_id, group_id } => Some(rsx! {
            task::TaskPage {
                dag_id: dag_id.clone(),
                task_id: None,
                group_id: Some(group_id.clone()),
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
    async fn ssr_renders_the_group_and_task_shells() {
        for path in [
            "/dags/canary/runs/scheduled__1/tasks/group/group_a",
            "/dags/canary/runs/scheduled__1/tasks/group/group_a/iterations",
            "/dags/canary/tasks/extract",
            "/dags/canary/tasks/group/group_a",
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
    fn the_task_hitl_read_is_registered() {
        assert!(is_server_fn(&Method::GET, "/ui/api/task_pages/hitl/{dag_id}"));
    }
}
