//! RT-21: a task and a task group outside a run.
//!
//! Ports `pages/Task/{Task,Header,GroupTaskHeader}.tsx` and `pages/Task/Overview/Overview.tsx`
//! (Apache Airflow 3.4.0): the `DetailsLayout` shell, the task or task-group header card with its
//! docs, the tab strip and the Overview tab.
//!
//! Ownership names the two exact shapes (one `:param` segment each), never a prefix: the
//! unported tabs (`task_instances`, `required_actions`, `events`, plugin) keep falling back to
//! React on a full page load, exactly like the Dag shell.
//!
//! Named stand-ins are listed on the page modules; the loop family (outcome stats, loop history)
//! has no native read yet.

mod card;
mod overview;
mod task;

use dioxus::prelude::*;

use crate::Route;

/// No prefix: owning one would capture the family's unported tabs.
pub(crate) const OWNED_PREFIXES: &[&str] = &[];
pub(crate) const OWNED_ROUTES: &[&str] = &[
    "/dags/:dag_id/tasks/:task_id",
    "/dags/:dag_id/tasks/group/:group_id",
];

/// The page recipes; every selector is scoped under `tp-`.
pub(crate) const TASK_PAGES_CSS: &str = include_str!("task_pages.css");
/// The dashboard's verified TimeRangeSelector recipes: the task Overview mounts the same control.
pub(crate) const TIME_RANGE_CSS: &str = include_str!("../dashboard/dashboard.css");

pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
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
    async fn ssr_renders_the_task_shells() {
        for path in [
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
