//! RT-03 `/dag_runs` and RT-04 `/task_instances`: the two global Airflow lists.
//!
//! Ports `pages/DagRuns` and `pages/TaskInstances` of Apache Airflow 3.4.0. Both are wrapped in
//! the shared `DagsLayout` sub-nav (`layouts/DagsLayout.tsx`) and read the public list routes
//! with the `~` every-scope sentinel, exactly like the React pages.
//!
//! Structure:
//! - `filters` owns the URL contract and the API query strings;
//! - `cells` owns the shared table cells (links, badges, JSON preview);
//! - `actions` owns the row and bulk dialogs;
//! - `dag_runs` and `task_instances` own the pages and their columns.

mod actions;
mod cells;
mod dag_runs;
mod filters;
mod icons;
mod preset_menu;
mod task_instances;

use dioxus::prelude::*;

pub(crate) use actions::{ClearTaskInstanceButton, MarkTaskInstanceButton};
pub(crate) use dag_runs::{DagRunsPage, DagRunsTable};
pub(crate) use task_instances::{TaskInstancesPage, TaskInstancesTable};

// RT-12 reuses the Dag Run row actions and the version list on the run detail header.
pub(crate) use actions::{
    ClearDagRunButton, DeleteDagRunButton, MarkDagRunButton, PageToaster, PageToasterProvider,
};
pub(crate) use cells::dag_versions_cell;
// RT-30 reuses the collapsed JSON preview for the XCom value cell.
pub(crate) use cells::json_preview;
pub(crate) use filters::{DAG_RUN_LIST, TASK_INSTANCE_LIST};

use crate::Route;

pub(crate) const OWNED_PREFIXES: &[&str] = &["/dag_runs", "/task_instances"];
pub(crate) const OWNED_ROUTES: &[&str] = &[];

pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
        Route::DagRuns {} => Some(rsx! { DagRunsPage {} }),
        Route::TaskInstances {} => Some(rsx! { TaskInstancesPage {} }),
        _ => None,
    }
}

/// Page recipes shared by both lists. Scoped under `.runs-page` so the shell stays untouched.
pub(crate) const RUNS_CSS: &str = include_str!("runs.css");

#[cfg(test)]
pub(crate) mod test_support {
    use dioxus::prelude::*;

    use crate::shell::{Bootstrap, ShellData};

    #[component]
    fn ShellFixture(children: Element) -> Element {
        use_context_provider(crate::data::QueryClient::new);
        let _ = crate::shell::provide_shell_with(
            Bootstrap {
                language: "en".to_string(),
                timezone: "UTC".to_string(),
                ..Default::default()
            },
            ShellData::default(),
        );
        rsx! { {children} }
    }

    /// Renders a page fragment with the shell's translation/timezone context.
    pub(crate) fn render_with_shell(element: Element) -> String {
        dioxus_ssr::render_element(rsx! {
            ShellFixture { {element} }
        })
    }
}

#[cfg(all(test, feature = "server"))]
mod server_tests {
    use crate::server::{is_server_fn, test_ssr::get};
    use dioxus::server::axum::http::{Method, StatusCode};

    #[tokio::test]
    async fn ssr_renders_the_global_run_lists_without_a_principal() {
        for (path, title) in [
            ("/dag_runs", "Dag Runs - Airflow"),
            ("/task_instances", "Task Instances - Airflow"),
        ] {
            let (status, content_type, body) = get(path).await;
            assert_eq!(status, StatusCode::OK, "{path}");
            assert!(content_type.starts_with("text/html"), "{path}");
            assert!(body.contains(title), "{path}: {body}");
            assert!(body.contains(r#"class="runs-page""#), "{path}");
            assert!(
                body.contains(r#"data-testid="data-table-header""#),
                "{path}"
            );
            assert!(body.contains(r#"data-testid="table-no-rows""#), "{path}");
            assert!(body.contains(r#"class="airflow-nav-tabs""#), "{path}");
            assert!(body.contains("initial_dioxus_hydration_data"), "{path}");
            // Both data server functions answer 401 without a token; the shell still renders.
            assert!(body.contains("401"), "{path}");
        }
    }

    #[test]
    fn the_run_endpoints_are_registered() {
        assert!(is_server_fn(&Method::GET, "/ui/api/dag_runs"));
        assert!(is_server_fn(&Method::GET, "/ui/api/task_instances"));
        for path in [
            "/ui/api/dag_runs/bulk",
            "/ui/api/dag_runs/clear",
            "/ui/api/dag_runs/patch",
            "/ui/api/task_instances/bulk",
            "/ui/api/task_instances/clear",
            "/ui/api/task_instances/patch",
        ] {
            assert!(is_server_fn(&Method::POST, path), "{path}");
            assert!(!is_server_fn(&Method::GET, path), "{path}");
        }
    }
}
