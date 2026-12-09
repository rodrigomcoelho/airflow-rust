//! RT-12: the Dag run detail page family.
//!
//! Ports `pages/Run/{Run,Header,Details,AssetEvents,Callbacks}.tsx` (Apache Airflow 3.4.0): the
//! FND-09 `DetailsLayout` shell with the run header card and the tab strip, plus the tabs this
//! unit owns — `/dags/{dag_id}/runs/{run_id}` (Task Instances, the grid/graph/gantt panel),
//! `/details`, `/asset_events` and `/callbacks`.
//!
//! The other tabs of the family (`events`, `code`, `required_actions`, plugin) keep the React SPA:
//! `OWNED_ROUTES` names the four parameterized shapes exactly, so the front door hands only those
//! to Dioxus and every unported sibling keeps falling back.
//!
//! Data comes from the shared detail reads (`data::detail`) and the run-page reads
//! (`data::server_fns::run`), which call `airflow-api-core` in process (ADR-118).

mod asset_events;
mod callbacks;
mod details;
mod header;

use dioxus::document::Title;
use dioxus::prelude::*;

use crate::Route;
use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::operations::DEADLINE_LIST;
use crate::data::server_fns::run as run_api;
use crate::data::QueryKey as CacheKey;
use crate::detail::DetailsLayout;
use crate::detail::model::NavTab;
use crate::pages::runs::{PageToasterProvider, RUNS_CSS, TaskInstancesTable};
use crate::shell::use_shell;

use asset_events::AssetEventsTab;
use callbacks::CallbacksTab;
use details::RunDetailsTable;
use header::RunHeader;

const RUN_CSS: &str = include_str!("run.css");

/// The four parameterized shapes RT-12 owns; the tabs it does not port stay on React.
pub(crate) const OWNED_PREFIXES: &[&str] = &[];
pub(crate) const OWNED_ROUTES: &[&str] = &[
    "/dags/:dag_id/runs/:run_id",
    "/dags/:dag_id/runs/:run_id/asset_events",
    "/dags/:dag_id/runs/:run_id/callbacks",
    "/dags/:dag_id/runs/:run_id/details",
];

pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
        Route::RunTaskInstances { dag_id, run_id } => Some(rsx! {
            RunPage { dag_id: dag_id.clone(), run_id: run_id.clone(), tab: RunTab::TaskInstances }
        }),
        Route::RunDetails { dag_id, run_id } => Some(rsx! {
            RunPage { dag_id: dag_id.clone(), run_id: run_id.clone(), tab: RunTab::Details }
        }),
        Route::RunAssetEvents { dag_id, run_id } => Some(rsx! {
            RunPage { dag_id: dag_id.clone(), run_id: run_id.clone(), tab: RunTab::AssetEvents }
        }),
        Route::RunCallbacks { dag_id, run_id } => Some(rsx! {
            RunPage { dag_id: dag_id.clone(), run_id: run_id.clone(), tab: RunTab::Callbacks }
        }),
        _ => None,
    }
}

/// Which tab of the run family a route renders.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RunTab {
    TaskInstances,
    Details,
    AssetEvents,
    Callbacks,
}

impl RunTab {
    /// The tab's URL, which is also the path the tab strip marks active.
    pub(crate) fn path(self, dag_id: &str, run_id: &str) -> String {
        match self {
            Self::TaskInstances => format!("/dags/{dag_id}/runs/{run_id}"),
            Self::Details => format!("/dags/{dag_id}/runs/{run_id}/details"),
            Self::AssetEvents => format!("/dags/{dag_id}/runs/{run_id}/asset_events"),
            Self::Callbacks => format!("/dags/{dag_id}/runs/{run_id}/callbacks"),
        }
    }
}

/// The run page: header, tabs and the selected tab's content.
#[component]
pub(crate) fn RunPage(dag_id: String, run_id: String, tab: RunTab) -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());

    let run_query = use_query(
        run_api::dag_run_key(&dag_id, &run_id),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                async move {
                    run_api::dag_run(dag_id, run_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let run = run_query.data.clone();

    // `Run.tsx:59-72`: the Callbacks tab exists only when the run has a deadline.
    let callbacks_query = use_query(
        CacheKey::new(DEADLINE_LIST)
            .param("dag_id", &dag_id)
            .param("dag_run_id", &run_id),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                async move {
                    let query = form_urlencoded::Serializer::new(String::new())
                        .append_pair("dag_id", &dag_id)
                        .append_pair("dag_run_id", &run_id)
                        .append_pair("limit", "1")
                        .finish();
                    crate::data::server_fns::deadlines(Some(query))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let has_callbacks = callbacks_query
        .data
        .as_ref()
        .is_some_and(|deadlines| deadlines.total_entries > 0);

    let tabs = run_tabs(&shell, &dag_id, &run_id, has_callbacks);
    let current_path = tab.path(&dag_id, &run_id);
    let header = run.as_ref().map(|run| {
        rsx! {
            RunHeader { run: run.clone() }
        }
    });

    rsx! {
        Title { "{run_id} - {instance_name}" }
        style { dangerous_inner_html: "{RUN_CSS}\n{RUNS_CSS}" }
        PageToasterProvider {
            DetailsLayout {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                tabs,
                current_path: current_path.clone(),
                plugin_destination: "dag_run".to_string(),
                header,
                div { class: "run-detail-page",
                    {
                        match tab {
                            RunTab::TaskInstances => rsx! {
                                TaskInstancesTable {
                                    dag_id: Some(dag_id.clone()),
                                    run_id: Some(run_id.clone()),
                                    path: current_path.clone(),
                                }
                            },
                            RunTab::Details => rsx! {
                                RunDetailsTable { dag_id: dag_id.clone(), run_id: run_id.clone(), run: run.clone() }
                            },
                            RunTab::AssetEvents => rsx! {
                                AssetEventsTab {
                                    dag_id: dag_id.clone(),
                                    run_id: run_id.clone(),
                                    run_type: run.as_ref().map(|run| run.run_type.clone()),
                                }
                            },
                            RunTab::Callbacks => rsx! {
                                CallbacksTab {
                                    dag_id: dag_id.clone(),
                                    run_id: run_id.clone(),
                                    run_end_date: run.as_ref().and_then(|run| run.end_date.clone()),
                                }
                            },
                        }
                    }
                }
            }
        }
    }
}

/// The tab list of `Run.tsx:74-84`, in upstream order; Callbacks only when the run has deadlines.
fn run_tabs(
    shell: &crate::shell::ShellContext,
    dag_id: &str,
    run_id: &str,
    has_callbacks: bool,
) -> Vec<NavTab> {
    let base = format!("/dags/{dag_id}/runs/{run_id}");
    let mut tabs = vec![
        NavTab::new(shell.t("dag", "tabs.taskInstances"), base.clone()),
        NavTab::new(
            shell.t("dag", "tabs.assetEvents"),
            format!("{base}/asset_events"),
        ),
    ];
    if has_callbacks {
        tabs.push(NavTab::new(
            shell.t("dag", "tabs.callbacks"),
            format!("{base}/callbacks"),
        ));
    }
    tabs.extend([
        NavTab::new(
            shell.t("dag", "tabs.auditLog"),
            format!("{base}/events"),
        ),
        NavTab::new(shell.t("dag", "tabs.code"), format!("{base}/code")),
        NavTab::new(
            shell.t("dag", "tabs.details"),
            format!("{base}/details"),
        ),
    ]);
    tabs
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_owned_tab_has_its_route() {
        assert_eq!(
            RunTab::TaskInstances.path("etl", "manual__1"),
            "/dags/etl/runs/manual__1"
        );
        assert_eq!(
            RunTab::Details.path("etl", "manual__1"),
            "/dags/etl/runs/manual__1/details"
        );
        assert_eq!(
            RunTab::AssetEvents.path("etl", "manual__1"),
            "/dags/etl/runs/manual__1/asset_events"
        );
        assert_eq!(
            RunTab::Callbacks.path("etl", "manual__1"),
            "/dags/etl/runs/manual__1/callbacks"
        );
    }

    #[test]
    fn the_owned_shapes_match_one_dag_and_one_run() {
        assert!(crate::route_ownership::owned("/dags/canary/runs/manual__1"));
        assert!(crate::route_ownership::owned("/dags/canary/runs/manual__1/details"));
        // The unported sibling tabs keep falling back to React.
        assert!(!crate::route_ownership::owned("/dags/canary/runs/manual__1/events"));
        assert!(!crate::route_ownership::owned("/dags/canary/runs/manual__1/code"));
        // The task-instance shell is RT-13's owned shape.
        assert!(crate::route_ownership::owned("/dags/canary/runs/manual__1/tasks/extract"));
    }
}

#[cfg(all(test, feature = "server"))]
mod server_tests {
    use crate::server::{is_server_fn, test_ssr::get};
    use dioxus::server::axum::http::{Method, StatusCode};

    #[tokio::test]
    async fn ssr_renders_the_run_page_tabs_around_the_detail_shell() {
        for path in [
            "/dags/canary/runs/manual__1",
            "/dags/canary/runs/manual__1/details",
            "/dags/canary/runs/manual__1/asset_events",
            "/dags/canary/runs/manual__1/callbacks",
            "/dags/ui_parity_failed/runs/scheduled__2026-01-15T05:00:00+00:00/details",
        ] {
            let (status, content_type, body) = get(path).await;
            assert_eq!(status, StatusCode::OK, "{path}");
            assert!(content_type.starts_with("text/html"), "{path}: {content_type}");
            assert!(
                body.contains(r#"class="detail-tabs""#),
                "{path} tabs: {body}"
            );
            assert!(
                body.contains(r#"class="detail-outlet""#),
                "{path} outlet: {body}"
            );
            assert!(
                body.contains("/asset_events"),
                "{path} tab strip: {body}"
            );
            // Without a token every data server function answers 401; the page still renders.
            assert!(body.contains("401"), "{path}: {body}");
        }
    }

    #[test]
    fn the_run_page_endpoints_are_registered() {
        for path in [
            "/ui/api/dag_run/canary/manual__1",
            "/ui/api/dag_run/canary/manual__1/stats",
            "/ui/api/dag_run/canary/manual__1/upstream_asset_events",
        ] {
            assert!(is_server_fn(&Method::GET, path), "{path}");
        }
    }
}
