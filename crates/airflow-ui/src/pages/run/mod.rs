//! RT-12: the Dag run detail page family.
//!
//! Ports `pages/Run/{Run,Header,Details,AssetEvents,Callbacks}.tsx`, `pages/Events/Events.tsx`
//! and `pages/Dag/Code/Code.tsx` (Apache Airflow 3.4.0): the FND-09 `DetailsLayout` shell with the
//! run header card and the tab strip, plus the tabs this unit owns — `/dags/{dag_id}/runs/{run_id}`
//! (Task Instances, the grid/graph/gantt panel), `/details`, `/asset_events`, `/callbacks`,
//! `/events` and `/code`.
//!
//! The remaining tabs (`events` and `code`) are owned too. The legacy `required_actions` deep
//! link renders the Task Instances tab with the shared HITL review modal over it, like the
//! reference's route sync; the plugin tabs live below the same shell.
//!
//! The plugin tabs are the exception below the shared shell: `.../plugin/:page/*` is owned and
//! mounts the shared [`crate::pages::plugin::PluginView`] inside this `DetailsLayout`, so a
//! plugin tab keeps the run header, grid panel and tab strip.
//!
//! Data comes from the shared detail reads (`data::detail`) and the run-page reads
//! (`data::server_fns::run`), which call `airflow-api-core` in process (ADR-118).

mod asset_events;
mod callbacks;
mod details;
mod header;

use dioxus::document::Title;
use dioxus::prelude::*;

use airflow_ui_api::dto::runs::DagRunResponse;

use crate::Route;
use crate::data::QueryKey as CacheKey;
use crate::data::config::use_config;
use crate::data::detail::{self, DagDetails};
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::operations::DEADLINE_LIST;
use crate::data::server_fns::run as run_api;
use crate::detail::DetailsLayout;
use crate::detail::model::NavTab;
use crate::pages::browse::events::EventsTable;
use crate::pages::dag::CodeTab;
use crate::pages::hitl::HitlReviewModal;
use crate::pages::asset::ASSET_CSS;
use crate::pages::runs::{RUNS_CSS, TaskInstancesTable};
use crate::shell::use_shell;

use asset_events::AssetEventsTab;
use callbacks::CallbacksTab;
use details::RunDetailsTable;
use header::RunHeader;

const RUN_CSS: &str = include_str!("run.css");

/// The run family's owned shapes plus its plugin subtree and the legacy `required_actions` deep
/// link.
pub(crate) const OWNED_PREFIXES: &[&str] = &["/dags/:dag_id/runs/:run_id/plugin"];
pub(crate) const OWNED_ROUTES: &[&str] = &[
    "/dags/:dag_id/runs/:run_id",
    "/dags/:dag_id/runs/:run_id/asset_events",
    "/dags/:dag_id/runs/:run_id/callbacks",
    "/dags/:dag_id/runs/:run_id/code",
    "/dags/:dag_id/runs/:run_id/details",
    "/dags/:dag_id/runs/:run_id/events",
    "/dags/:dag_id/runs/:run_id/required_actions",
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
        Route::RunEvents { dag_id, run_id } => Some(rsx! {
            RunPage { dag_id: dag_id.clone(), run_id: run_id.clone(), tab: RunTab::Events }
        }),
        Route::RunCode { dag_id, run_id } => Some(rsx! {
            RunPage { dag_id: dag_id.clone(), run_id: run_id.clone(), tab: RunTab::Code }
        }),
        Route::RunRequiredActions { dag_id, run_id } => Some(rsx! {
            RunPage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                tab: RunTab::TaskInstances,
                open_review: true,
            }
        }),
        Route::RunPlugin { dag_id, run_id, page, rest } => Some(rsx! {
            RunPage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                tab: RunTab::Plugin,
                plugin_page: Some(page.clone()),
                plugin_rest: rest.clone(),
            }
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
    Events,
    Code,
    /// A plugin tab below the shared shell; `RunPage` builds its full URL from the route.
    Plugin,
}

impl RunTab {
    /// The tab's URL, which is also the path the tab strip marks active.
    pub(crate) fn path(self, dag_id: &str, run_id: &str) -> String {
        match self {
            Self::TaskInstances => format!("/dags/{dag_id}/runs/{run_id}"),
            Self::Details => format!("/dags/{dag_id}/runs/{run_id}/details"),
            Self::AssetEvents => format!("/dags/{dag_id}/runs/{run_id}/asset_events"),
            Self::Callbacks => format!("/dags/{dag_id}/runs/{run_id}/callbacks"),
            Self::Events => format!("/dags/{dag_id}/runs/{run_id}/events"),
            Self::Code => format!("/dags/{dag_id}/runs/{run_id}/code"),
            Self::Plugin => format!("/dags/{dag_id}/runs/{run_id}/plugin"),
        }
    }
}

/// The full URL of a plugin tab, splat included; it is the path the plugin tab is active on.
fn plugin_path(dag_id: &str, run_id: &str, page: &str, rest: &[String]) -> String {
    let mut path = format!("/dags/{dag_id}/runs/{run_id}/plugin/{page}");
    for segment in rest {
        path.push('/');
        path.push_str(segment);
    }
    path
}

/// The run page: header, tabs and the selected tab's content.
#[component]
pub(crate) fn RunPage(
    dag_id: String,
    run_id: String,
    tab: RunTab,
    /// The legacy `required_actions` deep link opens the HITL review modal over the run.
    #[props(default)] open_review: bool,
    #[props(default)] plugin_page: Option<String>,
    #[props(default)] plugin_rest: Vec<String>,
) -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());
    let multi_team = config.data.as_ref().is_some_and(|config| config.multi_team);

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
    // The deep link has no tab handle in the reference, so no tab is marked active; the table
    // keeps its URL state on the same path while the modal is open.
    let current_path = if open_review {
        format!("/dags/{dag_id}/runs/{run_id}/required_actions")
    } else {
        match (tab, plugin_page.as_deref()) {
            (RunTab::Plugin, Some(page)) => plugin_path(&dag_id, &run_id, page, &plugin_rest),
            _ => tab.path(&dag_id, &run_id),
        }
    };
    let navigator = use_navigator();
    let mut review_open = use_signal(|| open_review);
    use_effect(use_reactive((&open_review,), move |(open_review,)| {
        review_open.set(open_review);
    }));
    let close_review = {
        let dag_id = dag_id.clone();
        let run_id = run_id.clone();
        EventHandler::new(move |_| {
            review_open.set(false);
            if open_review {
                navigator.replace(format!("/dags/{dag_id}/runs/{run_id}"));
            }
        })
    };
    let open_review_from_header = EventHandler::new(move |_| review_open.set(true));
    let header = run.as_ref().map(|run| {
        rsx! {
            RunHeader { run: run.clone(), on_review: open_review_from_header, multi_team }
        }
    });

    rsx! {
        Title { "{run_id} - {instance_name}" }
        style { dangerous_inner_html: "{RUN_CSS}\n{RUNS_CSS}\n{ASSET_CSS}" }
        DetailsLayout {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                tabs,
                current_path: current_path.clone(),
                plugin_destination: "dag_run".to_string(),
                header,
                div {
                    class: if tab == RunTab::Code { "run-detail-page run-detail-page--code" } else { "run-detail-page" },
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
                                RunDetailsTable { dag_id: dag_id.clone(), run_id: run_id.clone(), run: run.clone(), multi_team }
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
                            RunTab::Events => rsx! {
                                EventsTable {
                                    dag_id: Some(dag_id.clone()),
                                    run_id: Some(run_id.clone()),
                                    path: Some(current_path.clone()),
                                }
                            },
                            RunTab::Code => rsx! {
                                RunCodeTab {
                                    dag_id: dag_id.clone(),
                                    run: run.clone(),
                                    path: current_path.clone(),
                                }
                            },
                            RunTab::Plugin => rsx! {
                                crate::pages::plugin::PluginView {
                                    page: plugin_page.clone().unwrap_or_default(),
                                    rest: plugin_rest.clone(),
                                    params: crate::plugins::props::PluginParams {
                                        dag_id: Some(dag_id.clone()),
                                        run_id: Some(run_id.clone()),
                                        ..Default::default()
                                    },
                                }
                            },
                        }
                    }
                }
            }
        if review_open() {
            HitlReviewModal {
                dag_id: dag_id.clone(),
                run_id: Some(run_id.clone()),
                on_close: close_review,
            }
        }
    }
}

/// The run Code tab: `pages/Dag/Code/Code.tsx` at the run's version context.
///
/// `useSelectedVersion` (`hooks/useSelectedVersion.ts`) falls back to the run's last Dag version
/// before the Dag's latest one; the Code tab reads that fallback from the Dag details payload.
#[component]
fn RunCodeTab(
    dag_id: String,
    #[props(default)] run: Option<DagRunResponse>,
    path: String,
) -> Element {
    let dag_query = use_query(
        detail::dag_details_key(&dag_id),
        {
            let dag_id = dag_id.clone();
            move || {
                let dag_id = dag_id.clone();
                async move {
                    detail::dag_details(dag_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let run_version = run
        .as_ref()
        .and_then(|run| run.dag_versions.last())
        .map(|version| version.version_number);
    // `CodeTab` snapshots its selected version on mount, so only mount it once the run fallback
    // is known (the shell already cached the Dag details, so this is normally the first render).
    let Some(dag) = dag_query
        .data
        .clone()
        .map(|dag| with_run_version(dag, run_version))
    else {
        return rsx! {};
    };
    rsx! {
        CodeTab { dag_id, dag: Some(dag), path: Some(path) }
    }
}

/// `useSelectedVersion`: the run's last Dag version outranks the Dag's latest version.
fn with_run_version(mut dag: DagDetails, run_version: Option<i32>) -> DagDetails {
    if let Some(version_number) = run_version {
        dag.extra.insert(
            "latest_dag_version".to_string(),
            serde_json::json!({ "version_number": version_number }),
        );
    }
    dag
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
        assert_eq!(
            RunTab::Events.path("etl", "manual__1"),
            "/dags/etl/runs/manual__1/events"
        );
        assert_eq!(
            RunTab::Code.path("etl", "manual__1"),
            "/dags/etl/runs/manual__1/code"
        );
        assert_eq!(
            RunTab::Plugin.path("etl", "manual__1"),
            "/dags/etl/runs/manual__1/plugin"
        );
    }

    #[test]
    fn the_run_version_outranks_the_dag_latest_version() {
        let dag = dag_with_latest(3);
        let with_run = with_run_version(dag.clone(), Some(7));
        assert_eq!(with_run.extra["latest_dag_version"]["version_number"], 7);
        let without_run = with_run_version(dag, None);
        assert_eq!(
            without_run.extra["latest_dag_version"]["version_number"],
            3
        );
    }

    fn dag_with_latest(number: i32) -> DagDetails {
        let mut dag = dag();
        dag.extra.insert(
            "latest_dag_version".to_string(),
            serde_json::json!({ "version_number": number }),
        );
        dag
    }

    fn dag() -> DagDetails {
        DagDetails {
            dag_id: "d".into(),
            dag_display_name: "d".into(),
            is_paused: false,
            scheduling_state: "active".into(),
            is_stale: false,
            timetable_summary: None,
            timetable_partitioned: false,
            allowed_run_types: None,
            is_backfillable: false,
            start_date: None,
            end_date: None,
            params: serde_json::Value::Null,
            extra: serde_json::Map::new(),
        }
    }

    #[test]
    fn the_owned_shapes_match_one_dag_and_one_run() {
        assert!(crate::route_ownership::owned("/dags/canary/runs/manual__1"));
        assert!(crate::route_ownership::owned("/dags/canary/runs/manual__1/details"));
        assert!(crate::route_ownership::owned(
            "/dags/canary/runs/manual__1/events"
        ));
        assert!(crate::route_ownership::owned("/dags/canary/runs/manual__1/code"));
        // Required Actions is owned through the HITL review modal deep link.
        assert!(crate::route_ownership::owned(
            "/dags/canary/runs/manual__1/required_actions"
        ));
        // The task-instance shell is RT-13's owned shape.
        assert!(crate::route_ownership::owned("/dags/canary/runs/manual__1/tasks/extract"));
        // The plugin subtree below the run shell is owned; deeper splats stay on the run shell.
        assert!(crate::route_ownership::owned(
            "/dags/canary/runs/manual__1/plugin/review"
        ));
        assert!(crate::route_ownership::owned(
            "/dags/canary/runs/manual__1/plugin/review/deep"
        ));
        assert_eq!(
            plugin_path("etl", "manual__1", "review", &["deep".to_string()]),
            "/dags/etl/runs/manual__1/plugin/review/deep"
        );
        assert!(!crate::route_ownership::owned("/dags/canary/runs/manual__1/plugins"));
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
            "/dags/canary/runs/manual__1/events",
            "/dags/canary/runs/manual__1/code",
            "/dags/canary/runs/manual__1/required_actions",
            "/dags/canary/runs/manual__1/plugin/no-such-plugin",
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

        // The plugin tab mounts the shared surface inside the same shell; SSR has no catalog yet.
        let (_, _, body) = get("/dags/canary/runs/manual__1/plugin/no-such-plugin").await;
        assert!(
            body.contains(r#"class="airflow-plugin-progress""#),
            "{body}"
        );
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
