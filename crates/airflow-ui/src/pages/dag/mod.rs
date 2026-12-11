//! RT-05/06/07/10/11: the Dag page family.
//!
//! Ports `pages/Dag/Dag.tsx` (Apache Airflow 3.4.0): the `DetailsLayout` shell with the Dag header
//! card and the tab strip, plus the tabs this family owns —
//! `/dags/{dag_id}` (Overview, RT-06), `/dags/{dag_id}/runs` and `/dags/{dag_id}/events` (RT-05),
//! `/dags/{dag_id}/tasks` (RT-07),
//! `/dags/{dag_id}/code` and `/dags/{dag_id}/versions` (RT-10),
//! `/dags/{dag_id}/details` (RT-11) and the shell/header they share (RT-05).
//!
//! Every standard tab is handed to Dioxus by exact route. The legacy `required_actions` deep link
//! renders the Overview with the shared HITL review modal over it, like the reference's route
//! sync; the family still owns no prefix, so a plugin or future tab keeps falling back. The tab
//! strip uses native anchors, so a click on an unported URL does a full page load into whatever
//! serves it.
//!
//! The plugin tabs are the exception below the shared shell: `.../plugin/:page/*` is owned and
//! mounts the shared [`crate::pages::plugin::PluginView`] inside this `DetailsLayout`, so a
//! plugin tab keeps the Dag header, grid panel and tab strip.
//!
//! Data comes from the shared detail reads (`data::detail`), the Dag-page reads
//! (`data::server_fns::dag` for the Overview/Tasks tabs, `data::server_fns::dag_code` for Code and
//! Versions, `data::server_fns::browse` for Events) and the path-scoped runs read, which call
//! `airflow-api-core` in process (ADR-118).

mod backfill_create;
mod backfills;
mod calendar;
mod code;
mod details;
mod header;
mod overview;
mod query;
mod tasks;
mod versions;

use dioxus::document::Title;
use dioxus::prelude::*;

use airflow_ui_widgets::charts::CHARTS_CSS;

use crate::Route;
use crate::data::config::use_config;
use crate::data::detail::{self, DagDetails, DagRunSummary};
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::detail::DetailsLayout;
use crate::detail::model::NavTab;
use crate::pages::hitl::HitlReviewModal;
use crate::shell::use_shell;

pub(crate) use backfill_create::RunBackfillForm;
use backfills::{BACKFILLS_CSS, BackfillDagRunsModal, BackfillsTab};
pub(crate) use code::CodeTab;
use details::DagDetailsTable;
use header::{DagHeader, document_title};
use overview::OverviewTab;
use tasks::TasksTab;
use versions::VersionsTab;

const DAG_CSS: &str = include_str!("dag.css");

/// Every standard tab is handed to Dioxus by exact route, plus the legacy `required_actions` deep
/// link; a family prefix would capture the plugin subtree too.
pub(crate) const OWNED_PREFIXES: &[&str] = &["/dags/:dag_id/plugin"];
pub(crate) const OWNED_ROUTES: &[&str] = &[
    "/dags/:dag_id",
    "/dags/:dag_id/backfills",
    "/dags/:dag_id/backfills/:backfill_id",
    "/dags/:dag_id/calendar",
    "/dags/:dag_id/code",
    "/dags/:dag_id/details",
    "/dags/:dag_id/events",
    "/dags/:dag_id/required_actions",
    "/dags/:dag_id/runs",
    "/dags/:dag_id/tasks",
    "/dags/:dag_id/versions",
];

pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
        Route::DagOverview { dag_id } => Some(rsx! {
            DagPage { dag_id: dag_id.clone(), tab: DagTab::Overview }
        }),
        Route::DagTasks { dag_id } => Some(rsx! {
            DagPage { dag_id: dag_id.clone(), tab: DagTab::Tasks }
        }),
        Route::DagRunsTab { dag_id } => Some(rsx! {
            DagPage { dag_id: dag_id.clone(), tab: DagTab::Runs }
        }),
        Route::DagEvents { dag_id } => Some(rsx! {
            DagPage { dag_id: dag_id.clone(), tab: DagTab::Events }
        }),
        Route::DagRequiredActions { dag_id } => Some(rsx! {
            DagPage {
                dag_id: dag_id.clone(),
                tab: DagTab::Overview,
                open_review: true,
            }
        }),
        Route::DagCalendar { dag_id } => Some(rsx! {
            DagPage { dag_id: dag_id.clone(), tab: DagTab::Calendar }
        }),
        Route::DagCode { dag_id } => Some(rsx! {
            DagPage { dag_id: dag_id.clone(), tab: DagTab::Code }
        }),
        Route::DagVersions { dag_id } => Some(rsx! {
            DagPage { dag_id: dag_id.clone(), tab: DagTab::Versions }
        }),
        Route::DagDetails { dag_id } => Some(rsx! {
            DagPage { dag_id: dag_id.clone(), tab: DagTab::Details }
        }),
        Route::DagBackfills { dag_id } => Some(rsx! {
            DagPage { dag_id: dag_id.clone(), tab: DagTab::Backfills, selected_backfill: None }
        }),
        Route::DagBackfill {
            dag_id,
            backfill_id,
        } => Some(rsx! {
            DagPage {
                dag_id: dag_id.clone(),
                tab: DagTab::Backfills,
                selected_backfill: backfill_id.parse::<i32>().ok().filter(|id| *id > 0),
            }
        }),
        Route::DagPlugin { dag_id, page, rest } => Some(rsx! {
            DagPage {
                dag_id: dag_id.clone(),
                tab: DagTab::Plugin,
                plugin_page: Some(page.clone()),
                plugin_rest: rest.clone(),
            }
        }),
        _ => None,
    }
}

/// Which tab of the Dag family a route renders.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DagTab {
    Overview,
    Runs,
    Events,
    Tasks,
    Calendar,
    Backfills,
    Code,
    Versions,
    Details,
    /// A plugin tab below the shared shell; `DagPage` builds its full URL from the route.
    Plugin,
}

impl DagTab {
    /// The tab's URL, which is also the path the tab strip marks active.
    pub(crate) fn path(self, dag_id: &str) -> String {
        match self {
            Self::Overview => format!("/dags/{dag_id}"),
            Self::Runs => format!("/dags/{dag_id}/runs"),
            Self::Events => format!("/dags/{dag_id}/events"),
            Self::Tasks => format!("/dags/{dag_id}/tasks"),
            Self::Calendar => format!("/dags/{dag_id}/calendar"),
            Self::Code => format!("/dags/{dag_id}/code"),
            Self::Versions => format!("/dags/{dag_id}/versions"),
            Self::Details => format!("/dags/{dag_id}/details"),
            Self::Backfills => format!("/dags/{dag_id}/backfills"),
            Self::Plugin => format!("/dags/{dag_id}/plugin"),
        }
    }
}

/// The full URL of a plugin tab, splat included; it is the path the plugin tab is active on.
fn plugin_path(dag_id: &str, page: &str, rest: &[String]) -> String {
    let mut path = format!("/dags/{dag_id}/plugin/{page}");
    for segment in rest {
        path.push('/');
        path.push_str(segment);
    }
    path
}

/// The Dag page: header, tabs and the selected tab's content.
#[component]
pub(crate) fn DagPage(
    dag_id: String,
    tab: DagTab,
    /// The legacy `required_actions` deep link: render this page with the HITL review modal over
    /// it, like `useHITLReviewModalRouteSync` does in the reference.
    #[props(default)] open_review: bool,
    #[props(default)] selected_backfill: Option<i32>,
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
    let fallback_page_size = config
        .data
        .as_ref()
        .map(|config| config.fallback_page_limit.max(1) as usize)
        .unwrap_or(50);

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
    let dag: Option<DagDetails> = dag_query.data.clone();

    let latest_query = use_query(
        detail::dag_run_list_key(&dag_id, "limit=1&order_by=-run_after"),
        {
            let dag_id = dag_id.clone();
            move || {
                let dag_id = dag_id.clone();
                async move {
                    detail::dag_runs(dag_id, Some("limit=1&order_by=-run_after".into()))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let latest_run: Option<DagRunSummary> = latest_query
        .data
        .as_ref()
        .and_then(|collection| collection.dag_runs.first().cloned());

    let title = document_title(dag.as_ref(), &dag_id);
    let tabs = dag_tabs(&shell, &dag_id, dag.as_ref());
    // The deep link has no tab handle in the reference, so no tab is marked active.
    let current_path = if open_review {
        format!("/dags/{dag_id}/required_actions")
    } else {
        match (tab, plugin_page.as_deref()) {
            (DagTab::Plugin, Some(page)) => plugin_path(&dag_id, page, &plugin_rest),
            _ => tab.path(&dag_id),
        }
    };
    let navigator = use_navigator();
    let close_review = EventHandler::new({
        let dag_id = dag_id.clone();
        move |_| {
            navigator.replace(format!("/dags/{dag_id}"));
        }
    });
    let header = rsx! {
        DagHeader { dag: dag.clone(), latest_run }
    };

    rsx! {
        Title { "{title} - {instance_name}" }
        style { dangerous_inner_html: "{DAG_CSS}\n{CHARTS_CSS}\n{BACKFILLS_CSS}" }
        DetailsLayout {
            dag_id: dag_id.clone(),
            tabs,
            current_path,
            plugin_destination: "dag".to_string(),
            header: Some(header),
            {
                match tab {
                    DagTab::Overview => rsx! { OverviewTab { dag_id: dag_id.clone() } },
                    DagTab::Runs => rsx! {
                        crate::pages::runs::DagRunsTable {
                            dag_id: Some(dag_id.clone()),
                            path: Some(DagTab::Runs.path(&dag_id)),
                        }
                    },
                    DagTab::Events => rsx! {
                        crate::pages::browse::events::EventsTable {
                            dag_id: Some(dag_id.clone()),
                            path: Some(DagTab::Events.path(&dag_id)),
                        }
                    },
                    DagTab::Tasks => rsx! { TasksTab { dag_id: dag_id.clone() } },
                    DagTab::Calendar => rsx! { calendar::CalendarTab { dag_id: dag_id.clone() } },
                    DagTab::Code => rsx! { CodeTab { dag_id: dag_id.clone(), dag: dag.clone() } },
                    DagTab::Versions => rsx! { VersionsTab { dag_id: dag_id.clone() } },
                    DagTab::Details => rsx! {
                        if let Some(dag) = dag.clone() {
                            DagDetailsTable { dag }
                        }
                    },
                    DagTab::Backfills => rsx! {
                        BackfillsTab { dag_id: dag_id.clone() }
                    },
                    DagTab::Plugin => rsx! {
                        crate::pages::plugin::PluginView {
                            page: plugin_page.clone().unwrap_or_default(),
                            rest: plugin_rest.clone(),
                            params: crate::plugins::props::PluginParams {
                                dag_id: Some(dag_id.clone()),
                                ..Default::default()
                            },
                        }
                    },
                }
            }
        }
        if let (DagTab::Backfills, Some(backfill_id)) = (tab, selected_backfill) {
            BackfillDagRunsModal {
                dag_id: dag_id.clone(),
                backfill_id,
                page_size: fallback_page_size,
            }
        }
        if open_review {
            HitlReviewModal {
                dag_id: dag_id.clone(),
                on_close: close_review,
            }
        }
    }
}

/// The tab list of `Dag.tsx:49-60`: every standard tab in upstream order, Backfills only when the
/// Dag has a timetable (`displayTabs`), and the plugin tabs appended by `DetailsLayout`.
fn dag_tabs(
    shell: &crate::shell::ShellContext,
    dag_id: &str,
    dag: Option<&DagDetails>,
) -> Vec<NavTab> {
    let has_timetable = dag
        .map(|dag| dag.timetable_summary.is_some())
        .unwrap_or(true);
    let mut tabs = vec![
        NavTab::new(shell.t("dag", "tabs.overview"), format!("/dags/{dag_id}")),
        NavTab::new(shell.t("dag", "tabs.runs"), format!("/dags/{dag_id}/runs")),
        NavTab::new(
            shell.t("dag", "tabs.tasks"),
            format!("/dags/{dag_id}/tasks"),
        ),
        NavTab::new(
            shell.t("dag", "tabs.calendar"),
            format!("/dags/{dag_id}/calendar"),
        ),
    ];
    if has_timetable {
        tabs.push(NavTab::new(
            shell.t("dag", "tabs.backfills"),
            format!("/dags/{dag_id}/backfills"),
        ));
    }
    tabs.extend([
        NavTab::new(
            shell.t("dag", "tabs.auditLog"),
            format!("/dags/{dag_id}/events"),
        ),
        NavTab::new(shell.t("dag", "tabs.code"), format!("/dags/{dag_id}/code")),
        NavTab::new(
            shell.t("dag", "tabs.versions"),
            format!("/dags/{dag_id}/versions"),
        ),
        NavTab::new(
            shell.t("dag", "tabs.details"),
            format!("/dags/{dag_id}/details"),
        ),
    ]);
    tabs
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_owned_tab_has_its_route() {
        assert_eq!(DagTab::Overview.path("etl"), "/dags/etl");
        assert_eq!(DagTab::Runs.path("etl"), "/dags/etl/runs");
        assert_eq!(DagTab::Events.path("etl"), "/dags/etl/events");
        assert_eq!(DagTab::Tasks.path("etl"), "/dags/etl/tasks");
        assert_eq!(DagTab::Calendar.path("etl"), "/dags/etl/calendar");
        assert_eq!(DagTab::Code.path("etl"), "/dags/etl/code");
        assert_eq!(DagTab::Versions.path("etl"), "/dags/etl/versions");
        assert_eq!(DagTab::Details.path("etl"), "/dags/etl/details");
        assert_eq!(DagTab::Backfills.path("etl"), "/dags/etl/backfills");
        assert_eq!(DagTab::Plugin.path("etl"), "/dags/etl/plugin");
    }

    #[test]
    fn the_plugin_subtree_is_owned_below_the_shell() {
        assert!(crate::route_ownership::owned("/dags/etl/plugin/review"));
        assert!(crate::route_ownership::owned(
            "/dags/etl/plugin/review/deep"
        ));
        assert_eq!(
            plugin_path("etl", "review", &["deep".to_string()]),
            "/dags/etl/plugin/review/deep"
        );
        // The Dag's standard tabs and the legacy `required_actions` deep link are owned.
        assert!(crate::route_ownership::owned("/dags/etl/runs"));
        assert!(crate::route_ownership::owned("/dags/etl/events"));
        assert!(crate::route_ownership::owned("/dags/etl/required_actions"));
        assert!(!crate::route_ownership::owned("/dags/etl/plugins"));
        // The plugin tabs of the shells another unit owns keep falling back too.
        assert!(!crate::route_ownership::owned(
            "/dags/etl/tasks/extract/plugin/review"
        ));
        assert!(!crate::route_ownership::owned(
            "/assets/asset:1/plugin/review"
        ));
    }
}

#[cfg(all(test, feature = "server"))]
mod server_tests {
    use crate::server::{is_server_fn, router, test_ssr::get};
    use dioxus::server::axum::body::Body;
    use dioxus::server::axum::http::{Method, Request, StatusCode};
    use tower::ServiceExt;

    #[tokio::test]
    async fn ssr_renders_the_dag_page_tabs_with_the_header_and_tab_strip() {
        for (path, marker) in [
            ("/dags/canary", r#"class="dag-overview""#),
            ("/dags/canary/required_actions", r#"class="dag-overview""#),
            ("/dags/canary/runs", r#"class="runs-page""#),
            ("/dags/canary/events", r#"data-testid="data-table-header""#),
            ("/dags/canary/tasks", r#"class="dag-tasks""#),
            ("/dags/canary/calendar", "No data available"),
            ("/dags/canary/code", r#"class="dag-code""#),
            ("/dags/canary/versions", r#"class="dag-versions""#),
            ("/dags/canary/details", r#"class="detail-outlet""#),
            ("/dags/canary/backfills", r#"class="dag-backfills""#),
            ("/dags/canary/backfills/7", r#"class="dag-backfills""#),
            (
                "/dags/canary/plugin/no-such-plugin",
                r#"class="airflow-plugin-progress""#,
            ),
        ] {
            let (status, content_type, body) = get(path).await;
            assert_eq!(status, StatusCode::OK, "{path}");
            assert!(
                content_type.starts_with("text/html"),
                "{path}: {content_type}"
            );
            assert!(
                body.contains(r#"data-testid="header-card""#),
                "{path} header: {body}"
            );
            assert!(
                body.contains(r#"href="/dags/canary/tasks""#),
                "{path} tab strip: {body}"
            );
            assert!(
                body.contains(r#"data-testid="details-panel""#),
                "{path} tabs: {body}"
            );
            assert!(body.contains(marker), "{path} outlet: {body}");
            // Without a token every data server function answers 401; the page still renders.
            // The calendar tab is the one exception: its reference page shows "No data available"
            // instead of the alert when the first read fails, so only the marker proves the tab.
            if path != "/dags/canary/calendar" {
                assert!(body.contains("401"), "{path}: {body}");
            }
        }
    }

    #[tokio::test]
    async fn ssr_renders_the_code_and_versions_tabs() {
        let (status, _, code) = get("/dags/canary/code").await;
        assert_eq!(status, StatusCode::OK);
        assert!(code.contains(r#"class="dag-code""#), "{code}");
        assert!(code.contains(r#"class="dag-code__header""#), "{code}");
        assert!(code.contains(r#"data-testid="dag-run-select""#), "{code}");
        // Without a token the source read answers 401; the viewer still renders its empty state,
        // highlighted token by token like every other source.
        assert!(code.contains(r#"class="airflow-code""#), "{code}");
        assert!(code.contains(r#"data-language="python""#), "{code}");

        let (status, _, versions) =
            get("/dags/canary/versions?base_version_number=1&target_version_number=1").await;
        assert_eq!(status, StatusCode::OK);
        assert!(versions.contains(r#"class="dag-versions""#), "{versions}");
        // `DagVersionSelect` carries the reference test id; `VersionCompareSelect` does not.
        assert!(!versions.contains("dag-run-select"), "{versions}");
        for label in ["Compare from", "Compare to", "Max changes"] {
            assert!(versions.contains(label), "{label}: {versions}");
        }
        // Both bounds are set, so the tab asks for the diff instead of the prompt.
        assert!(!versions.contains("Select two versions"), "{versions}");
    }

    #[test]
    fn the_dag_endpoints_are_registered() {
        for path in [
            "/ui/api/detail/dag/canary",
            "/ui/api/detail/dag/canary/asset_events",
            "/ui/api/detail/dag/canary/runs",
            "/ui/api/detail/dag/canary/task_instances",
            "/ui/api/detail/dag/canary/tasks",
            "/ui/api/dag/canary/runs",
            "/ui/api/calendar/canary",
            "/ui/api/calendar/canary/deadlines",
            "/ui/api/dag_code/canary/versions",
            "/ui/api/dag_code/canary/source",
            "/ui/api/dag_code/canary/versions/diff",
            "/ui/api/grid/runs/canary",
        ] {
            assert!(is_server_fn(&Method::GET, path), "{path}");
        }
        assert!(is_server_fn(&Method::PATCH, "/ui/api/detail/dag/canary"));
        assert!(is_server_fn(
            &Method::POST,
            "/ui/api/detail/dag/canary/runs"
        ));
    }

    #[tokio::test]
    async fn the_dag_scoped_runs_read_reaches_its_permission_check() {
        // The Runs tab's path-scoped read must reach the handler (401 without a token), never
        // fail path extraction.
        let response = router()
            .oneshot(
                Request::builder()
                    .uri("/ui/api/dag/canary/runs?query=limit%3D1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("server function");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let bytes = dioxus::server::axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        assert!(
            !String::from_utf8_lossy(&bytes).contains("Wrong number of path arguments"),
            "{}",
            String::from_utf8_lossy(&bytes)
        );
    }

    #[tokio::test]
    async fn a_path_server_function_reaches_its_permission_check() {
        // A path-parameter server function must reach the handler (401 without a token), never
        // fail path extraction: the front door's `is_server_fn` matcher and the macro's extractor
        // have to agree on the route shape.
        let response = router()
            .oneshot(
                Request::builder()
                    .uri("/ui/api/grid/runs/canary?query=limit%3D1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("server function");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let bytes = dioxus::server::axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        assert!(
            !String::from_utf8_lossy(&bytes).contains("Wrong number of path arguments"),
            "{}",
            String::from_utf8_lossy(&bytes)
        );
    }

    #[tokio::test]
    async fn a_query_string_server_function_parses_its_named_query() {
        // A `?query` parameter is a named field, not the raw catch-all: a catch-all (`?:query`)
        // asks `serde_qs` for a primitive, which it cannot deserialize.
        let response = router()
            .oneshot(
                Request::builder()
                    .uri("/ui/api/detail/dag/canary/task_instances?query=limit%3D1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("server function");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let bytes = dioxus::server::axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        assert!(
            !String::from_utf8_lossy(&bytes).contains("cannot deserialize primitive"),
            "{}",
            String::from_utf8_lossy(&bytes)
        );
    }
}
