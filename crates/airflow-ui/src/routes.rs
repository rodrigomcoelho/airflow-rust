//! The frozen route table of the Dioxus UI.
//!
//! Every URL of the Apache Airflow 3.4.0 React router is represented here, with the same path
//! parameters. Porting a route starts by choosing one of these variants for a page module; it
//! never adds a route. The source of truth is
//! `apache/airflow@3.4.0:airflow-core/src/airflow/ui/src/router.tsx` (route tree) and
//! `src/constants/tab.ts` (task-instance tab segments); the expanded inventory is
//! `docs/research/ui-route-inventory.md` section 3.
//!
//! The route ownership manifest in `route_ownership` decides whether the front door sends a URL
//! to this router or to the React SPA. It starts empty, so the catch-all below does not make a
//! URL "ported": ownership is explicit, never derived from [`Route`].
//!
//! Query strings are not part of the route enum. Upstream keeps 131 filter keys there, and
//! Dioxus parses (and drops) them when the variant has no query segment; the URL contract is
//! owned by the url-contract foundation unit, which will read the raw query before this router
//! consumes it. Path parameters that upstream reads from the path are all modelled.
use dioxus::prelude::*;

use crate::pages::*;

/// Every route registered by `router.tsx`, plus its `path: "*"` error page.
///
/// `#[rustfmt::skip]` keeps one route per line so the table remains reviewable against upstream.
#[derive(Routable, Clone, Debug, PartialEq)]
#[rustfmt::skip]
pub enum Route {
    // The shell wraps every route, including the catch-all error surface, like `BaseLayout` in
    // router.tsx:310-327. It renders `Outlet` in `main-content`; it adds no URL.
    #[layout(crate::shell::BaseLayout)]
    // BaseLayout: router.tsx:104-311.
    #[route("/", PageNoParams)]
    Landing {},
    #[route("/home", PageNoParams)]
    Dashboard {},
    #[route("/required_actions", PageNoParams)]
    RequiredActions {},
    #[route("/dags", PageNoParams)]
    Dags {},
    #[route("/dag_runs", PageNoParams)]
    DagRuns {},
    #[route("/task_instances", PageNoParams)]
    TaskInstances {},
    #[route("/assets", PageNoParams)]
    Assets {},
    #[route("/configs", PageNoParams)]
    Configs {},
    #[route("/settings", PageNoParams)]
    Settings {},

    // Asset family: router.tsx:150-158.
    #[route("/assets/:asset_id", PageAsset)]
    AssetEvents { asset_id: String },
    #[route("/assets/:asset_id/partitions", PageAsset)]
    AssetPartitions { asset_id: String },
    #[route("/assets/:asset_id/asset-state-store", PageAsset)]
    AssetStateStore { asset_id: String },
    #[route("/assets/:asset_id/plugin/:page/:..rest", PageAssetPlugin)]
    AssetPlugin { asset_id: String, page: String, rest: Vec<String> },

    // Browse and admin pages: router.tsx:159-206.
    #[route("/dag_bundles", PageNoParams)]
    DagBundles {},
    #[route("/dag_bundles/:bundle_name", PageBundle)]
    DagBundle { bundle_name: String },
    #[route("/deadlines", PageNoParams)]
    Deadlines {},
    #[route("/events", PageNoParams)]
    Events {},
    #[route("/xcoms", PageNoParams)]
    XComs {},
    #[route("/variables", PageNoParams)]
    Variables {},
    #[route("/pools", PageNoParams)]
    Pools {},
    #[route("/providers", PageNoParams)]
    Providers {},
    #[route("/plugins", PageNoParams)]
    Plugins {},
    #[route("/security/:page/:..rest", PagePlugin)]
    Security { page: String, rest: Vec<String> },
    #[route("/connections", PageNoParams)]
    Connections {},
    #[route("/jobs", PageNoParams)]
    Jobs {},
    #[route("/plugin/:page/:..rest", PagePlugin)]
    Plugin { page: String, rest: Vec<String> },

    // Dag family: router.tsx:209-243.
    #[route("/dags/:dag_id", PageDag)]
    DagOverview { dag_id: String },
    #[route("/dags/:dag_id/runs", PageDag)]
    DagRunsTab { dag_id: String },
    #[route("/dags/:dag_id/tasks", PageDag)]
    DagTasks { dag_id: String },
    #[route("/dags/:dag_id/calendar", PageDag)]
    DagCalendar { dag_id: String },
    #[route("/dags/:dag_id/required_actions", PageDag)]
    DagRequiredActions { dag_id: String },
    #[route("/dags/:dag_id/backfills", PageDag)]
    DagBackfills { dag_id: String },
    #[route("/dags/:dag_id/backfills/:backfill_id", PageDagBackfill)]
    DagBackfill { dag_id: String, backfill_id: String },
    #[route("/dags/:dag_id/events", PageDag)]
    DagEvents { dag_id: String },
    #[route("/dags/:dag_id/code", PageDag)]
    DagCode { dag_id: String },
    #[route("/dags/:dag_id/versions", PageDag)]
    DagVersions { dag_id: String },
    #[route("/dags/:dag_id/details", PageDag)]
    DagDetails { dag_id: String },
    #[route("/dags/:dag_id/plugin/:page/:..rest", PageDagPlugin)]
    DagPlugin { dag_id: String, page: String, rest: Vec<String> },

    // Dag run family: router.tsx:244-259.
    #[route("/dags/:dag_id/runs/:run_id", PageRun)]
    RunTaskInstances { dag_id: String, run_id: String },
    #[route("/dags/:dag_id/runs/:run_id/required_actions", PageRun)]
    RunRequiredActions { dag_id: String, run_id: String },
    #[route("/dags/:dag_id/runs/:run_id/events", PageRun)]
    RunEvents { dag_id: String, run_id: String },
    #[route("/dags/:dag_id/runs/:run_id/code", PageRun)]
    RunCode { dag_id: String, run_id: String },
    #[route("/dags/:dag_id/runs/:run_id/details", PageRun)]
    RunDetails { dag_id: String, run_id: String },
    #[route("/dags/:dag_id/runs/:run_id/asset_events", PageRun)]
    RunAssetEvents { dag_id: String, run_id: String },
    #[route("/dags/:dag_id/runs/:run_id/callbacks", PageRun)]
    RunCallbacks { dag_id: String, run_id: String },
    #[route("/dags/:dag_id/runs/:run_id/plugin/:page/:..rest", PageRunPlugin)]
    RunPlugin { dag_id: String, run_id: String, page: String, rest: Vec<String> },

    // Task-instance family, normal path: router.tsx:260-264 + taskInstanceRoutes (88-101).
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id", PageTaskInstance)]
    TaskInstanceDefault { dag_id: String, run_id: String, task_id: String },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/logs", PageTaskInstance)]
    TaskInstanceLogs { dag_id: String, run_id: String, task_id: String },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/events", PageTaskInstance)]
    TaskInstanceEvents { dag_id: String, run_id: String, task_id: String },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/xcom", PageTaskInstance)]
    TaskInstanceXCom { dag_id: String, run_id: String, task_id: String },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/task-state-store", PageTaskInstance)]
    TaskInstanceStateStore { dag_id: String, run_id: String, task_id: String },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/code", PageTaskInstance)]
    TaskInstanceCode { dag_id: String, run_id: String, task_id: String },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/details", PageTaskInstance)]
    TaskInstanceDetails { dag_id: String, run_id: String, task_id: String },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/rendered_templates", PageTaskInstance)]
    TaskInstanceRenderedTemplates { dag_id: String, run_id: String, task_id: String },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/task_instances", PageTaskInstance)]
    TaskInstanceTaskInstances { dag_id: String, run_id: String, task_id: String },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/asset_events", PageTaskInstance)]
    TaskInstanceAssetEvents { dag_id: String, run_id: String, task_id: String },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/required_actions", PageTaskInstance)]
    TaskInstanceRequiredActions { dag_id: String, run_id: String, task_id: String },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/plugin/:page/:..rest", PageTaskInstancePlugin)]
    TaskInstancePlugin { dag_id: String, run_id: String, task_id: String, page: String, rest: Vec<String> },

    // Mapped task-instance family: router.tsx:265-272 + taskInstanceRoutes.
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped", PageMapped)]
    MappedTaskInstances { dag_id: String, run_id: String, task_id: String },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/details", PageMapped)]
    MappedTaskInstanceDetails { dag_id: String, run_id: String, task_id: String },

    // Group task-instance family: router.tsx:273-280.
    #[route("/dags/:dag_id/runs/:run_id/tasks/group/:group_id", PageGroupTaskInstance)]
    GroupTaskInstances { dag_id: String, run_id: String, group_id: String },
    #[route("/dags/:dag_id/runs/:run_id/tasks/group/:group_id/iterations", PageGroupTaskInstance)]
    GroupTaskInstanceIterations { dag_id: String, run_id: String, group_id: String },

    // Task (group) family: router.tsx:281-290.
    #[route("/dags/:dag_id/tasks/group/:group_id", PageTaskGroup)]
    TaskGroupOverview { dag_id: String, group_id: String },
    #[route("/dags/:dag_id/tasks/group/:group_id/task_instances", PageTaskGroup)]
    TaskGroupTaskInstances { dag_id: String, group_id: String },
    #[route("/dags/:dag_id/tasks/group/:group_id/required_actions", PageTaskGroup)]
    TaskGroupRequiredActions { dag_id: String, group_id: String },
    #[route("/dags/:dag_id/tasks/group/:group_id/plugin/:page/:..rest", PageTaskGroupPlugin)]
    TaskGroupPlugin { dag_id: String, group_id: String, page: String, rest: Vec<String> },

    // Task-instance family, mapped-index path: router.tsx:291-295 + taskInstanceRoutes.
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index", PageMappedTaskInstance)]
    MappedTaskInstanceDefault { dag_id: String, run_id: String, task_id: String, map_index: i32 },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/logs", PageMappedTaskInstance)]
    MappedTaskInstanceLogs { dag_id: String, run_id: String, task_id: String, map_index: i32 },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/events", PageMappedTaskInstance)]
    MappedTaskInstanceEvents { dag_id: String, run_id: String, task_id: String, map_index: i32 },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/xcom", PageMappedTaskInstance)]
    MappedTaskInstanceXCom { dag_id: String, run_id: String, task_id: String, map_index: i32 },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/task-state-store", PageMappedTaskInstance)]
    MappedTaskInstanceStateStore { dag_id: String, run_id: String, task_id: String, map_index: i32 },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/code", PageMappedTaskInstance)]
    MappedTaskInstanceCode { dag_id: String, run_id: String, task_id: String, map_index: i32 },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/details", PageMappedTaskInstance)]
    MappedTaskInstanceDetailsTab { dag_id: String, run_id: String, task_id: String, map_index: i32 },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/rendered_templates", PageMappedTaskInstance)]
    MappedTaskInstanceRenderedTemplates { dag_id: String, run_id: String, task_id: String, map_index: i32 },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/task_instances", PageMappedTaskInstance)]
    MappedTaskInstanceTaskInstances { dag_id: String, run_id: String, task_id: String, map_index: i32 },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/asset_events", PageMappedTaskInstance)]
    MappedTaskInstanceAssetEvents { dag_id: String, run_id: String, task_id: String, map_index: i32 },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/required_actions", PageMappedTaskInstance)]
    MappedTaskInstanceRequiredActions { dag_id: String, run_id: String, task_id: String, map_index: i32 },
    #[route("/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/plugin/:page/:..rest", PageMappedTaskInstancePlugin)]
    MappedTaskInstancePlugin { dag_id: String, run_id: String, task_id: String, map_index: i32, page: String, rest: Vec<String> },

    // Task family: router.tsx:296-306.
    #[route("/dags/:dag_id/tasks/:task_id", PageTask)]
    TaskOverview { dag_id: String, task_id: String },
    #[route("/dags/:dag_id/tasks/:task_id/task_instances", PageTask)]
    TaskTaskInstances { dag_id: String, task_id: String },
    #[route("/dags/:dag_id/tasks/:task_id/required_actions", PageTask)]
    TaskRequiredActions { dag_id: String, task_id: String },
    #[route("/dags/:dag_id/tasks/:task_id/events", PageTask)]
    TaskEvents { dag_id: String, task_id: String },
    #[route("/dags/:dag_id/tasks/:task_id/plugin/:page/:..rest", PageTaskPlugin)]
    TaskPlugin { dag_id: String, task_id: String, page: String, rest: Vec<String> },

    // `path: "*"`: router.tsx:307-310.
    #[route("/:..segments", PageCatchAll)]
    ErrorPage { segments: Vec<String> },
}

impl Route {
    /// The page name shown by the placeholder. Every ported page replaces its placeholder, so
    /// this table doubles as the route inventory seen in a running build.
    pub fn title(&self) -> &'static str {
        match self {
            Route::Landing {} => "Dashboard",
            Route::Dashboard {} => "Dashboard",
            Route::RequiredActions {} => "Required actions",
            Route::Dags {} => "DAGs",
            Route::DagRuns {} | Route::DagRunsTab { .. } => "DAG runs",
            Route::TaskInstances {} | Route::DagTasks { .. } => "Task instances",
            Route::Assets {} | Route::AssetEvents { .. } => "Assets",
            Route::AssetPartitions { .. } => "Asset partitions",
            Route::Configs {} => "Configuration",
            Route::Settings {} => "Settings",
            Route::AssetStateStore { .. } => "Asset state store",
            Route::AssetPlugin { .. } => "Asset plugin",
            Route::DagBundles {} => "DAG bundles",
            Route::DagBundle { .. } => "DAG bundle",
            Route::Deadlines {} => "Deadlines",
            Route::Events {} | Route::DagEvents { .. } | Route::RunEvents { .. } => "Audit log",
            Route::XComs {}
            | Route::TaskInstanceXCom { .. }
            | Route::MappedTaskInstanceXCom { .. } => "XComs",
            Route::Variables {} => "Variables",
            Route::Pools {} => "Pools",
            Route::Providers {} => "Providers",
            Route::Plugins {} => "Plugins",
            Route::Security { .. } => "Security",
            Route::Connections {} => "Connections",
            Route::Jobs {} => "Jobs",
            Route::Plugin { .. } => "Plugin",
            Route::DagOverview { .. } => "DAG overview",
            Route::DagCalendar { .. } => "Calendar",
            Route::DagRequiredActions { .. } => "DAG overview",
            Route::DagBackfills { .. } | Route::DagBackfill { .. } => "Backfills",
            Route::DagCode { .. } => "DAG code",
            Route::DagVersions { .. } => "DAG versions",
            Route::DagDetails { .. } => "DAG details",
            Route::DagPlugin { .. } => "DAG plugin",
            Route::RunTaskInstances { .. } | Route::RunRequiredActions { .. } => "Task instances",
            Route::RunCode { .. } => "DAG code",
            Route::RunDetails { .. } => "DAG run details",
            Route::RunAssetEvents { .. } => "Asset events",
            Route::RunCallbacks { .. } => "Callbacks",
            Route::RunPlugin { .. } => "DAG run plugin",
            Route::TaskInstanceDefault { .. } => "Task instance",
            Route::TaskInstanceLogs { .. } | Route::MappedTaskInstanceLogs { .. } => "Logs",
            Route::TaskInstanceEvents { .. } | Route::MappedTaskInstanceEvents { .. } => {
                "Audit log"
            }
            Route::TaskInstanceStateStore { .. } | Route::MappedTaskInstanceStateStore { .. } => {
                "Task state store"
            }
            Route::TaskInstanceCode { .. } | Route::MappedTaskInstanceCode { .. } => "DAG code",
            Route::TaskInstanceDetails { .. } | Route::MappedTaskInstanceDetailsTab { .. } => {
                "Task instance details"
            }
            Route::TaskInstanceRenderedTemplates { .. }
            | Route::MappedTaskInstanceRenderedTemplates { .. } => "Rendered templates",
            Route::TaskInstanceTaskInstances { .. }
            | Route::MappedTaskInstanceTaskInstances { .. } => "Task instances",
            Route::TaskInstanceAssetEvents { .. } | Route::MappedTaskInstanceAssetEvents { .. } => {
                "Asset events"
            }
            Route::TaskInstanceRequiredActions { .. }
            | Route::MappedTaskInstanceRequiredActions { .. } => "Required actions",
            Route::TaskInstancePlugin { .. } | Route::MappedTaskInstancePlugin { .. } => "Plugin",
            Route::MappedTaskInstances { .. } => "Mapped task instances",
            Route::MappedTaskInstanceDetails { .. } => "Mapped task instance details",
            Route::MappedTaskInstanceDefault { .. } => "Mapped task instance",
            Route::GroupTaskInstances { .. } => "Task instances",
            Route::GroupTaskInstanceIterations { .. } => "Iterations",
            Route::TaskGroupOverview { .. } | Route::TaskOverview { .. } => "Task overview",
            Route::TaskGroupTaskInstances { .. } | Route::TaskTaskInstances { .. } => {
                "Task instances"
            }
            Route::TaskGroupRequiredActions { .. } | Route::TaskRequiredActions { .. } => {
                "Required actions"
            }
            Route::TaskGroupPlugin { .. } | Route::TaskPlugin { .. } => "Plugin",
            Route::TaskEvents { .. } => "Audit log",
            Route::ErrorPage { .. } => "Page not found",
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::str::FromStr;

    /// `router.tsx` literal routes, with one representative value per dynamic segment.
    pub(crate) const ROUTES: &[&str] = &[
        "/",
        "/home",
        "/required_actions",
        "/dags",
        "/dag_runs",
        "/task_instances",
        "/assets",
        "/configs",
        "/settings",
        "/assets/asset:1",
        "/assets/asset:1/partitions",
        "/assets/asset:1/asset-state-store",
        "/assets/asset:1/plugin/plugin-page/extra/deep",
        "/dag_bundles",
        "/dag_bundles/main",
        "/deadlines",
        "/events",
        "/xcoms",
        "/variables",
        "/pools",
        "/providers",
        "/plugins",
        "/security/roles/any/deep",
        "/connections",
        "/jobs",
        "/plugin/plugin-page/extra/deep",
        "/dags/dag:1",
        "/dags/dag:1/runs",
        "/dags/dag:1/tasks",
        "/dags/dag:1/calendar",
        "/dags/dag:1/required_actions",
        "/dags/dag:1/backfills",
        "/dags/dag:1/backfills/backfill:1",
        "/dags/dag:1/events",
        "/dags/dag:1/code",
        "/dags/dag:1/versions",
        "/dags/dag:1/details",
        "/dags/dag:1/plugin/plugin-page/extra/deep",
        "/dags/dag:1/runs/run:1",
        "/dags/dag:1/runs/run:1/required_actions",
        "/dags/dag:1/runs/run:1/events",
        "/dags/dag:1/runs/run:1/code",
        "/dags/dag:1/runs/run:1/details",
        "/dags/dag:1/runs/run:1/asset_events",
        "/dags/dag:1/runs/run:1/callbacks",
        "/dags/dag:1/runs/run:1/plugin/plugin-page/extra/deep",
        "/dags/dag:1/runs/run:1/tasks/task:1",
        "/dags/dag:1/runs/run:1/tasks/task:1/logs",
        "/dags/dag:1/runs/run:1/tasks/task:1/events",
        "/dags/dag:1/runs/run:1/tasks/task:1/xcom",
        "/dags/dag:1/runs/run:1/tasks/task:1/task-state-store",
        "/dags/dag:1/runs/run:1/tasks/task:1/code",
        "/dags/dag:1/runs/run:1/tasks/task:1/details",
        "/dags/dag:1/runs/run:1/tasks/task:1/rendered_templates",
        "/dags/dag:1/runs/run:1/tasks/task:1/task_instances",
        "/dags/dag:1/runs/run:1/tasks/task:1/asset_events",
        "/dags/dag:1/runs/run:1/tasks/task:1/required_actions",
        "/dags/dag:1/runs/run:1/tasks/task:1/plugin/plugin-page/extra/deep",
        "/dags/dag:1/runs/run:1/tasks/task:1/mapped",
        "/dags/dag:1/runs/run:1/tasks/task:1/mapped/details",
        "/dags/dag:1/runs/run:1/tasks/group/group:1",
        "/dags/dag:1/runs/run:1/tasks/group/group:1/iterations",
        "/dags/dag:1/tasks/group/group:1",
        "/dags/dag:1/tasks/group/group:1/task_instances",
        "/dags/dag:1/tasks/group/group:1/required_actions",
        "/dags/dag:1/tasks/group/group:1/plugin/plugin-page/extra/deep",
        "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0",
        "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/logs",
        "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/events",
        "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/xcom",
        "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/task-state-store",
        "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/code",
        "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/details",
        "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/rendered_templates",
        "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/task_instances",
        "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/asset_events",
        "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/required_actions",
        "/dags/dag:1/runs/run:1/tasks/task:1/mapped/0/plugin/plugin-page/extra/deep",
        "/dags/dag:1/tasks/task:1",
        "/dags/dag:1/tasks/task:1/task_instances",
        "/dags/dag:1/tasks/task:1/required_actions",
        "/dags/dag:1/tasks/task:1/events",
        "/dags/dag:1/tasks/task:1/plugin/plugin-page/extra/deep",
    ];

    #[test]
    fn every_upstream_route_parses() {
        for path in ROUTES {
            let route = Route::from_str(path).unwrap_or_else(|error| panic!("{path}: {error}"));
            assert_eq!(route.to_string(), *path, "round trip of {path}");
        }
    }

    #[test]
    fn plugin_splats_may_be_empty() {
        // React Router's `path: "plugin/:page/*"` matches with an empty splat.
        for path in [
            "/plugin/foo",
            "/security/roles",
            "/assets/a/plugin/foo",
            "/dags/d/plugin/foo",
            "/dags/d/runs/r/plugin/foo",
            "/dags/d/runs/r/tasks/t/plugin/foo",
            "/dags/d/runs/r/tasks/t/mapped/0/plugin/foo",
            "/dags/d/tasks/group/g/plugin/foo",
            "/dags/d/tasks/t/plugin/foo",
        ] {
            let route = Route::from_str(path).unwrap_or_else(|error| panic!("{path}: {error}"));
            assert_eq!(route.to_string(), path, "round trip of {path}");
        }
    }

    #[test]
    fn unknown_paths_fall_into_the_error_page() {
        assert_eq!(
            Route::from_str("/no/such/page").expect("catch-all"),
            Route::ErrorPage {
                segments: vec!["no".into(), "such".into(), "page".into()]
            }
        );
    }

    #[test]
    fn static_segments_win_over_dynamic_ones() {
        // `router.tsx` relies on React Router ranking: `group` is a static segment, so
        // `/tasks/group/:group_id` must not be read as a task literally named "group".
        assert_eq!(
            Route::from_str("/dags/d/runs/r/tasks/group/g").expect("group route"),
            Route::GroupTaskInstances {
                dag_id: "d".into(),
                run_id: "r".into(),
                group_id: "g".into()
            }
        );
        // Without a group id, the task route is the only match: a task named "group" is legal.
        assert_eq!(
            Route::from_str("/dags/d/runs/r/tasks/group").expect("task route"),
            Route::TaskInstanceDefault {
                dag_id: "d".into(),
                run_id: "r".into(),
                task_id: "group".into()
            }
        );
        // The same ranking applies to the Dag-level task routes. With a segment after `group`,
        // React Router picks the group page (equal score, group branch first): this is the
        // upstream quirk, not a task named "group" with a tab. Verified with react-router 7.18.5
        // matchRoutes against the router.tsx order.
        assert_eq!(
            Route::from_str("/dags/d/tasks/group/g").expect("group route"),
            Route::TaskGroupOverview {
                dag_id: "d".into(),
                group_id: "g".into()
            }
        );
        assert_eq!(
            Route::from_str("/dags/d/tasks/group/task_instances").expect("group route"),
            Route::TaskGroupOverview {
                dag_id: "d".into(),
                group_id: "task_instances".into()
            }
        );
        // With no second segment, only the task route matches: a task named "group" is legal.
        assert_eq!(
            Route::from_str("/dags/d/tasks/group").expect("task route"),
            Route::TaskOverview {
                dag_id: "d".into(),
                task_id: "group".into()
            }
        );
        // A task literally named `mapped` still reaches the task page; only the extra segment
        // selects the mapped family.
        assert_eq!(
            Route::from_str("/dags/d/runs/r/tasks/mapped").expect("task route"),
            Route::TaskInstanceDefault {
                dag_id: "d".into(),
                run_id: "r".into(),
                task_id: "mapped".into()
            }
        );
    }

    #[test]
    fn path_parameters_are_percent_decoded() {
        let route = Route::from_str("/dags/scheduled%3Acanary/runs/manual__2026-12-04T00%3A00")
            .expect("route");
        assert_eq!(
            route,
            Route::RunTaskInstances {
                dag_id: "scheduled:canary".into(),
                run_id: "manual__2026-12-04T00:00".into()
            }
        );
    }

    #[test]
    fn query_strings_and_hashes_do_not_change_the_match() {
        // Task-instance identity is path + query (`try_number`, `region_id`, `region_index`):
        // router.tsx:306 and useTaskInstanceCoordinates. The enum must still match.
        let route = Route::from_str(
            "/dags/d/runs/r/tasks/t/logs?try_number=2&region_id=region&region_index=3#tail",
        )
        .expect("route with query");
        assert_eq!(
            route,
            Route::TaskInstanceLogs {
                dag_id: "d".into(),
                run_id: "r".into(),
                task_id: "t".into()
            }
        );
    }

    #[test]
    fn trailing_slash_matches_the_same_route() {
        assert_eq!(
            Route::from_str("/dags/d/").expect("trailing slash"),
            Route::DagOverview { dag_id: "d".into() }
        );
    }

    #[test]
    fn every_variant_has_a_title() {
        for path in ROUTES {
            let route = Route::from_str(path).expect("route");
            assert!(!route.title().is_empty(), "{path} has no title");
        }
    }
}
