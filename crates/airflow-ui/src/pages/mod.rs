//! Placeholder pages for the frozen route table.
//!
//! One component per path-parameter shape: the router macro passes every dynamic segment to the
//! page, and the placeholder reads the matched variant from the router context to show its title.
//! A ported page replaces the wrapper for its variants; the route table never changes.
use dioxus::prelude::*;

use crate::Route;

pub(crate) mod admin_readonly;
pub(crate) mod connections;
pub(crate) mod dag;
pub(crate) mod dags;
pub(crate) mod pools;
pub(crate) mod runs;

#[component]
fn Placeholder() -> Element {
    let route = use_route::<Route>();
    rsx! {
        main {
            h1 { "{route.title()}" }
            p { "The Dioxus UI is migrating this Airflow page route by route." }
            p { "This is the placeholder for {route}." }
        }
    }
}

// The router macro requires each page component to accept exactly the dynamic parameters of its
// route. These wrappers exist only for that: the placeholder reads the matched variant from the
// router context, so one wrapper can serve every route with the same parameter shape.

#[component]
pub(crate) fn PageNoParams() -> Element {
    let route = use_route::<Route>();
    // The frozen table keeps sharing this wrapper with every other parameterless route, so the
    // ported pages are selected here (RT-02, RT-03, RT-04, RT-24, RT-26 and RT-27).
    match route {
        Route::Pools {} => rsx! { pools::PoolsPage {} },
        // `/dags` owns only the list; the DAG detail family stays on React until RT-05..RT-21 land.
        Route::Dags {} => rsx! { dags::DagsPage {} },
        Route::Connections {} => rsx! { connections::ConnectionsPage {} },
        Route::DagRuns {} => rsx! { runs::DagRunsPage {} },
        Route::TaskInstances {} => rsx! { runs::TaskInstancesPage {} },
        Route::Configs {} => rsx! { admin_readonly::ConfigsPage {} },
        Route::Plugins {} => rsx! { admin_readonly::PluginsPage {} },
        Route::Providers {} => rsx! { admin_readonly::ProvidersPage {} },
        Route::Jobs {} => rsx! { admin_readonly::JobsPage {} },
        _ => rsx! { Placeholder {} },
    }
}

#[component]
pub(crate) fn PageAsset(asset_id: String) -> Element {
    let _ = asset_id;
    rsx! { Placeholder {} }
}

#[component]
pub(crate) fn PageAssetPlugin(asset_id: String, page: String, rest: Vec<String>) -> Element {
    let _ = (asset_id, page, rest);
    rsx! { Placeholder {} }
}

#[component]
pub(crate) fn PageBundle(bundle_name: String) -> Element {
    let _ = bundle_name;
    rsx! { Placeholder {} }
}

#[component]
pub(crate) fn PagePlugin(page: String, rest: Vec<String>) -> Element {
    let _ = (page, rest);
    rsx! { Placeholder {} }
}

#[component]
pub(crate) fn PageDag(dag_id: String) -> Element {
    let route = use_route::<Route>();
    // RT-05/06/07/11 own the shell, Overview, Tasks and Details tabs; the other tabs of the Dag
    // family keep the placeholder until their units land.
    match route {
        Route::DagOverview { .. } => rsx! { dag::DagPage { dag_id, tab: dag::DagTab::Overview } },
        Route::DagTasks { .. } => rsx! { dag::DagPage { dag_id, tab: dag::DagTab::Tasks } },
        Route::DagDetails { .. } => rsx! { dag::DagPage { dag_id, tab: dag::DagTab::Details } },
        _ => rsx! { Placeholder {} },
    }
}

#[component]
pub(crate) fn PageDagBackfill(dag_id: String, backfill_id: String) -> Element {
    let _ = (dag_id, backfill_id);
    rsx! { Placeholder {} }
}

#[component]
pub(crate) fn PageDagPlugin(dag_id: String, page: String, rest: Vec<String>) -> Element {
    let _ = (dag_id, page, rest);
    rsx! { Placeholder {} }
}

#[component]
pub(crate) fn PageRun(dag_id: String, run_id: String) -> Element {
    let _ = (dag_id, run_id);
    rsx! { Placeholder {} }
}

#[component]
pub(crate) fn PageRunPlugin(
    dag_id: String,
    run_id: String,
    page: String,
    rest: Vec<String>,
) -> Element {
    let _ = (dag_id, run_id, page, rest);
    rsx! { Placeholder {} }
}

#[component]
pub(crate) fn PageTaskInstance(dag_id: String, run_id: String, task_id: String) -> Element {
    let _ = (dag_id, run_id, task_id);
    rsx! { Placeholder {} }
}

#[component]
pub(crate) fn PageTaskInstancePlugin(
    dag_id: String,
    run_id: String,
    task_id: String,
    page: String,
    rest: Vec<String>,
) -> Element {
    let _ = (dag_id, run_id, task_id, page, rest);
    rsx! { Placeholder {} }
}

#[component]
pub(crate) fn PageMapped(dag_id: String, run_id: String, task_id: String) -> Element {
    let _ = (dag_id, run_id, task_id);
    rsx! { Placeholder {} }
}

#[component]
pub(crate) fn PageMappedTaskInstance(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i32,
) -> Element {
    let _ = (dag_id, run_id, task_id, map_index);
    rsx! { Placeholder {} }
}

#[component]
pub(crate) fn PageMappedTaskInstancePlugin(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i32,
    page: String,
    rest: Vec<String>,
) -> Element {
    let _ = (dag_id, run_id, task_id, map_index, page, rest);
    rsx! { Placeholder {} }
}

#[component]
pub(crate) fn PageGroupTaskInstance(dag_id: String, run_id: String, group_id: String) -> Element {
    let _ = (dag_id, run_id, group_id);
    rsx! { Placeholder {} }
}

#[component]
pub(crate) fn PageTaskGroup(dag_id: String, group_id: String) -> Element {
    let _ = (dag_id, group_id);
    rsx! { Placeholder {} }
}

#[component]
pub(crate) fn PageTaskGroupPlugin(
    dag_id: String,
    group_id: String,
    page: String,
    rest: Vec<String>,
) -> Element {
    let _ = (dag_id, group_id, page, rest);
    rsx! { Placeholder {} }
}

#[component]
pub(crate) fn PageTask(dag_id: String, task_id: String) -> Element {
    let _ = (dag_id, task_id);
    rsx! { Placeholder {} }
}

#[component]
pub(crate) fn PageTaskPlugin(
    dag_id: String,
    task_id: String,
    page: String,
    rest: Vec<String>,
) -> Element {
    let _ = (dag_id, task_id, page, rest);
    rsx! { Placeholder {} }
}

#[component]
pub(crate) fn PageCatchAll(segments: Vec<String>) -> Element {
    let _ = segments;
    rsx! { Placeholder {} }
}
