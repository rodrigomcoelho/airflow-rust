//! Page registration for the frozen route table.
//!
//! One component per path-parameter shape: the router macro passes every dynamic segment to the
//! page, and the wrapper asks the registered units for a handler. A ported page replaces the
//! placeholder for its variants; the route table never changes.
//!
//! A unit registers itself in the [`units`] list below (one module per line, alphabetical) and
//! exposes in its module:
//!
//! - `pub(crate) fn page(route: &Route) -> Option<Element>` matching only its own variants;
//! - `pub(crate) const OWNED_PREFIXES: &[&str]` and `OWNED_ROUTES: &[&str]` for the front door.
//!
//! Adding a unit is one line in the list plus one match arm inside the unit's module.
use dioxus::prelude::*;

use crate::Route;

/// A ported unit: the route variants it renders and the URLs it owns.
pub(crate) struct Unit {
    pub(crate) page: fn(&Route) -> Option<Element>,
    pub(crate) owned_prefixes: &'static [&'static str],
    pub(crate) owned_routes: &'static [&'static str],
}

macro_rules! units {
    ($($unit:ident),* $(,)?) => {
        $(pub(crate) mod $unit;)*

        /// The registered units, one per line, alphabetical.
        pub(crate) const UNITS: &[Unit] = &[
            $(Unit {
                page: $unit::page,
                owned_prefixes: $unit::OWNED_PREFIXES,
                owned_routes: $unit::OWNED_ROUTES,
            },)*
        ];
    };
}

#[rustfmt::skip]
units![
    admin_readonly,
    asset,
    assets,
    browse,
    bundles,
    connections,
    dag,
    dags,
    dashboard,
    error,
    plugin,
    pools,
    required_actions,
    run,
    runs,
    settings,
    task_instance,
    task_pages,
    variables,
    xcoms,
];

/// The HITL review modal shared by the Dag and run `required_actions` deep links; it owns no
/// route of its own.
mod hitl;

/// Team surfaces shared by the list pages when `core.multi_team` is on.
pub(crate) mod teams;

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

/// The first registered unit that handles `route`, or the placeholder.
fn select(route: &Route) -> Element {
    UNITS
        .iter()
        .find_map(|unit| (unit.page)(route))
        .unwrap_or_else(|| rsx! { Placeholder {} })
}

// The router macro requires each page component to accept exactly the dynamic parameters of its
// route. These wrappers exist only for that: the matched variant from the router context already
// carries the parameters, so one wrapper can serve every route with the same parameter shape.

#[component]
pub(crate) fn PageNoParams() -> Element {
    select(&use_route::<Route>())
}

#[component]
pub(crate) fn PageAsset(asset_id: String) -> Element {
    let _ = asset_id;
    select(&use_route::<Route>())
}

#[component]
pub(crate) fn PageAssetPlugin(asset_id: String, page: String, rest: Vec<String>) -> Element {
    let _ = (asset_id, page, rest);
    select(&use_route::<Route>())
}

#[component]
pub(crate) fn PageBundle(bundle_name: String) -> Element {
    let _ = bundle_name;
    select(&use_route::<Route>())
}

#[component]
pub(crate) fn PagePlugin(page: String, rest: Vec<String>) -> Element {
    let _ = (page, rest);
    select(&use_route::<Route>())
}

#[component]
pub(crate) fn PageDag(dag_id: String) -> Element {
    let _ = dag_id;
    select(&use_route::<Route>())
}

#[component]
pub(crate) fn PageDagBackfill(dag_id: String, backfill_id: String) -> Element {
    let _ = (dag_id, backfill_id);
    select(&use_route::<Route>())
}

#[component]
pub(crate) fn PageDagPlugin(dag_id: String, page: String, rest: Vec<String>) -> Element {
    let _ = (dag_id, page, rest);
    select(&use_route::<Route>())
}

#[component]
pub(crate) fn PageRun(dag_id: String, run_id: String) -> Element {
    let _ = (dag_id, run_id);
    select(&use_route::<Route>())
}

#[component]
pub(crate) fn PageRunPlugin(
    dag_id: String,
    run_id: String,
    page: String,
    rest: Vec<String>,
) -> Element {
    let _ = (dag_id, run_id, page, rest);
    select(&use_route::<Route>())
}

#[component]
pub(crate) fn PageTaskInstance(dag_id: String, run_id: String, task_id: String) -> Element {
    let _ = (dag_id, run_id, task_id);
    select(&use_route::<Route>())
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
    select(&use_route::<Route>())
}

#[component]
pub(crate) fn PageMapped(dag_id: String, run_id: String, task_id: String) -> Element {
    let _ = (dag_id, run_id, task_id);
    select(&use_route::<Route>())
}

#[component]
pub(crate) fn PageMappedTaskInstance(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i32,
) -> Element {
    let _ = (dag_id, run_id, task_id, map_index);
    select(&use_route::<Route>())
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
    select(&use_route::<Route>())
}

#[component]
pub(crate) fn PageGroupTaskInstance(dag_id: String, run_id: String, group_id: String) -> Element {
    let _ = (dag_id, run_id, group_id);
    select(&use_route::<Route>())
}

#[component]
pub(crate) fn PageTaskGroup(dag_id: String, group_id: String) -> Element {
    let _ = (dag_id, group_id);
    select(&use_route::<Route>())
}

#[component]
pub(crate) fn PageTaskGroupPlugin(
    dag_id: String,
    group_id: String,
    page: String,
    rest: Vec<String>,
) -> Element {
    let _ = (dag_id, group_id, page, rest);
    select(&use_route::<Route>())
}

#[component]
pub(crate) fn PageTask(dag_id: String, task_id: String) -> Element {
    let _ = (dag_id, task_id);
    select(&use_route::<Route>())
}

#[component]
pub(crate) fn PageTaskPlugin(
    dag_id: String,
    task_id: String,
    page: String,
    rest: Vec<String>,
) -> Element {
    let _ = (dag_id, task_id, page, rest);
    select(&use_route::<Route>())
}

#[component]
pub(crate) fn PageCatchAll(segments: Vec<String>) -> Element {
    let _ = segments;
    select(&use_route::<Route>())
}
