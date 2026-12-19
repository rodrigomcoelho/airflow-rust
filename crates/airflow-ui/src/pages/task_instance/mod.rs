//! RT-13/RT-15/RT-16/RT-17/RT-18/RT-19: the task-instance page family.
//!
//! Ports `pages/TaskInstance/*` (Apache Airflow 3.4.0): the `DetailsLayout` shell with the
//! task-instance header card and the tab strip (RT-13), the Details tab (RT-15), XCom (RT-16),
//! Task State Store (RT-17), and Rendered Templates, Asset Events and Required Actions (RT-18).
//!
//! The same `taskInstanceRoutes` mount under `/mapped/:map_index` in the reference, so every tab
//! is shared: the mapped arms below render the same components with the map index passed through
//! (RT-19). The plugin tab is shared too; the shell builds it under the mapped base prefix and
//! keeps the mapped page's full task-instance record in its `applies_to` context.
//!
//! RT-14 adds the Logs tab: the index route renders it (the reference default tab), and the
//! explicit `/logs` shape is owned too so a user whose default tab is another one can still reach
//! it.
//!
//! Named stand-ins, owned by later units:
//! - `?try_number` is read and written here but the URL contract (FND-19) still owns the full
//!   query-key set; `region_id`/`region_index` address the row in the header, try, link and HITL
//!   reads and stay on the tab links. Tries, logs and dependencies follow the coordinates
//!   of the fetched instance, like the reference;
//! - with `try_number` next to both region coordinates the reference swaps the page for the
//!   archived try (`useTaskInstanceView`); here the header keeps the live instance;
//! - the mapped tab's count comes from the run's `ti_summaries`; the aggregate `/mapped` list and
//!   its Details tab live in `mapped_list`;
//! - like the reference, the required actions tab's visibility and count follow one map index only
//!   when the URL carries both region coordinates; a plain mapped URL reads the whole task;
//! - the log display toggles are not persisted in `localStorage` yet (FND-19 owns the write side);
//! - the loop iteration stat/row and plugin actions are not surfaced yet.

mod asset_events;
mod code;
mod details;
mod header;
mod logs;
mod mapped_list;
mod rendered_templates;
mod required_actions;
mod task_state_store;
mod xcom;

use dioxus::document::Title;
use dioxus::prelude::*;

use airflow_ui_api::QueryParams;
use airflow_ui_api::dto::runs::TaskInstanceResponse;
use airflow_ui_i18n::TranslateArgs;

use crate::Route;
use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::QueryResult;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns::task_instance as server;
use crate::detail::DetailsLayout;
use crate::detail::model::NavTab;
use crate::detail::query::current_query;
use crate::pages::asset::ASSET_CSS;
use crate::pages::required_actions::REQUIRED_ACTIONS_CSS;
use crate::plugins::applies_to::AppliesToContext;
use crate::plugins::props::PluginParams;
use crate::shell::use_shell;

use asset_events::TaskInstanceAssetEventsTab;
use details::TaskInstanceDetailsTab;
use header::{TaskInstanceHeader, TaskInstanceHistoryHeader};
use logs::TaskInstanceLogsTab;
use rendered_templates::TaskInstanceRenderedTemplatesTab;
use required_actions::TaskInstanceRequiredActionsTab;
use task_state_store::TaskInstanceStateStoreTab;
use xcom::TaskInstanceXComTab;

const TASK_INSTANCE_CSS: &str = include_str!("task_instance.css");

/// The shell and its tabs.
/// The index route renders the Logs tab, the reference default. Both plugin subtrees are prefixes
/// so a nav plugin's nested path stays inside the shell; the route-ownership matcher keeps
/// `:map_index` numeric-only.
pub(crate) const OWNED_PREFIXES: &[&str] = &[
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/plugin",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/plugin",
];
pub(crate) const OWNED_ROUTES: &[&str] = &[
    "/dags/:dag_id/runs/:run_id/tasks/:task_id",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/asset_events",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/code",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/details",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/events",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/logs",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/asset_events",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/code",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/details",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/events",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/logs",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/rendered_templates",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/required_actions",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/task-state-store",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/task_instances",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/:map_index/xcom",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/mapped/details",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/rendered_templates",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/required_actions",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/task-state-store",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/task_instances",
    "/dags/:dag_id/runs/:run_id/tasks/:task_id/xcom",
];

pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
        Route::TaskInstanceDefault {
            dag_id,
            run_id,
            task_id,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: -1,
                tab: TaskInstanceTab::Default,
            }
        }),
        Route::TaskInstanceDetails {
            dag_id,
            run_id,
            task_id,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: -1,
                tab: TaskInstanceTab::Details,
            }
        }),
        Route::TaskInstanceLogs {
            dag_id,
            run_id,
            task_id,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: -1,
                tab: TaskInstanceTab::Logs,
            }
        }),
        Route::MappedTaskInstances {
            dag_id,
            run_id,
            task_id,
        } => Some(rsx! {
            mapped_list::MappedTaskInstancesPage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                details: false,
            }
        }),
        Route::MappedTaskInstanceDetails {
            dag_id,
            run_id,
            task_id,
        } => Some(rsx! {
            mapped_list::MappedTaskInstancesPage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                details: true,
            }
        }),
        Route::MappedTaskInstanceDefault {
            dag_id,
            run_id,
            task_id,
            map_index,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: i64::from(*map_index),
                tab: TaskInstanceTab::Default,
            }
        }),
        Route::MappedTaskInstanceDetailsTab {
            dag_id,
            run_id,
            task_id,
            map_index,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: i64::from(*map_index),
                tab: TaskInstanceTab::Details,
            }
        }),
        Route::MappedTaskInstanceLogs {
            dag_id,
            run_id,
            task_id,
            map_index,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: i64::from(*map_index),
                tab: TaskInstanceTab::Logs,
            }
        }),
        Route::MappedTaskInstanceEvents {
            dag_id,
            run_id,
            task_id,
            map_index,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: i64::from(*map_index),
                tab: TaskInstanceTab::Events,
            }
        }),
        Route::MappedTaskInstanceXCom {
            dag_id,
            run_id,
            task_id,
            map_index,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: i64::from(*map_index),
                tab: TaskInstanceTab::XCom,
            }
        }),
        Route::MappedTaskInstanceStateStore {
            dag_id,
            run_id,
            task_id,
            map_index,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: i64::from(*map_index),
                tab: TaskInstanceTab::StateStore,
            }
        }),
        Route::MappedTaskInstanceCode {
            dag_id,
            run_id,
            task_id,
            map_index,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: i64::from(*map_index),
                tab: TaskInstanceTab::Code,
            }
        }),
        Route::MappedTaskInstanceRenderedTemplates {
            dag_id,
            run_id,
            task_id,
            map_index,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: i64::from(*map_index),
                tab: TaskInstanceTab::RenderedTemplates,
            }
        }),
        Route::MappedTaskInstanceTaskInstances {
            dag_id,
            run_id,
            task_id,
            map_index,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: i64::from(*map_index),
                tab: TaskInstanceTab::TaskInstances,
            }
        }),
        Route::MappedTaskInstanceAssetEvents {
            dag_id,
            run_id,
            task_id,
            map_index,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: i64::from(*map_index),
                tab: TaskInstanceTab::AssetEvents,
            }
        }),
        Route::MappedTaskInstanceRequiredActions {
            dag_id,
            run_id,
            task_id,
            map_index,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: i64::from(*map_index),
                tab: TaskInstanceTab::RequiredActions,
            }
        }),
        Route::MappedTaskInstancePlugin {
            dag_id,
            run_id,
            task_id,
            map_index,
            page,
            rest,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: i64::from(*map_index),
                tab: TaskInstanceTab::Plugin,
                plugin_page: Some(page.clone()),
                plugin_rest: rest.clone(),
            }
        }),
        Route::TaskInstanceXCom {
            dag_id,
            run_id,
            task_id,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: -1,
                tab: TaskInstanceTab::XCom,
            }
        }),
        Route::TaskInstanceStateStore {
            dag_id,
            run_id,
            task_id,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: -1,
                tab: TaskInstanceTab::StateStore,
            }
        }),
        Route::TaskInstanceRenderedTemplates {
            dag_id,
            run_id,
            task_id,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: -1,
                tab: TaskInstanceTab::RenderedTemplates,
            }
        }),
        Route::TaskInstanceAssetEvents {
            dag_id,
            run_id,
            task_id,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: -1,
                tab: TaskInstanceTab::AssetEvents,
            }
        }),
        Route::TaskInstanceEvents {
            dag_id,
            run_id,
            task_id,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: -1,
                tab: TaskInstanceTab::Events,
            }
        }),
        Route::TaskInstanceCode {
            dag_id,
            run_id,
            task_id,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: -1,
                tab: TaskInstanceTab::Code,
            }
        }),
        Route::TaskInstanceRequiredActions {
            dag_id,
            run_id,
            task_id,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: -1,
                tab: TaskInstanceTab::RequiredActions,
            }
        }),
        Route::TaskInstanceTaskInstances {
            dag_id,
            run_id,
            task_id,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: -1,
                tab: TaskInstanceTab::TaskInstances,
            }
        }),
        Route::TaskInstancePlugin {
            dag_id,
            run_id,
            task_id,
            page,
            rest,
        } => Some(rsx! {
            TaskInstancePage {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: -1,
                tab: TaskInstanceTab::Plugin,
                plugin_page: Some(page.clone()),
                plugin_rest: rest.clone(),
            }
        }),
        _ => None,
    }
}

/// Which tab of the family a route renders.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TaskInstanceTab {
    /// The index route, whose content is the Logs tab (the reference default tab).
    Default,
    Logs,
    Events,
    Code,
    Details,
    XCom,
    StateStore,
    RenderedTemplates,
    AssetEvents,
    RequiredActions,
    TaskInstances,
    /// A plugin tab below the shared shell; `TaskInstancePage` builds its full URL from the route.
    Plugin,
}

impl TaskInstanceTab {
    /// The tab's URL, which is also the path the tab strip marks active.
    pub(crate) fn path(
        self,
        dag_id: &str,
        run_id: &str,
        task_id: &str,
        map_index: i64,
    ) -> String {
        let base = task_instance_path(dag_id, run_id, task_id, map_index);
        match self {
            Self::Default => base,
            Self::Logs => format!("{base}/logs"),
            Self::Events => format!("{base}/events"),
            Self::Code => format!("{base}/code"),
            Self::Details => format!("{base}/details"),
            Self::XCom => format!("{base}/xcom"),
            Self::StateStore => format!("{base}/task-state-store"),
            Self::RenderedTemplates => format!("{base}/rendered_templates"),
            Self::AssetEvents => format!("{base}/asset_events"),
            Self::RequiredActions => format!("{base}/required_actions"),
            Self::TaskInstances => format!("{base}/task_instances"),
            Self::Plugin => format!("{base}/plugin"),
        }
    }
}

fn task_instance_path(dag_id: &str, run_id: &str, task_id: &str, map_index: i64) -> String {
    if map_index >= 0 {
        format!("/dags/{dag_id}/runs/{run_id}/tasks/{task_id}/mapped/{map_index}")
    } else {
        format!("/dags/{dag_id}/runs/{run_id}/tasks/{task_id}")
    }
}

/// `useTaskInstanceCoordinates`: the region coordinates the URL carries, as a query string.
fn region_query(params: &QueryParams) -> String {
    let mut region = QueryParams::default();
    for key in ["region_id", "region_index"] {
        if let Some(value) = params.get_raw(key) {
            region.set_raw(key, value.to_string());
        }
    }
    region.to_query_string()
}

/// The region coordinates of a fetched instance, as a query string; empty in the sentinel region.
fn instance_region(task_instance: &TaskInstanceResponse) -> String {
    let mut region = QueryParams::default();
    if let (Some(region_id), Some(region_index)) =
        (&task_instance.region_id, task_instance.region_index)
    {
        region.set_raw("region_id", region_id.clone());
        region.set_raw("region_index", region_index.to_string());
    }
    region.to_query_string()
}

/// `useRequiredActionTabs`'s `exact`: both region coordinates are in the URL.
fn is_exact(params: &QueryParams) -> bool {
    ["region_id", "region_index"]
        .iter()
        .all(|key| params.get_raw(key).is_some())
}

/// `isExactTryView` (`useTaskInstanceView.ts:28-31`): the archived-try view needs the try number
/// and both region coordinates.
pub(super) fn is_exact_try_view(params: &QueryParams) -> bool {
    ["try_number", "region_id", "region_index"]
        .iter()
        .all(|key| params.get_raw(key).is_some())
}

fn exact_try_number(params: &QueryParams) -> Option<i32> {
    if !is_exact_try_view(params) {
        return None;
    }
    params
        .get_raw("try_number")
        .and_then(|value| value.parse::<i32>().ok())
}

/// The archived try header and tabs read the try details record, not the live row.
fn history_instance(
    history: &server::TaskTry,
    live: Option<&TaskInstanceResponse>,
) -> TaskInstanceResponse {
    let map_index = live
        .map(server::effective_map_index)
        .unwrap_or(history.map_index);
    TaskInstanceResponse {
        id: history.id.clone(),
        task_id: history.task_id.clone(),
        dag_id: history.dag_id.clone(),
        dag_run_id: history.dag_run_id.clone(),
        map_index,
        region_id: history.region_id.clone(),
        region_index: history.region_index,
        in_loop: history.loop_iteration.is_some(),
        loop_iteration: history.loop_iteration.clone(),
        logical_date: None,
        run_after: None,
        start_date: history.start_date.clone(),
        end_date: history.end_date.clone(),
        duration: history.duration,
        state: history.state.clone(),
        try_number: history.try_number,
        max_tries: history.max_tries,
        task_display_name: history
            .task_display_name
            .clone()
            .unwrap_or_else(|| history.task_id.clone()),
        dag_display_name: history
            .dag_display_name
            .clone()
            .unwrap_or_else(|| history.dag_id.clone()),
        hostname: history.hostname.clone(),
        unixname: history.unixname.clone(),
        pool: history.pool.clone().unwrap_or_default(),
        pool_slots: 0,
        queue: history.queue.clone(),
        priority_weight: history.priority_weight,
        operator: None,
        operator_name: history.operator_name.clone(),
        queued_when: history.queued_when.clone(),
        scheduled_when: history.scheduled_when.clone(),
        pid: history.pid,
        executor: None,
        executor_config: history
            .executor_config
            .clone()
            .unwrap_or_else(|| "None".to_string()),
        note: history.note.clone(),
        rendered_map_index: live.and_then(|instance| instance.rendered_map_index.clone()),
        rendered_fields: None,
        trigger: None,
        triggerer_job: None,
        dag_version: history.dag_version.clone(),
        team_name: None,
        state_reason: history.state_reason.clone(),
        retry_at: history.retry_at.clone(),
    }
}

/// `TaskInstance.tsx:109-114`: an archived try replaces the whole page with its logs route, keeping
/// the current query.
fn historical_redirect_target(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i64,
    params: &QueryParams,
) -> String {
    let target = format!(
        "{}/logs",
        task_instance_path(dag_id, run_id, task_id, map_index)
    );
    let query = params.to_query_string();
    if query.is_empty() {
        target
    } else {
        format!("{target}?{query}")
    }
}

/// `trySearch`: the region coordinates and the selected try, kept by the logs, details and
/// required-actions tabs only.
fn try_search(params: &QueryParams) -> String {
    let mut search = QueryParams::default();
    for key in ["region_id", "region_index", "try_number"] {
        if let Some(value) = params.get_raw(key) {
            search.set_raw(key, value.to_string());
        }
    }
    search.to_query_string()
}

fn is_archived_tab(tab: TaskInstanceTab) -> bool {
    matches!(
        tab,
        TaskInstanceTab::Default
            | TaskInstanceTab::Logs
            | TaskInstanceTab::Details
            | TaskInstanceTab::RequiredActions
    )
}

/// `useRequiredActionTabs`: the list is narrowed to one task instance only with both region
/// coordinates; otherwise the whole task answers, on a mapped URL too.
fn hitl_scope(params: &QueryParams, map_index: i64) -> String {
    if is_exact(params) {
        format!("map_index={map_index}&{}", region_query(params))
    } else {
        String::new()
    }
}

/// `useRequiredActionTabs`: the HITL read answered with nothing, or failed for good. An error with
/// a fetch in flight is a server-side failure the client is still retrying.
fn hitl_is_empty(hitl: &QueryResult<server::TaskHitl>) -> bool {
    match &hitl.data {
        Some(data) => data.total_entries == 0,
        None => hitl.error.is_some() && !hitl.is_fetching,
    }
}

/// Where `autoRedirect` sends an empty Required Actions page: the same instance with its query for
/// an exact coordinate, otherwise the task without its map index.
fn empty_hitl_target(
    params: &QueryParams,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i64,
) -> String {
    if is_exact(params) {
        format!(
            "{}?{}",
            task_instance_path(dag_id, run_id, task_id, map_index),
            params.to_query_string()
        )
    } else {
        task_instance_path(dag_id, run_id, task_id, -1)
    }
}

/// The full URL of a plugin tab, splat included; it is the path its tab is active on.
fn plugin_path(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i64,
    page: &str,
    rest: &[String],
) -> String {
    let mut path = format!(
        "{}/plugin/{page}",
        task_instance_path(dag_id, run_id, task_id, map_index)
    );
    for segment in rest {
        path.push('/');
        path.push_str(segment);
    }
    path
}

/// The task-instance page: header, tabs and the selected tab's content.
#[component]
fn TaskInstancePage(
    dag_id: String,
    run_id: String,
    task_id: String,
    map_index: i64,
    tab: TaskInstanceTab,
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
    let fallback_page_limit = config
        .data
        .as_ref()
        .map(|config| config.fallback_page_limit.max(1) as usize)
        .unwrap_or(50);
    let multi_team = config.data.as_ref().is_some_and(|config| config.multi_team);
    let mapped = map_index >= 0;

    let params = current_query();
    let region = region_query(&params);
    let exact_try = exact_try_number(&params);
    let instance_query = use_query(
        server::task_instance_key(&dag_id, &run_id, &task_id, map_index, &region),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let task_id = task_id.clone();
            let region = region.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let task_id = task_id.clone();
                let region = region.clone();
                async move {
                    server::task_instance(dag_id, run_id, task_id, map_index, region)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let live_data = instance_query.data.as_ref().map(|instance| {
        let mut instance = instance.clone();
        instance.map_index = server::effective_map_index(&instance);
        instance
    });

    // `useTaskInstanceView`: with `try_number` next to both region coordinates, read the archived
    // try with the same region coordinates and let it replace the live row once both have settled.
    let try_query = use_query(
        server::try_key(
            &dag_id,
            &run_id,
            &task_id,
            exact_try.unwrap_or(0),
            map_index,
            &region,
        ),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let task_id = task_id.clone();
            let region = region.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let task_id = task_id.clone();
                let region = region.clone();
                async move {
                    server::task_instance_try(
                        dag_id,
                        run_id,
                        task_id,
                        exact_try.unwrap_or(1),
                        map_index,
                        region,
                    )
                    .await
                    .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: exact_try.is_some(),
            ..QueryOptions::default()
        },
    )?;
    let history_data = try_query.data.clone();
    let live_settled = live_data.is_some() || instance_query.error.is_some();
    let historical = exact_try.is_some()
        && history_data.is_some()
        && live_settled
        && !instance_query.is_placeholder_data
        && match (&live_data, &history_data) {
            (Some(live), Some(history)) => {
                live.id != history.id || live.try_number != history.try_number
            }
            (None, Some(_)) => true,
            _ => false,
        };
    let historical_try = if historical {
        history_data.clone()
    } else {
        None
    };
    let task_instance: Option<TaskInstanceResponse> = if historical {
        historical_try
            .as_ref()
            .map(|history| history_instance(history, live_data.as_ref()))
    } else if exact_try.is_some() && history_data.is_none() {
        None
    } else {
        live_data.clone()
    };
    let live_task_instance: Option<TaskInstanceResponse> = if historical
        || (exact_try.is_some() && history_data.is_none())
    {
        None
    } else {
        live_data.clone()
    };
    let view_loading = if exact_try.is_some() {
        instance_query.is_loading() || try_query.is_loading()
    } else {
        instance_query.is_loading()
    };

    let hitl_scope = hitl_scope(&params, map_index);
    let hitl_query = use_query(
        server::hitl_key(&dag_id, &run_id, &task_id, &hitl_scope),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let task_id = task_id.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                let task_id = task_id.clone();
                let hitl_scope = hitl_scope.clone();
                async move {
                    server::task_instance_hitl(dag_id, run_id, task_id, hitl_scope)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;

    // `TaskInstance.tsx:113-121`: the mapped tab counts every instance behind the task, read from
    // the run summary' `child_states`. An unmapped route skips the read.
    let summaries_query = use_query(
        crate::data::detail::grid_summaries_key(&dag_id, &run_id),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                async move {
                    crate::data::detail::grid_summaries(dag_id, run_id, None)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: mapped,
            ..QueryOptions::default()
        },
    )?;
    let mapped_count = summaries_query
        .data
        .as_ref()
        .and_then(|runs| runs.iter().find(|run| run.run_id == run_id))
        .and_then(|run| run.task_instances.iter().find(|ti| ti.task_id == task_id))
        .and_then(|ti| ti.child_states.as_ref())
        .map(|states| states.values().sum())
        .unwrap_or(0);

    // After the last suspending read. `navigate(...)` pushes in the reference, so this does too.
    let navigator = use_navigator();
    let historical_leave = historical && !is_archived_tab(tab);
    use_effect(use_reactive(
        (&historical_leave, &dag_id, &run_id, &task_id, &map_index),
        move |(leave, dag_id, run_id, task_id, map_index)| {
            if leave {
                let params = current_query();
                navigator.replace(historical_redirect_target(
                    &dag_id, &run_id, &task_id, map_index, &params,
                ));
            }
        },
    ));
    let leave = tab == TaskInstanceTab::RequiredActions && hitl_is_empty(&hitl_query);
    use_effect(use_reactive(
        (&leave, &dag_id, &run_id, &task_id, &map_index),
        move |(leave, dag_id, run_id, task_id, map_index)| {
            if leave {
                let params = current_query();
                navigator.push(empty_hitl_target(
                    &params, &dag_id, &run_id, &task_id, map_index,
                ));
            }
        },
    ));

    let title = format!("{task_id} - {instance_name}");
    let base_path = task_instance_path(&dag_id, &run_id, &task_id, map_index);
    let mut tabs = visible_tabs(
        &shell,
        task_instance_tabs(&shell, &dag_id, &run_id, &task_id, map_index, mapped_count),
        hitl_query.data.as_ref(),
    );
    if historical {
        let details_href = format!("{base_path}/details");
        let required_actions_href = format!("{base_path}/required_actions");
        tabs.retain(|tab| {
            tab.href == base_path
                || tab.href == details_href
                || tab.href == required_actions_href
        });
    }
    // `TaskInstance.tsx`'s `coordinateSearch`: a tab change keeps the region coordinates; logs,
    // details and required actions also keep the selected try.
    let region_search = region.clone();
    let tab_try_search = try_search(&params);
    for tab in &mut tabs {
        let keeps_try = tab.href == base_path
            || tab.href == format!("{base_path}/details")
            || tab.href == format!("{base_path}/required_actions");
        let search = if keeps_try {
            &tab_try_search
        } else {
            &region_search
        };
        if !search.is_empty() {
            tab.href = format!("{}?{search}", tab.href);
        }
    }
    let current_path = match (tab, plugin_page.as_deref()) {
        (TaskInstanceTab::Plugin, Some(page)) => plugin_path(
            &dag_id,
            &run_id,
            &task_id,
            map_index,
            page,
            &plugin_rest,
        ),
        _ => tab.path(&dag_id, &run_id, &task_id, map_index),
    };
    let header = if historical {
        task_instance.as_ref().map(|instance| {
            rsx! { TaskInstanceHistoryHeader { task_instance: instance.clone() } }
        })
    } else if let Some(instance) = &task_instance {
        Some(rsx! { TaskInstanceHeader { task_instance: instance.clone(), multi_team } })
    } else if view_loading {
        None
    } else {
        let model = shell.t("common", "taskInstance_one");
        Some(rsx! {
            h1 { class: "ti-missing",
                {
                    shell.t_args(
                        "common",
                        "noItemsFound",
                        &TranslateArgs::new().var("modelName", model.as_str()),
                    )
                }
            }
        })
    };
    let content = if historical_leave {
        rsx! {}
    } else {
        match (tab, &task_instance) {
            (TaskInstanceTab::Default | TaskInstanceTab::Logs, Some(instance)) => rsx! {
                TaskInstanceLogsTab {
                    dag_id: dag_id.clone(),
                    run_id: run_id.clone(),
                    task_id: task_id.clone(),
                    path: current_path.clone(),
                    task_instance: instance.clone(),
                    historical,
                }
            },
            (TaskInstanceTab::Default | TaskInstanceTab::Logs, None) => rsx! {},
            (TaskInstanceTab::Details, Some(instance)) => rsx! {
                TaskInstanceDetailsTab {
                    dag_id: dag_id.clone(),
                    run_id: run_id.clone(),
                    task_id: task_id.clone(),
                    map_index,
                    path: current_path.clone(),
                    task_instance: instance.clone(),
                    live_task_instance: live_task_instance.clone(),
                    historical_try: historical_try.clone(),
                    historical,
                    multi_team,
                }
            },
        (TaskInstanceTab::XCom, _) => rsx! {
            TaskInstanceXComTab {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index,
                path: current_path.clone(),
                fallback_page_limit,
            }
        },
        (TaskInstanceTab::StateStore, _) => rsx! {
            TaskInstanceStateStoreTab {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index,
                path: current_path.clone(),
                fallback_page_limit,
            }
        },
        (TaskInstanceTab::RenderedTemplates, Some(instance)) => rsx! {
            TaskInstanceRenderedTemplatesTab { rendered_fields: instance.rendered_fields.clone() }
        },
        (TaskInstanceTab::AssetEvents, _) => rsx! {
            TaskInstanceAssetEventsTab {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index,
                path: current_path.clone(),
                fallback_page_limit,
            }
        },
        (TaskInstanceTab::RequiredActions, Some(instance)) => {
            let live = live_data.as_ref().unwrap_or(instance);
            rsx! {
                TaskInstanceRequiredActionsTab {
                    dag_id: dag_id.clone(),
                    run_id: run_id.clone(),
                    task_id: task_id.clone(),
                    map_index,
                    path: current_path.clone(),
                    task_instance: live.clone(),
                }
            }
        },
        (TaskInstanceTab::Events, _) => rsx! {
            crate::pages::browse::events::EventsTable {
                dag_id: Some(dag_id.clone()),
                run_id: Some(run_id.clone()),
                task_id: Some(task_id.clone()),
                path: Some(current_path.clone()),
            }
        },
        (TaskInstanceTab::Code, _) => rsx! {
            code::TaskInstanceCodeTab { dag_id: dag_id.clone(), path: current_path.clone() }
        },
        (TaskInstanceTab::TaskInstances, _) => rsx! {
            crate::pages::runs::TaskInstancesTable {
                dag_id: Some(dag_id.clone()),
                run_id: Some(run_id.clone()),
                task_id: Some(task_id.clone()),
                path: Some(current_path.clone()),
            }
        },
        (TaskInstanceTab::Plugin, _) => rsx! {
            crate::pages::plugin::PluginView {
                page: plugin_page.clone().unwrap_or_default(),
                rest: plugin_rest.clone(),
                params: PluginParams {
                    dag_id: Some(dag_id.clone()),
                    run_id: Some(run_id.clone()),
                    task_id: Some(task_id.clone()),
                    map_index: mapped.then(|| map_index.to_string()),
                    ..PluginParams::default()
                },
            }
        },
        (TaskInstanceTab::Details, None)
        | (TaskInstanceTab::RenderedTemplates, None)
        | (TaskInstanceTab::RequiredActions, None) => rsx! {},
        }
    };
    // The mapped route has no `plugin_prefix` shape; pass its base so the shell keeps the map
    // level. Its full task-instance record stays the one the page header already fetched.
    let plugin_base = mapped.then(|| task_instance_path(&dag_id, &run_id, &task_id, map_index));
    let plugin_context = if mapped {
        AppliesToContext {
            task_instance: task_instance
                .as_ref()
                .and_then(|instance| serde_json::to_value(instance).ok()),
            ..AppliesToContext::default()
        }
    } else {
        AppliesToContext::default()
    };

    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: "{TASK_INSTANCE_CSS}\n{ASSET_CSS}\n{REQUIRED_ACTIONS_CSS}" }
            div { class: "ti-page", style: "display:contents",
            DetailsLayout {
                dag_id: dag_id.clone(),
                run_id: Some(run_id.clone()),
                task_id: Some(task_id.clone()),
                map_index: map_index.to_string(),
                is_mapped_route: mapped,
                tabs,
                current_path,
                plugin_destination: if historical {
                    String::new()
                } else {
                    "task_instance".to_string()
                },
                plugin_base,
                plugin_search: region,
                plugin_context,
                header,
                {content}
            }
        }
    }
}

/// `(label key, segment)` pairs of every standard tab, in upstream order (`TaskInstance.tsx:70-80`).
const TAB_SEGMENTS: [(&str, &str); 9] = [
    ("tabs.logs", ""),
    ("tabs.requiredActions", "required_actions"),
    ("tabs.renderedTemplates", "rendered_templates"),
    ("tabs.xcom", "xcom"),
    ("tabs.taskStateStore", "task-state-store"),
    ("tabs.assetEvents", "asset_events"),
    ("tabs.auditLog", "events"),
    ("tabs.code", "code"),
    ("tabs.details", "details"),
];

/// The tab list of `TaskInstance.tsx:70-80`: every standard tab in upstream order, with the
/// Mapped Task Instances tab after Logs for a mapped index (`TaskInstance.tsx:130-143`).
fn task_instance_tabs(
    shell: &crate::shell::ShellContext,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i64,
    mapped_count: i64,
) -> Vec<NavTab> {
    let base = task_instance_path(dag_id, run_id, task_id, map_index);
    let mut tabs: Vec<NavTab> = TAB_SEGMENTS
        .iter()
        .map(|(key, segment)| {
            let href = if segment.is_empty() {
                base.clone()
            } else {
                format!("{base}/{segment}")
            };
            let tab = NavTab::new(shell.t("dag", key), href);
            // The Logs tab points at the index route; it stays reachable at `/logs` too because a
            // later user-setting can make another tab the default.
            if segment.is_empty() {
                tab.matching(["logs"])
            } else {
                tab
            }
        })
        .collect();
    if map_index >= 0 {
        tabs.insert(
            1,
            NavTab::new(
                shell.t_args(
                    "dag",
                    "tabs.mappedTaskInstances",
                    &TranslateArgs::new().count(mapped_count as f64),
                ),
                format!("{base}/task_instances"),
            )
            .matching(["task_instances"]),
        );
    }
    tabs
}

/// `useRequiredActionTabs`: the Required Actions tab only exists when the instance has a HITL
/// detail, and its label carries the pending count.
fn visible_tabs(
    shell: &crate::shell::ShellContext,
    mut tabs: Vec<NavTab>,
    hitl: Option<&server::TaskHitl>,
) -> Vec<NavTab> {
    let has_data = hitl.is_some_and(|hitl| hitl.total_entries > 0);
    if !has_data {
        tabs.retain(|tab| !tab.href.ends_with("/required_actions"));
        return tabs;
    }
    let pending = hitl.map(|hitl| hitl.pending_actions).unwrap_or(0);
    if pending > 0
        && let Some(tab) = tabs
            .iter_mut()
            .find(|tab| tab.href.ends_with("/required_actions"))
    {
        tab.label = shell.t_args(
            "hitl",
            "requiredActionCount",
            &TranslateArgs::new().count(pending as f64),
        );
    }
    tabs
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_owned_tab_has_its_route() {
        assert_eq!(
            TaskInstanceTab::Default.path("etl", "run", "extract", -1),
            "/dags/etl/runs/run/tasks/extract"
        );
        assert_eq!(
            TaskInstanceTab::Logs.path("etl", "run", "extract", -1),
            "/dags/etl/runs/run/tasks/extract/logs"
        );
        assert_eq!(
            TaskInstanceTab::Details.path("etl", "run", "extract", -1),
            "/dags/etl/runs/run/tasks/extract/details"
        );
        assert_eq!(
            TaskInstanceTab::Default.path("etl", "run", "extract", 2),
            "/dags/etl/runs/run/tasks/extract/mapped/2"
        );
        assert_eq!(
            TaskInstanceTab::Details.path("etl", "run", "extract", 2),
            "/dags/etl/runs/run/tasks/extract/mapped/2/details"
        );
        assert_eq!(
            TaskInstanceTab::XCom.path("etl", "run", "extract", -1),
            "/dags/etl/runs/run/tasks/extract/xcom"
        );
        assert_eq!(
            TaskInstanceTab::StateStore.path("etl", "run", "extract", -1),
            "/dags/etl/runs/run/tasks/extract/task-state-store"
        );
        assert_eq!(
            TaskInstanceTab::RenderedTemplates.path("etl", "run", "extract", -1),
            "/dags/etl/runs/run/tasks/extract/rendered_templates"
        );
        assert_eq!(
            TaskInstanceTab::AssetEvents.path("etl", "run", "extract", -1),
            "/dags/etl/runs/run/tasks/extract/asset_events"
        );
        assert_eq!(
            TaskInstanceTab::RequiredActions.path("etl", "run", "extract", -1),
            "/dags/etl/runs/run/tasks/extract/required_actions"
        );
        assert_eq!(
            TaskInstanceTab::Events.path("etl", "run", "extract", -1),
            "/dags/etl/runs/run/tasks/extract/events"
        );
        assert_eq!(
            TaskInstanceTab::Code.path("etl", "run", "extract", -1),
            "/dags/etl/runs/run/tasks/extract/code"
        );
        assert_eq!(
            TaskInstanceTab::TaskInstances.path("etl", "run", "extract", -1),
            "/dags/etl/runs/run/tasks/extract/task_instances"
        );
        assert_eq!(
            TaskInstanceTab::Plugin.path("etl", "run", "extract", -1),
            "/dags/etl/runs/run/tasks/extract/plugin"
        );
        assert_eq!(
            plugin_path(
                "etl",
                "run",
                "extract",
                2,
                "review",
                &["deep".to_string()],
            ),
            "/dags/etl/runs/run/tasks/extract/mapped/2/plugin/review/deep"
        );
    }

    #[test]
    fn every_standard_tab_has_a_mapped_path() {
        for tab in [
            TaskInstanceTab::Default,
            TaskInstanceTab::Logs,
            TaskInstanceTab::Events,
            TaskInstanceTab::Code,
            TaskInstanceTab::Details,
            TaskInstanceTab::XCom,
            TaskInstanceTab::StateStore,
            TaskInstanceTab::RenderedTemplates,
            TaskInstanceTab::AssetEvents,
            TaskInstanceTab::RequiredActions,
            TaskInstanceTab::TaskInstances,
            TaskInstanceTab::Plugin,
        ] {
            let path = tab.path("etl", "run", "extract", 2);
            assert!(path.contains("/mapped/2"), "{path}");
        }
    }

    #[test]
    fn only_the_ported_shapes_are_owned() {
        for path in [
            "/dags/etl/runs/run/tasks/extract",
            "/dags/etl/runs/run/tasks/extract/logs",
            "/dags/etl/runs/run/tasks/extract/details",
            "/dags/etl/runs/run/tasks/extract/xcom",
            "/dags/etl/runs/run/tasks/extract/task-state-store",
            "/dags/etl/runs/run/tasks/extract/required_actions",
            "/dags/etl/runs/run/tasks/extract/rendered_templates",
            "/dags/etl/runs/run/tasks/extract/asset_events",
            "/dags/etl/runs/run/tasks/extract/mapped",
            "/dags/etl/runs/run/tasks/extract/mapped/details",
            "/dags/etl/runs/run/tasks/extract/task_instances",
            "/dags/etl/runs/run/tasks/extract/events",
            "/dags/etl/runs/run/tasks/extract/code",
            "/dags/etl/runs/run/tasks/extract/plugin/review",
            "/dags/etl/runs/run/tasks/extract/plugin/review/deep",
            "/dags/etl/runs/run/tasks/extract/mapped/0",
            "/dags/etl/runs/run/tasks/extract/mapped/0/logs",
            "/dags/etl/runs/run/tasks/extract/mapped/0/events",
            "/dags/etl/runs/run/tasks/extract/mapped/0/xcom",
            "/dags/etl/runs/run/tasks/extract/mapped/0/task-state-store",
            "/dags/etl/runs/run/tasks/extract/mapped/0/code",
            "/dags/etl/runs/run/tasks/extract/mapped/0/details",
            "/dags/etl/runs/run/tasks/extract/mapped/0/rendered_templates",
            "/dags/etl/runs/run/tasks/extract/mapped/0/task_instances",
            "/dags/etl/runs/run/tasks/extract/mapped/0/asset_events",
            "/dags/etl/runs/run/tasks/extract/mapped/0/required_actions",
            "/dags/etl/runs/run/tasks/extract/mapped/0/plugin/review",
            "/dags/etl/runs/run/tasks/extract/mapped/0/plugin/review/deep",
        ] {
            assert!(crate::route_ownership::owned(path), "{path}");
        }
        for path in [
            "/dags/etl/runs/run/tasks/extract/mapped/not-a-number/logs",
            "/dags/etl/runs/run/tasks/extract/mapped/details/plugin/review",
        ] {
            assert!(!crate::route_ownership::owned(path), "{path}");
        }
    }

    #[test]
    fn only_a_full_region_coordinate_narrows_the_hitl_read() {
        let scope = |query: &str| hitl_scope(&QueryParams::parse(query), 0);
        assert_eq!(scope(""), "");
        assert_eq!(scope("region_id=r&try_number=2"), "");
        assert_eq!(scope("region_index=0"), "");
        assert_eq!(
            scope("region_id=r&region_index=0&try_number=2"),
            "map_index=0&region_id=r&region_index=0"
        );
        assert_eq!(
            region_query(&QueryParams::parse("try_number=2&region_id=r")),
            "region_id=r"
        );
    }

    #[test]
    fn the_archived_try_view_needs_a_try_number_and_both_region_coordinates() {
        for (query, expected) in [
            ("try_number=2&region_id=r&region_index=1", true),
            ("try_number=2&region_id=r", false),
            ("try_number=2&region_index=1", false),
            ("region_id=r&region_index=1", false),
            ("", false),
        ] {
            assert_eq!(
                is_exact_try_view(&QueryParams::parse(query)),
                expected,
                "{query}"
            );
        }
    }

    #[test]
    fn the_archived_try_view_reads_and_links_keep_the_region() {
        let params = QueryParams::parse("region_id=g&region_index=1&try_number=2&log_level=error");
        assert_eq!(exact_try_number(&params), Some(2));
        assert_eq!(try_search(&params), "region_id=g&region_index=1&try_number=2");
        assert_eq!(
            historical_redirect_target("d", "r", "t", 1, &params),
            "/dags/d/runs/r/tasks/t/mapped/1/logs?region_id=g&region_index=1&try_number=2&log_level=error"
        );
        assert_ne!(
            server::try_key("d", "r", "t", 2, 1, ""),
            server::try_key("d", "r", "t", 2, 1, "region_id=g&region_index=1")
        );
    }

    #[test]
    fn an_archived_loop_pass_keeps_the_public_map_index_of_the_live_row() {
        let history: server::TaskTry = serde_json::from_value(serde_json::json!({
            "id": "retained",
            "task_id": "t",
            "dag_id": "d",
            "dag_run_id": "r",
            "map_index": 1,
            "region_id": "11111111-1111-4111-8111-111111111111",
            "region_index": 1,
            "loop_iteration": {"loop_id": "body", "iteration": 2},
            "try_number": 2,
            "max_tries": 2,
            "state": "success"
        }))
        .expect("history");
        let live: TaskInstanceResponse = serde_json::from_value(serde_json::json!({
            "id": "live",
            "task_id": "t",
            "dag_id": "d",
            "dag_run_id": "r",
            "map_index": 2,
            "region_id": "11111111-1111-4111-8111-111111111111",
            "region_index": 2,
            "in_loop": false,
            "try_number": 3,
            "max_tries": 2,
            "task_display_name": "t",
            "dag_display_name": "d",
            "pool": "default_pool",
            "pool_slots": 1,
            "executor_config": "{}",
            "rendered_map_index": null,
            "state": "running"
        }))
        .expect("live");
        assert_eq!(server::effective_map_index(&live), -1);
        let converted = history_instance(&history, Some(&live));
        assert_eq!(converted.map_index, -1);
        assert_eq!(converted.try_number, 2);
        assert_eq!(converted.id, "retained");
        assert!(converted.in_loop);
        assert_eq!(
            converted.loop_iteration.map(|iteration| (iteration.loop_id, iteration.iteration)),
            Some(("body".to_string(), 2))
        );
    }

    #[test]
    fn the_reads_keep_regions_apart() {
        let mut instance: TaskInstanceResponse = serde_json::from_value(serde_json::json!({
            "id": "1", "task_id": "t", "dag_id": "d", "dag_run_id": "r", "map_index": 3,
            "try_number": 1, "max_tries": 0, "in_loop": false, "task_display_name": "t", "dag_display_name": "d",
            "pool": "p", "pool_slots": 1, "run_after": "2026-01-15T00:00:00Z"
        }))
        .expect("instance");
        assert_eq!(instance_region(&instance), "");
        instance.region_id = Some("g".into());
        instance.region_index = Some(3);
        let region = instance_region(&instance);
        assert_eq!(region, "region_id=g&region_index=3");
        assert_ne!(
            server::tries_key("d", "r", "t", 3, ""),
            server::tries_key("d", "r", "t", 3, &region)
        );
    }

    #[test]
    fn an_empty_required_actions_page_keeps_only_an_exact_coordinate() {
        let target = |query: &str, map_index| {
            empty_hitl_target(&QueryParams::parse(query), "d", "r", "t", map_index)
        };
        assert_eq!(
            target("region_id=g&region_index=0&try_number=2", 0),
            "/dags/d/runs/r/tasks/t/mapped/0?region_id=g&region_index=0&try_number=2"
        );
        assert_eq!(
            target("region_id=g&region_index=0", -1),
            "/dags/d/runs/r/tasks/t?region_id=g&region_index=0"
        );
        assert_eq!(target("try_number=2", 0), "/dags/d/runs/r/tasks/t");
        assert_eq!(target("region_id=g", 0), "/dags/d/runs/r/tasks/t");
    }

    #[test]
    fn the_required_actions_page_waits_for_the_read_to_settle() {
        let mut hitl = QueryResult::idle(server::hitl_key("d", "r", "t", ""));
        assert!(!hitl_is_empty(&hitl));
        hitl.error = Some(QueryError::from_status(500, "down"));
        hitl.is_fetching = true;
        assert!(!hitl_is_empty(&hitl), "a retry is in flight");
        hitl.is_fetching = false;
        assert!(hitl_is_empty(&hitl));
        let data = |total_entries| server::TaskHitl {
            total_entries,
            pending_actions: 0,
        };
        hitl.data = Some(data(1));
        assert!(!hitl_is_empty(&hitl));
        hitl.data = Some(data(0));
        assert!(hitl_is_empty(&hitl));
    }

    #[test]
    fn the_tab_strip_follows_the_upstream_order() {
        let segments: Vec<&str> = TAB_SEGMENTS.iter().map(|(_, segment)| *segment).collect();
        assert_eq!(
            segments,
            [
                "",
                "required_actions",
                "rendered_templates",
                "xcom",
                "task-state-store",
                "asset_events",
                "events",
                "code",
                "details",
            ]
        );
    }
}

#[cfg(all(test, feature = "server"))]
mod server_tests {
    use crate::server::{router, test_ssr::get};
    use dioxus::server::axum::body::Body;
    use dioxus::server::axum::http::{Method, Request, StatusCode};
    use tower::ServiceExt;

    #[tokio::test]
    async fn ssr_renders_the_task_instance_shell_with_the_tab_strip() {
        for path in [
            "/dags/canary/runs/scheduled__1/tasks/extract",
            "/dags/canary/runs/scheduled__1/tasks/extract/logs",
            "/dags/canary/runs/scheduled__1/tasks/extract/details",
            "/dags/canary/runs/scheduled__1/tasks/extract/mapped",
            "/dags/canary/runs/scheduled__1/tasks/extract/mapped/details",
            "/dags/canary/runs/scheduled__1/tasks/extract/mapped/0",
            "/dags/canary/runs/scheduled__1/tasks/extract/mapped/0/details",
            "/dags/canary/runs/scheduled__1/tasks/extract/mapped/0/logs",
            "/dags/canary/runs/scheduled__1/tasks/extract/mapped/0/events",
            "/dags/canary/runs/scheduled__1/tasks/extract/mapped/0/xcom",
            "/dags/canary/runs/scheduled__1/tasks/extract/mapped/0/task-state-store",
            "/dags/canary/runs/scheduled__1/tasks/extract/mapped/0/code",
            "/dags/canary/runs/scheduled__1/tasks/extract/mapped/0/rendered_templates",
            "/dags/canary/runs/scheduled__1/tasks/extract/mapped/0/task_instances",
            "/dags/canary/runs/scheduled__1/tasks/extract/mapped/0/asset_events",
            "/dags/canary/runs/scheduled__1/tasks/extract/mapped/0/required_actions",
            "/dags/canary/runs/scheduled__1/tasks/extract/mapped/0/plugin/no-such-plugin",
            "/dags/canary/runs/scheduled__1/tasks/extract/mapped/0/plugin/no-such-plugin/deep",
            "/dags/canary/runs/scheduled__1/tasks/extract/plugin/no-such-plugin",
            "/dags/canary/runs/scheduled__1/tasks/extract/xcom",
            "/dags/canary/runs/scheduled__1/tasks/extract/task-state-store",
            "/dags/canary/runs/scheduled__1/tasks/extract/rendered_templates",
            "/dags/canary/runs/scheduled__1/tasks/extract/asset_events",
            "/dags/canary/runs/scheduled__1/tasks/extract/required_actions",
            "/dags/canary/runs/scheduled__1/tasks/extract/task_instances",
            "/dags/canary/runs/scheduled__1/tasks/extract/events",
            "/dags/canary/runs/scheduled__1/tasks/extract/code",
        ] {
            let (status, content_type, body) = get(path).await;
            assert_eq!(status, StatusCode::OK, "{path}");
            assert!(
                content_type.starts_with("text/html"),
                "{path}: {content_type}"
            );
            assert!(
                body.contains(r#"data-testid="main-panel""#),
                "{path}: {body}"
            );
            let base = if path.ends_with("/mapped") {
                path.to_string()
            } else if let Some(base) = path.strip_suffix("/details") {
                base.to_string()
            } else if let Some((prefix, rest)) = path.split_once("/mapped/") {
                let index = rest.split('/').next().unwrap_or_default();
                format!("{prefix}/mapped/{index}")
            } else if let Some((prefix, _)) = path.split_once("/plugin/") {
                prefix.to_string()
            } else {
                "/dags/canary/runs/scheduled__1/tasks/extract".to_string()
            };
            let details_href = format!(r#"href="{base}/details""#);
            assert!(
                body.contains(&details_href),
                "{path} tab strip: {body}"
            );
            assert!(
                body.contains(r#"data-testid="details-panel""#),
                "{path} tabs: {body}"
            );
            // Without a token every data server function answers 401; the shell still renders.
            assert!(body.contains("401"), "{path}: {body}");
        }
    }

    /// A nested mapped plugin path mounts the shared plugin host inside the mapped shell.
    #[tokio::test]
    async fn a_nested_mapped_plugin_path_renders_inside_the_mapped_shell() {
        let path =
            "/dags/canary/runs/scheduled__1/tasks/extract/mapped/0/plugin/no-such-plugin/deep";
        let (status, content_type, body) = get(path).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert!(content_type.starts_with("text/html"), "{path}: {content_type}");
        assert!(
            body.contains(r#"data-testid="details-panel""#),
            "{path}: {body}"
        );
        assert!(
            body.contains(r#"href="/dags/canary/runs/scheduled__1/tasks/extract/mapped/0/details""#),
            "{path}: {body}"
        );
        assert!(
            body.contains("airflow-plugin-progress"),
            "{path}: {body}"
        );
    }

    #[tokio::test]
    async fn the_details_route_reaches_its_server_functions() {
        // A path-parameter server function must reach the handler (401 without a token), never
        // fail path extraction: the front door's `is_server_fn` matcher and the macro's extractor
        // have to agree on the route shape.
        for uri in [
            "/ui/api/task_instance/canary/scheduled__1/extract?map_index=-1&region=",
            "/ui/api/task_instance/canary/scheduled__1/extract/tries?map_index=-1&region=",
            "/ui/api/task_instance/canary/scheduled__1/extract/try/1?map_index=-1&region=",
            "/ui/api/task_instance/canary/scheduled__1/extract/dependencies?map_index=-1&region=",
            "/ui/api/task_instance/canary/scheduled__1/extract/links?try_number=1&map_index=-1&region=",
            "/ui/api/task_instance/canary/scheduled__1/extract/logs/1?map_index=-1&region=",
            "/ui/api/task_instance/canary/scheduled__1/extract/xcom_entries?query=limit%3D50",
            "/ui/api/task_instance/canary/scheduled__1/extract/xcom_entry?key=return_value&map_index=-1",
            "/ui/api/task_instance/canary/scheduled__1/extract/state_store?query=limit%3D50",
            "/ui/api/task_instance/canary/scheduled__1/extract/hitl_try?map_index=-1&try_number=1&query=",
            "/ui/api/task_instance/canary/scheduled__1/extract/hitl?query=map_index%3D0",
            "/ui/api/task_instance/canary/scheduled__1/extract/asset_events?query=limit%3D50",
        ] {
            let response = router()
                .oneshot(
                    Request::builder()
                        .uri(uri)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .expect("server function");
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{uri}");
            let bytes = dioxus::server::axum::body::to_bytes(response.into_body(), 1 << 20)
                .await
                .expect("body");
            let body = String::from_utf8_lossy(&bytes);
            assert!(!body.contains("Wrong number of path arguments"), "{uri}: {body}");
            assert!(!body.contains("cannot deserialize primitive"), "{uri}: {body}");
        }
    }

    #[test]
    fn the_task_instance_reads_are_registered() {
        for path in [
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/tries",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/try/{try_number}",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/dependencies",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/links",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/logs/{try_number}",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/xcom_entries",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/xcom_entry",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/state_store",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/hitl_try",
            "/ui/api/task_instance/{dag_id}/{run_id}/{task_id}/asset_events",
        ] {
            assert!(crate::server::is_server_fn(&Method::GET, path), "{path}");
        }
    }
}

#[cfg(all(test, feature = "server"))]
mod plugin_context_tests {
    use super::*;
    use crate::data::QueryClient;
    use crate::data::detail::DagDetails;
    use crate::plugins::catalog::PluginCatalog;
    use crate::plugins::types::{AppliesTo, ExternalView, ExternalViewDestination, PluginResponse};
    use crate::shell::{Bootstrap, model::ShellData};
    use dioxus::server::axum;
    use dioxus::server::axum::body::Body;
    use dioxus::server::axum::http::{Request, StatusCode};
    use dioxus::server::{DioxusRouterExt, ServeConfig};
    use serde_json::json;
    use tower::ServiceExt;

    const DAG_ID: &str = "ui_parity_mapped";
    const RUN_ID: &str = "scheduled__2026-01-15T07:00:00+00:00";
    const TASK_ID: &str = "mapped_task";
    const MAP_INDEX: i64 = 1;
    const TAB_ROUTE: &str = "fixture-task-instance-tab";

    fn dag(tags: &[&str]) -> DagDetails {
        let mut extra = serde_json::Map::new();
        extra.insert(
            "tags".into(),
            json!(tags
                .iter()
                .map(|name| json!({"name": name}))
                .collect::<Vec<_>>()),
        );
        DagDetails {
            dag_id: DAG_ID.into(),
            dag_display_name: "Mapped".into(),
            is_paused: false,
            scheduling_state: "paused".into(),
            is_stale: false,
            timetable_summary: None,
            timetable_partitioned: false,
            allowed_run_types: None,
            is_backfillable: true,
            start_date: None,
            end_date: None,
            params: json!({}),
            extra,
        }
    }

    fn plugin() -> Vec<PluginResponse> {
        let mut applies_to = AppliesTo::new();
        applies_to.insert("dag.tags.name".into(), vec!["fixture".into()]);
        vec![PluginResponse {
            name: "fixture".into(),
            external_views: vec![ExternalView {
                name: "Fixture Task Instance Tab".into(),
                url_route: Some(TAB_ROUTE.into()),
                href: "/plugin-fixture/embed".into(),
                destination: Some(ExternalViewDestination::TaskInstance),
                applies_to: Some(applies_to),
                ..Default::default()
            }],
            ..Default::default()
        }]
    }

    #[component]
    fn MappedProbe(dag: DagDetails, plugins: Vec<PluginResponse>) -> Element {
        let client = use_context_provider(QueryClient::new);
        let _ = crate::shell::provide_shell_with(Bootstrap::default(), ShellData::default());
        let catalog = use_signal(|| plugins);
        use_context_provider(|| PluginCatalog(catalog));
        client.seed(&crate::data::detail::dag_details_key(&dag.dag_id), dag);
        rsx! {
            Router::<Route> {}
        }
    }

    async fn render_mapped(tags: &[&str], query: &str) -> String {
        let dag = dag(tags);
        let plugins = plugin();
        let app = move || {
            rsx! {
                MappedProbe { dag: dag.clone(), plugins: plugins.clone() }
            }
        };
        let path = format!(
            "/dags/{DAG_ID}/runs/{RUN_ID}/tasks/{TASK_ID}/mapped/{MAP_INDEX}/plugin/no-such-plugin{query}"
        );
        let response = axum::Router::new()
            .serve_api_application(ServeConfig::new(), app)
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .expect("render");
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 2 << 20)
            .await
            .expect("body");
        String::from_utf8_lossy(&bytes).into_owned()
    }

    /// The mapped page keeps its `/mapped/:index` tab base and evaluates a `dag.tags.name`
    /// criterion against the Dag record the shell already fetches.
    #[tokio::test]
    async fn the_dag_tag_criterion_gates_the_mapped_plugin_tab() {
        let href = format!(
            r#"href="/dags/{DAG_ID}/runs/{RUN_ID}/tasks/{TASK_ID}/mapped/{MAP_INDEX}/plugin/{TAB_ROUTE}""#
        );
        let other = render_mapped(&["sales"], "").await;
        assert!(other.contains(r#"data-testid="details-panel""#), "{other}");
        assert!(!other.contains(&href), "{other}");
        let matching = render_mapped(&["fixture"], "").await;
        assert!(matching.contains(&href), "{matching}");
    }

    #[tokio::test]
    async fn the_mapped_plugin_tab_keeps_the_region_coordinates() {
        let body = render_mapped(&["fixture"], "?region_id=g&region_index=1&try_number=2").await;
        let tab = format!("/mapped/{MAP_INDEX}/plugin/{TAB_ROUTE}?region_id=g");
        let (_, rest) = body.split_once(&tab).unwrap_or_else(|| panic!("{body}"));
        let search = rest.split('"').next().unwrap_or_default();
        assert!(search.ends_with("region_index=1"), "{search}");
    }
}
