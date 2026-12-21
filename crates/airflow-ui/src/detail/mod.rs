//! FND-09 `detail-shell`: the shared shell of every Dag, run and task-instance detail route.
//!
//! Ports `airflow-core/src/airflow/ui/src/layouts/Details/DetailsLayout.tsx` (Apache Airflow
//! 3.4.0) and the components it mounts: the header status chip, breadcrumb and switchers, the
//! pause/drain switch, the trigger dialog, the split panel, the tab strip, the grid/graph/gantt
//! switch and the plugin tabs.
//!
//! No route is owned in this unit. Wave 2 route units mount [`DetailsLayout`] with their route
//! coordinates and tab list; [`DetailLayoutView`] is the data-free half used by the SSR tests and
//! the gallery. The module is deliberately route-agnostic: it reads `dag_id`/`run_id`/task
//! coordinates as props, and writes only the URL keys the reference layout owns.
//!
//! Data comes from the `/ui/api/detail/*` server functions, which call `airflow-api-core` in
//! process (ADR-118). Grid and graph data come from the FND-10/FND-11 server functions and
//! widgets. The grid loads after hydration (ADR-119); the shell itself is SSR + hydration.
//!
//! Named stand-ins:
//! - Gantt: the FND-12 widget is mounted; its `/ui/gantt` BFF endpoint is still missing, so bars
//!   use each task's Grid summary span and per-try split segments wait for that endpoint.
//! - Breadcrumb map-index options: the shared shell loads the mapped-instance list for the
//!   per-index route and for the aggregate `/mapped` route (RT-19), so the last level can switch
//!   between the task's indexes.
//! - Split size persistence: the reference stores each layout in localStorage; this unit keeps it
//!   in the signal (the storage owner is FND-19), while the default sizes and clamps match.

pub mod breadcrumb;
pub mod layout;
pub mod model;
pub mod panel;
pub mod pause;
pub mod query;
pub mod split;
pub mod tabs;
pub mod trigger;

use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{ApiError, FilterBarLabels};
use dioxus::prelude::*;
use serde_json::json;

use crate::data::config::use_config;
use crate::data::detail::{self, DagDetails, DagRunSummary, TaskInstanceSummary, TaskSummary};
use crate::data::error::QueryError;
use crate::data::hooks::{MutationOptions, QueryOptions, use_mutation, use_query};
use crate::plugins::applies_to::AppliesToContext;
use crate::plugins::catalog::PluginCatalog;
use crate::plugins::tabs::plugin_tabs;
use crate::shell::ColorMode;
use crate::shell::use_shell;

use self::breadcrumb::{BreadcrumbLabels, SwitchOption};
use self::layout::{DetailLayoutView, LayoutLabels};
use self::model::{CrumbInput, DagView, DetailDag, DetailRun, NavTab};
use self::panel::{DetailMainPanel, PanelLabels};
use self::pause::PauseLabels;
use self::query::{DetailFilters, current_query, read_offset, replace_url, write_offset};
use self::trigger::TriggerLabels;
use airflow_ui_widgets::grid::VersionIndicatorMode;

/// The shell stylesheet; the app renders it once per detail page.
pub const DETAIL_CSS: &str = include_str!("detail.css");

/// `true` only in the wasm build. The switcher lists load after hydration, like the reference's
/// breadcrumb queries; the Dag/run/task header still renders on the server.
const CLIENT: bool = cfg!(all(feature = "web", target_arch = "wasm32"));

/// The data-backed shell. A Wave 2 route passes its coordinates and tab list; the shell loads the
/// Dag, the selected run, the task and the task instance, and renders the panel.
#[component]
pub fn DetailsLayout(
    dag_id: String,
    #[props(default)] run_id: Option<String>,
    #[props(default)] group_id: Option<String>,
    #[props(default)] task_id: Option<String>,
    #[props(default = "-1".to_string())] map_index: String,
    #[props(default)] is_mapped_route: bool,
    #[props(default)] iteration: Option<String>,
    tabs: Vec<NavTab>,
    #[props(default)] plugin_destination: String,
    /// Overrides the entity prefix plugin tab links are built under when the route shape is not
    /// the `plugin_prefix` family (the task and mapped task-instance shells).
    #[props(default)]
    plugin_base: Option<String>,
    /// The query string plugin tab links keep (the region coordinates of a task instance).
    #[props(default)]
    plugin_search: String,
    #[props(default)] plugin_context: AppliesToContext,
    #[props(default)] header: Option<Element>,
    #[props(default)] current_path: Option<String>,
    children: Element,
) -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let require_confirmation = config
        .data
        .as_ref()
        .is_some_and(|config| config.require_confirmation_dag_change);
    let route_path = use_route::<crate::Route>().to_string();
    let path = current_path.unwrap_or(route_path);
    let url_query = current_query();
    let current_search = url_query.to_query_string();
    let region = region_query(&url_query);
    let current_region_id = url_query.get_raw("region_id").map(str::to_string);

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
    let dag_data: Option<DagDetails> = dag_query.data.clone();

    let active = dag_data
        .as_ref()
        .is_some_and(|dag| dag.scheduling_state == "active");
    let unfinished_query = use_query(
        detail::dag_run_list_key(&dag_id, "limit=1&state=queued&state=running"),
        {
            let dag_id = dag_id.clone();
            move || {
                let dag_id = dag_id.clone();
                async move {
                    detail::dag_runs(dag_id, Some("limit=1&state=queued&state=running".into()))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: active,
            ..QueryOptions::default()
        },
    )?;
    let unfinished = unfinished_query.data.as_ref();
    let has_unfinished = unfinished.map(|runs| runs.total_entries > 0);

    let run_query = use_query(
        detail::dag_run_key(&dag_id, run_id.as_deref().unwrap_or_default()),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone().unwrap_or_default();
                async move {
                    detail::dag_run(dag_id, run_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: run_id.is_some(),
            ..QueryOptions::default()
        },
    )?;
    let run_data: Option<DagRunSummary> = run_query.data.clone();

    let task_query = use_query(
        detail::task_key(&dag_id, task_id.as_deref().unwrap_or_default()),
        {
            let dag_id = dag_id.clone();
            let task_id = task_id.clone();
            move || {
                let dag_id = dag_id.clone();
                let task_id = task_id.clone().unwrap_or_default();
                async move {
                    detail::task(dag_id, task_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: task_id.is_some(),
            ..QueryOptions::default()
        },
    )?;
    let task_data: Option<TaskSummary> = task_query.data.clone();

    let parsed_map_index = map_index.parse::<i64>().unwrap_or(-1);
    let task_instance_query = use_query(
        detail::task_instance_key(
            &dag_id,
            run_id.as_deref().unwrap_or_default(),
            task_id.as_deref().unwrap_or_default(),
            parsed_map_index,
            &region,
        ),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let task_id = task_id.clone();
            let region = region.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone().unwrap_or_default();
                let task_id = task_id.clone().unwrap_or_default();
                let region = region.clone();
                async move {
                    detail::task_instance(dag_id, run_id, task_id, parsed_map_index, region)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            // The aggregate `/mapped` route has no single instance at index -1; React's
            // breadcrumb skips the read when the task is expanded.
            enabled: run_id.is_some()
                && task_id.is_some()
                && !(is_mapped_route && map_index == "-1"),
            ..QueryOptions::default()
        },
    )?;
    let task_instance_data: Option<TaskInstanceSummary> = task_instance_query.data.clone();

    // `MapIndexSwitcherButton`: the task's expansion rows for the breadcrumb's map-index level.
    let map_query = "limit=100&order_by=map_index";
    let mapped_instances_query = use_query(
        detail::mapped_instances_key(
            &dag_id,
            run_id.as_deref().unwrap_or_default(),
            task_id.as_deref().unwrap_or_default(),
            map_query,
        ),
        {
            let dag_id = dag_id.clone();
            let run_id = run_id.clone();
            let task_id = task_id.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone().unwrap_or_default();
                let task_id = task_id.clone().unwrap_or_default();
                async move {
                    detail::mapped_instances(dag_id, run_id, task_id, map_query.to_string())
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            // The aggregate `/mapped` route carries no index but still names the map level, and
            // its crumb switches between the task's indexes like the per-index route.
            enabled: run_id.is_some()
                && task_id.is_some()
                && (map_index != "-1" || is_mapped_route),
            ..QueryOptions::default()
        },
    )?;
    let map_options = mapped_instances_query
        .data
        .as_ref()
        .map(|collection| {
            map_index_options(
                &dag_id,
                run_id.as_deref().unwrap_or_default(),
                task_id.as_deref().unwrap_or_default(),
                &collection.task_instances,
                current_region_id.as_deref(),
                &current_search,
            )
        })
        .unwrap_or_default();

    let dags_query = use_query(
        detail::dag_list_key("limit=50&dag_runs_limit=1"),
        || async {
            detail::dags(Some("limit=50&dag_runs_limit=1".into()))
                .await
                .map_err(QueryError::from_server_fn)
        },
        QueryOptions {
            enabled: CLIENT,
            ..QueryOptions::default()
        },
    )?;
    let runs_query = use_query(
        detail::dag_run_list_key(&dag_id, "limit=50&order_by=-run_after"),
        {
            let dag_id = dag_id.clone();
            move || {
                let dag_id = dag_id.clone();
                async move {
                    detail::dag_runs(dag_id, Some("limit=50&order_by=-run_after".into()))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: CLIENT,
            ..QueryOptions::default()
        },
    )?;

    let initial_query = use_hook(current_query);
    let initial_filters = DetailFilters::read(&initial_query);
    let mut filters = use_signal(|| initial_filters.clone());
    let mut offset = use_signal(|| read_offset(&initial_query));
    let mut raw = use_signal(|| initial_query);
    let mut view = use_signal(|| DagView::Grid);
    let mut limit = use_signal(|| 10usize);
    let mut version = use_signal(|| VersionIndicatorMode::All);
    let mut open_groups = use_signal(Vec::<String>::new);
    let mut all_dependencies = use_signal(|| false);
    let mut direction = use_signal(|| airflow_ui_widgets::graph::Direction::Right);
    let mut pause_error = use_signal(|| None::<String>);

    use_effect(use_reactive((&dag_id,), move |(dag_id,)| {
        let mut direction = direction;
        direction.set(crate::data::graph::stored_direction(&dag_id));
    }));

    let write_filters = use_callback({
        let path = path.clone();
        move |next: DetailFilters| {
            let mut params = raw.peek().clone();
            next.write(&mut params);
            write_offset(&mut params, 0);
            raw.set(params.clone());
            filters.set(next);
            offset.set(0);
            replace_url(&path, &params);
        }
    });
    let write_offset_callback = use_callback({
        let path = path.clone();
        move |next: usize| {
            let mut params = raw.peek().clone();
            write_offset(&mut params, next);
            raw.set(params.clone());
            offset.set(next);
            replace_url(&path, &params);
        }
    });
    let jump_latest = use_callback(move |()| {
        let mut next = filters();
        next.run_after_gte = None;
        next.run_after_lte = None;
        write_filters.call(next);
    });

    let pause = use_mutation(
        {
            let dag_id = dag_id.clone();
            move |state: String| {
                let dag_id = dag_id.clone();
                async move {
                    detail::patch_dag(dag_id, json!({ "scheduling_state": state }))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        MutationOptions {
            invalidate: vec![
                detail::DAG_DETAILS,
                detail::DAG,
                detail::DAG_LIST,
                detail::DAG_RUN_LIST,
                detail::GRID_RUNS,
            ],
            on_success: Some(EventHandler::new(move |_: DagDetails| {
                pause_error.set(None);
            })),
            on_error: Some(EventHandler::new(move |error: QueryError| {
                pause_error.set(Some(error.message));
            })),
        },
    );

    let navigator = use_navigator();
    let navigate = use_callback(move |target: String| {
        navigator.push(target);
    });
    let on_triggered = use_callback({
        let dag_id = dag_id.clone();
        move |triggered_run: String| {
            let mut params = raw.peek().clone();
            params.remove(airflow_ui_api::QueryKey::RunAfterGte);
            params.remove(airflow_ui_api::QueryKey::RunAfterLte);
            let query = params.to_query_string();
            let target = if query.is_empty() {
                format!("/dags/{dag_id}/runs/{triggered_run}")
            } else {
                format!("/dags/{dag_id}/runs/{triggered_run}?{query}")
            };
            navigator.push(target);
        }
    });

    if run_id.is_none() && view() == DagView::Gantt {
        view.set(DagView::Grid);
    }

    let dag = dag_data.clone().map_or_else(
        || DetailDag {
            dag_id: dag_id.clone(),
            dag_display_name: dag_id.clone(),
            ..DetailDag::default()
        },
        |dag| DetailDag {
            dag_id: dag.dag_id,
            dag_display_name: dag.dag_display_name,
            is_paused: dag.is_paused,
            scheduling_state: dag.scheduling_state,
            is_stale: dag.is_stale,
            allowed_run_types: dag.allowed_run_types,
            timetable_summary: dag.timetable_summary,
            timetable_partitioned: dag.timetable_partitioned,
            is_backfillable: dag.is_backfillable,
            max_active_runs: dag
                .extra
                .get("max_active_runs")
                .and_then(serde_json::Value::as_i64)
                .map(|value| value as i32),
            start_date: dag.start_date,
            end_date: dag.end_date,
            params: dag.params,
            has_unfinished_runs: has_unfinished,
        },
    );
    let run = run_data.as_ref().map(|run| DetailRun {
        run_id: run.dag_run_id.clone(),
        state: run.state.clone(),
        conf: run.conf.clone(),
    });

    let is_mapped = task_data.as_ref().is_some_and(|task| task.is_mapped)
        || map_index != "-1"
        || is_mapped_route;
    let crumb_input = CrumbInput {
        dag_id: dag_id.clone(),
        dag_display_name: dag.dag_display_name.clone(),
        run_id: run_id.clone(),
        run_state: run.as_ref().and_then(|run| run.state.clone()),
        group_id: group_id.clone(),
        group_state: None,
        task_id: task_id.clone(),
        task_display_name: task_data
            .as_ref()
            .and_then(|task| task.task_display_name.clone()),
        task_state: task_instance_data.as_ref().and_then(|ti| ti.state.clone()),
        is_mapped,
        map_index: map_index.clone(),
        map_display: task_instance_data
            .as_ref()
            .and_then(|ti| ti.rendered_map_index.clone()),
        map_state: task_instance_data.as_ref().and_then(|ti| ti.state.clone()),
        iteration: iteration.clone().map(|value| (value, None)),
    };

    let labels = layout_labels(&shell, &dag.dag_display_name, has_unfinished);

    let dag_options = dags_query
        .data
        .as_ref()
        .map(|collection| {
            collection
                .dags
                .iter()
                .map(|dag| SwitchOption {
                    label: dag.dag_display_name.clone(),
                    state: dag.latest_dag_runs.first().map(|run| run.state.clone()),
                    href: format!("/dags/{}", dag.dag_id),
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let run_options = runs_query
        .data
        .as_ref()
        .map(|collection| {
            collection
                .dag_runs
                .iter()
                .map(|run| SwitchOption {
                    label: run.dag_run_id.clone(),
                    state: run.state.clone(),
                    href: format!("/dags/{dag_id}/runs/{}", run.dag_run_id),
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    let prefix = plugin_base
        .unwrap_or_else(|| plugin_prefix(&dag_id, run_id.as_deref(), task_id.as_deref()));
    let dark = shell.color_mode() == ColorMode::Dark;
    let mut tabs = tabs;
    if !plugin_destination.is_empty() {
        let plugins = try_consume_context::<PluginCatalog>()
            .map(|catalog| catalog.plugins())
            .unwrap_or_default();
        let mut context = plugin_context;
        context.is_loading = context.is_loading
            || dag_query.is_loading()
            || run_query.is_loading()
            || task_query.is_loading()
            || task_instance_query.is_loading();
        if context.dag.is_none() {
            context.dag = dag_data
                .as_ref()
                .and_then(|dag| serde_json::to_value(dag).ok());
        }
        if context.dag_run.is_none() {
            context.dag_run = run_data
                .as_ref()
                .and_then(|run| serde_json::to_value(run).ok());
        }
        if context.task.is_none() {
            context.task = task_data
                .as_ref()
                .and_then(|task| serde_json::to_value(task).ok());
        }
        if context.task_instance.is_none() {
            context.task_instance = task_instance_data
                .as_ref()
                .and_then(|instance| serde_json::to_value(instance).ok());
        }
        for tab in plugin_tabs(&plugins, &plugin_destination, &context, dark) {
            let icon = if dark {
                tab.icon_dark_mode.clone().or_else(|| tab.icon.clone())
            } else {
                tab.icon.clone()
            };
            let name = tab.name.clone();
            let show_icon_with_label = tab.show_icon_with_label;
            let mut href = tab.href(&prefix, "/");
            if !plugin_search.is_empty() {
                href = format!("{href}?{plugin_search}");
            }
            tabs.push(
                NavTab::new(name, href)
                    .with_icon(icon)
                    .with_show_icon_with_label(show_icon_with_label),
            );
        }
    }

    let page_error = dag_query.error.as_ref().map(query_error).or_else(|| {
        pause_error().map(|message| ApiError {
            status: 0,
            message,
            detail: None,
        })
    });
    let select_dag_id = dag_id.clone();
    let graph_dag_id = dag_id.clone();
    let direction_dag_id = dag_id.clone();
    let graph_run_id = run_id.clone();
    let panel = rsx! {
        DetailMainPanel {
            dag_id: dag_id.clone(),
            run_id: run_id.clone(),
            group_id: group_id.clone(),
            task_id: task_id.clone(),
            map_index: map_index.clone(),
            view: view(),
            limit: limit(),
            offset: offset(),
            filters: filters(),
            search_params: raw().to_query_string(),
            version: version(),
            open_group_ids: open_groups(),
            all_dependencies: all_dependencies(),
            direction: direction(),
            language: shell.language(),
            timezone: shell.timezone(),
            labels: panel_labels(&shell, &dag.dag_display_name),
            filter_labels: filter_bar_labels(&shell),
            run_state_options: run_state_options(&shell),
            run_type_options: run_type_options(&shell),
            route_path: path.clone(),
            on_view_change: move |next| view.set(next),
            on_limit_change: move |next| limit.set(next),
            on_offset_change: move |next| write_offset_callback.call(next),
            on_jump_latest: move |_| jump_latest.call(()),
            on_filters_change: move |next| write_filters.call(next),
            on_version_change: move |next| version.set(next),
            on_open_groups_change: move |next| open_groups.set(next),
            on_all_dependencies_change: move |next| all_dependencies.set(next),
            on_direction_change: move |next| {
                direction.set(next);
                crate::data::graph::persist_direction(&direction_dag_id, next);
            },
            on_select: move |selection| match selection {
                airflow_ui_widgets::grid::GridSelection::Run { run_id } => {
                    navigate.call(format!("/dags/{select_dag_id}/runs/{run_id}"));
                }
                airflow_ui_widgets::grid::GridSelection::Task { task_id, is_group } => {
                    let group = if is_group { "group/" } else { "" };
                    navigate.call(format!("/dags/{select_dag_id}/tasks/{group}{task_id}"));
                }
                airflow_ui_widgets::grid::GridSelection::TaskInstance {
                    run_id,
                    task_id,
                    is_group,
                    is_mapped,
                    latest_region_index,
                    ..
                } => {
                    let group = if is_group { "group/" } else { "" };
                    let mut target = format!("/dags/{select_dag_id}/runs/{run_id}/tasks/{group}{task_id}");
                    if is_mapped && !is_group {
                        target.push_str("/mapped");
                        if let Some(index) = latest_region_index {
                            target.push('/');
                            target.push_str(&index.to_string());
                        }
                    }
                    navigate.call(target);
                }
            },
            on_navigate: move |target| navigate.call(target),
            on_graph_select: move |(node_id, is_group)| {
                let target = if is_group {
                    format!("/dags/{graph_dag_id}/tasks/group/{node_id}")
                } else if let Some(run_id) = graph_run_id.clone() {
                    format!("/dags/{graph_dag_id}/runs/{run_id}/tasks/{node_id}")
                } else {
                    format!("/dags/{graph_dag_id}/tasks/{node_id}")
                };
                navigate.call(target);
            },
        }
    };

    rsx! {
        style { dangerous_inner_html: DETAIL_CSS }
        DetailLayoutView {
            dag,
            run,
            breadcrumb: crumb_input,
            tabs,
            current_path: path,
            current_search,
            view: view(),
            loading: dag_query.is_loading() || unfinished_query.is_loading(),
            pause_pending: pause.is_pending(),
            error: page_error,
            labels,
            dag_options,
            run_options,
            map_options,
            require_confirmation,
            rtl: shell.direction() == airflow_ui_i18n::Direction::Rtl,
            timezone: shell.timezone(),
            show_actions: dag_data.is_some(),
            header,
            panel: Some(panel),
            on_pause_change: move |state| pause.mutate().call(state),
            on_triggered: move |run_id| on_triggered.call(run_id),
            on_navigate: move |target| navigate.call(target),
            {children}
        }
    }
}

/// The region coordinates the URL carries, as a query string (`useTaskInstanceCoordinates`).
fn region_query(params: &airflow_ui_api::QueryParams) -> String {
    let mut region = airflow_ui_api::QueryParams::default();
    for key in ["region_id", "region_index"] {
        if let Some(value) = params.get_raw(key) {
            region.set_raw(key, value.to_string());
        }
    }
    region.to_query_string()
}

/// `buildMapIndexOptions` (`searchOptions.ts:78-100`): one option per index, preferring the row
/// in the pass the URL is looking at, and each option links with its own region coordinates.
fn map_index_options(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    instances: &[airflow_ui_api::dto::runs::TaskInstanceResponse],
    current_region_id: Option<&str>,
    current_search: &str,
) -> Vec<SwitchOption> {
    let mut per_index: Vec<(i64, &airflow_ui_api::dto::runs::TaskInstanceResponse)> = Vec::new();
    for instance in instances {
        let index = i64::from(instance.map_index);
        let in_current_region = instance.region_id.as_deref() == current_region_id;
        if let Some((_, kept)) = per_index
            .iter_mut()
            .find(|(kept_index, _)| *kept_index == index)
        {
            let kept_in_current_region = kept.region_id.as_deref() == current_region_id;
            if !kept_in_current_region && in_current_region {
                *kept = instance;
            }
        } else {
            per_index.push((index, instance));
        }
    }
    per_index
        .into_iter()
        .map(|(_, instance)| {
            let mut href = format!(
                "/dags/{dag_id}/runs/{run_id}/tasks/{task_id}/mapped/{}",
                instance.map_index
            );
            if let (Some(region_id), Some(region_index)) =
                (&instance.region_id, instance.region_index)
            {
                let mut region = airflow_ui_api::QueryParams::default();
                region.set_raw("region_id", region_id.clone());
                region.set_raw("region_index", region_index.to_string());
                href.push('?');
                href.push_str(&region.to_query_string());
            }
            let href = if current_search.is_empty() {
                href
            } else {
                airflow_ui_api::merge_persistent_search_href(&href, current_search)
            };
            SwitchOption {
                label: instance
                    .rendered_map_index
                    .clone()
                    .unwrap_or_else(|| instance.map_index.to_string()),
                state: instance.state.clone(),
                href,
            }
        })
        .collect()
}

fn query_error(error: &QueryError) -> ApiError {
    ApiError {
        status: error.status.unwrap_or(0),
        message: error.message.clone(),
        detail: None,
    }
}

fn plugin_prefix(dag_id: &str, run_id: Option<&str>, task_id: Option<&str>) -> String {
    match (run_id, task_id) {
        (Some(run), Some(task)) => format!("/dags/{dag_id}/runs/{run}/tasks/{task}"),
        (Some(run), None) => format!("/dags/{dag_id}/runs/{run}"),
        _ => format!("/dags/{dag_id}"),
    }
}

fn layout_labels(
    shell: &crate::shell::ShellContext,
    dag_name: &str,
    unfinished: Option<bool>,
) -> LayoutLabels {
    let breadcrumb = BreadcrumbLabels {
        crumb: self::model::CrumbLabels {
            dag: shell.t("common", "dag_one"),
            dag_run: shell.t("common", "dagRun_one"),
            task_group: shell.t("common", "taskGroup_one"),
            task_instance: shell.t("common", "taskInstance_one"),
            task_instances: shell.t("common", "taskInstance_other"),
            task: shell.t("common", "task_one"),
            map_index: shell.t("common", "mapIndex"),
            all_runs: shell.t("dag", "allRuns"),
            all_map_indexes: shell.t("dag", "allMapIndexes"),
            iteration: shell.t("common", "filters.iteration"),
            all_iterations: shell.t("common", "filters.allIterations"),
        },
        row: shell.t("common", "breadcrumb"),
        switch_dag: shell.t("common", "switchDag"),
        switch_run: shell.t("common", "switchDagRun"),
        switch_map_index: shell.t("common", "switchMapIndex"),
        search_dags: shell.t("dags", "search.dags"),
        search_runs: shell.t("dags", "search.dagRuns"),
        search_map_indexes: shell.t("dags", "search.mapIndexes"),
        no_results: shell.t("common", "table.noResultsFound"),
        all_map_indexes: shell.t("dag", "allMapIndexes"),
    };
    let pause = PauseLabels {
        pause: shell.t("common", "pause"),
        unpause: shell.t("common", "unpause"),
        draining_tooltip: shell.t_args(
            "dags",
            "draining.tooltip",
            &TranslateArgs::new().var("dagDisplayName", dag_name),
        ),
        drain: shell.t("dags", "schedulingActions.drain"),
        pause_now: shell.t("dags", "schedulingActions.pauseNow"),
        drain_prompt: shell.t("dags", "schedulingActions.drainPrompt"),
        confirm: shell.t("common", "modal.confirm"),
        cancel: shell.t("common", "modal.cancel"),
    };
    let trigger = TriggerLabels {
        title: shell.t("components", "triggerDag.title"),
        button: shell.t("components", "triggerDag.button"),
        logical_date: shell.t("common", "logicalDate"),
        run_id: shell.t("common", "runId"),
        run_id_help: shell.t("components", "triggerDag.runIdHelp"),
        note: shell.t("common", "note.dagRun"),
        note_placeholder: shell.t("common", "note.placeholder"),
        conf: shell.t("common", "dagRun.conf"),
        data_interval: shell.t("components", "triggerDag.dataInterval"),
        data_interval_auto: shell.t("components", "triggerDag.dataIntervalAuto"),
        data_interval_manual: shell.t("components", "triggerDag.dataIntervalManual"),
        interval_start: shell.t("components", "triggerDag.intervalStart"),
        interval_end: shell.t("components", "triggerDag.intervalEnd"),
        partition_key: shell.t("common", "dagRun.partitionKey"),
        partition_key_help: shell.t("components", "triggerDag.partitionKeyHelp"),
        dag_start_end_both: shell.t("components", "triggerDag.dagStartEndDate.both"),
        dag_start_end_start: shell.t("components", "triggerDag.dagStartEndDate.start"),
        dag_start_end_end: shell.t("components", "triggerDag.dagStartEndDate.end"),
        no_task_will_run: shell.t("components", "triggerDag.dagStartEndDate.noTaskWillRun"),
        paused_title: shell.t("components", "pausedDag.title"),
        unpause: shell.t("components", "pausedDag.unpause"),
        unpause_description: shell.t("components", "pausedDag.unpauseDescription"),
        drain: shell.t("components", "pausedDag.drain"),
        drain_description: shell.t("components", "pausedDag.drainDescription"),
        keep_paused: shell.t("components", "pausedDag.keepPaused"),
        keep_paused_description: shell.t("components", "pausedDag.keepPausedDescription"),
        unfinished_runs: shell.t_args(
            "components",
            "pausedDag.unfinishedRunsWillRun",
            &TranslateArgs::new().count(f64::from(u8::from(unfinished.unwrap_or(false)))),
        ),
        trigger_options: shell.t("components", "triggerDag.triggerOptions"),
        trigger_again: shell.t("components", "triggerDag.triggerAgainWithConfig"),
        edit_config: shell.t("components", "triggerDag.editConfigAndTrigger"),
        manual_run_denied: shell.t("components", "triggerDag.manualRunDenied"),
        cancel: shell.t("common", "modal.cancel"),
        close: shell.t("components", "close"),
        invalid_conf: shell.t("components", "configForm.invalidJson"),
        invalid_date: shell.t("components", "dateRangeFilter.validation.invalidDateFormat"),
        invalid_interval: shell.t("components", "backfill.validation.startBeforeEnd"),
    };
    LayoutLabels {
        breadcrumb,
        pause,
        trigger,
        status_deactivated: shell.t("dag", "header.status.deactivated"),
        show_details_panel: shell.t("common", "showDetailsPanel"),
        collapse_details_panel: shell.t("common", "collapseDetailsPanel"),
    }
}

fn panel_labels(shell: &crate::shell::ShellContext, _dag_name: &str) -> PanelLabels {
    PanelLabels {
        show_grid: shell.t("dag", "panel.buttons.showGridShortcut"),
        show_gantt: shell.t("dag", "panel.buttons.showGantt"),
        show_graph: shell.t("dag", "panel.buttons.showGraphShortcut"),
        options: shell.t("dag", "panel.buttons.options"),
        number_of_runs: shell.t("dag", "panel.dagRuns.label"),
        expand_all: shell.t("dag", "taskGroups.expandAll"),
        collapse_all: shell.t("dag", "taskGroups.collapseAll"),
        version_indicator: shell.t("dag", "panel.showVersionIndicator.label"),
        version_options: vec![
            (
                "all".into(),
                shell.t("dag", "panel.showVersionIndicator.options.showAll"),
            ),
            (
                "bundle".into(),
                shell.t(
                    "dag",
                    "panel.showVersionIndicator.options.showBundleVersion",
                ),
            ),
            (
                "dag".into(),
                shell.t("dag", "panel.showVersionIndicator.options.showDagVersion"),
            ),
            (
                "none".into(),
                shell.t("dag", "panel.showVersionIndicator.options.hideAll"),
            ),
        ],
        all_dependencies: shell.t("dag", "panel.dependencies.allDagDependencies"),
        graph_direction: shell.t("dag", "panel.graphDirection.label"),
        direction_options: vec![
            (
                "RIGHT".into(),
                shell.t("components", "graph.directionRight"),
            ),
            ("LEFT".into(), shell.t("components", "graph.directionLeft")),
            ("UP".into(), shell.t("components", "graph.directionUp")),
            ("DOWN".into(), shell.t("components", "graph.directionDown")),
        ],
        task_filter: shell.t("dag", "panel.taskStreamFilter.label"),
        active_filter: shell.t("dag", "panel.taskStreamFilter.activeFilter"),
        click_task: shell.t("dag", "panel.taskStreamFilter.clickTask"),
        selected_task: shell.t("dag", "panel.taskStreamFilter.selectedTask"),
        direction: shell.t("dag", "panel.taskStreamFilter.direction"),
        upstream: shell.t("dag", "panel.taskStreamFilter.options.upstream"),
        downstream: shell.t("dag", "panel.taskStreamFilter.options.downstream"),
        both: shell.t("dag", "panel.taskStreamFilter.options.both"),
        depth: shell.t("dag", "panel.taskStreamFilter.depth"),
        mode: shell.t("dag", "panel.taskStreamFilter.mode"),
        static_mode: shell.t("dag", "panel.taskStreamFilter.modes.static"),
        traverse_mode: shell.t("dag", "panel.taskStreamFilter.modes.traverse"),
        clear_filter: shell.t("dag", "panel.taskStreamFilter.clearFilter"),
        no_graph_data: shell.t("common", "table.noResultsFound"),
        run_id_filter: shell.t("common", "runId"),
        state_filter: shell.t("common", "state"),
        run_type_filter: shell.t("common", "dagRun.runType"),
        triggering_user_filter: shell.t("common", "dagRun.triggeringUser"),
        run_after_filter: shell.t("common", "dagRun.runAfter"),
        start_date_filter: shell.t("common", "startDate"),
        end_date_filter: shell.t("common", "endDate"),
        close: shell.t("components", "close"),
    }
}

fn filter_bar_labels(shell: &crate::shell::ShellContext) -> FilterBarLabels {
    FilterBarLabels {
        add_filter: shell.t("common", "filters.addFilter"),
        reset: shell.t("common", "reset"),
        remove_filter: shell.t("common", "filters.removeFilter"),
        match_any: shell.t("common", "table.tagMode.any"),
        match_all: shell.t("common", "table.tagMode.all"),
        select_date_range: shell.t("common", "filters.selectDateRange"),
        from: shell.t("common", "filters.startTime"),
        to: shell.t("common", "filters.endTime"),
        date: shell.t("common", "filters.date"),
        time: shell.t("common", "filters.time"),
        start_time: shell.t("common", "filters.startTime"),
        end_time: shell.t("common", "filters.endTime"),
        no_results: shell.t("common", "table.noResultsFound"),
        no_tags: shell.t("common", "table.noResultsFound"),
    }
}

fn run_state_options(shell: &crate::shell::ShellContext) -> Vec<(String, String)> {
    ["queued", "running", "success", "failed"]
        .into_iter()
        .map(|state| {
            (
                state.to_string(),
                shell.t("common", &format!("states.{state}")),
            )
        })
        .collect()
}

/// `dagRunTypeOptions` (`constants/stateOptions.ts`): every run type the API accepts.
const RUN_TYPE_FILTER_OPTIONS: [&str; 6] = [
    "backfill",
    "manual",
    "scheduled",
    "operator_triggered",
    "asset_triggered",
    "asset_materialization",
];

fn run_type_options(shell: &crate::shell::ShellContext) -> Vec<(String, String)> {
    RUN_TYPE_FILTER_OPTIONS
        .into_iter()
        .map(|kind| {
            (
                kind.to_string(),
                shell.t("common", &format!("runTypes.{kind}")),
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_type_filter_options_cover_every_api_run_type() {
        assert_eq!(
            RUN_TYPE_FILTER_OPTIONS,
            [
                "backfill",
                "manual",
                "scheduled",
                "operator_triggered",
                "asset_triggered",
                "asset_materialization",
            ]
        );
        for run_type in airflow_ui_kit::RunType::ALL {
            assert!(RUN_TYPE_FILTER_OPTIONS.contains(&run_type.as_str()));
        }
    }

    #[test]
    fn the_plugin_prefix_follows_the_route_depth() {
        assert_eq!(plugin_prefix("etl", None, None), "/dags/etl");
        assert_eq!(
            plugin_prefix("etl", Some("run"), None),
            "/dags/etl/runs/run"
        );
        assert_eq!(
            plugin_prefix("etl", Some("run"), Some("task")),
            "/dags/etl/runs/run/tasks/task"
        );
    }

    #[test]
    fn map_index_options_dedupe_and_keep_the_selected_region() {
        use airflow_ui_api::dto::runs::TaskInstanceResponse;
        let inst =
            |map_index, region_id: Option<&str>, region_index: Option<i32>| TaskInstanceResponse {
                id: format!("{map_index}-{region_id:?}"),
                task_id: "t".into(),
                dag_id: "d".into(),
                dag_run_id: "r".into(),
                map_index,
                region_id: region_id.map(str::to_string),
                region_index,
                in_loop: false,
                loop_iteration: None,
                logical_date: None,
                run_after: None,
                start_date: None,
                end_date: None,
                duration: None,
                state: Some("success".into()),
                try_number: 1,
                max_tries: 0,
                task_display_name: "t".into(),
                dag_display_name: "d".into(),
                hostname: None,
                unixname: None,
                pool: "p".into(),
                pool_slots: 1,
                queue: None,
                priority_weight: None,
                operator: None,
                operator_name: None,
                queued_when: None,
                scheduled_when: None,
                pid: None,
                executor: None,
                executor_config: "{}".into(),
                note: None,
                rendered_map_index: None,
                rendered_fields: None,
                trigger: None,
                triggerer_job: None,
                dag_version: None,
                team_name: None,
                state_reason: None,
                retry_at: None,
            };
        let instances = vec![
            inst(0, Some("a"), Some(0)),
            inst(0, Some("b"), Some(0)),
            inst(1, None, None),
            inst(2, Some("b"), Some(2)),
        ];
        let options = map_index_options(
            "d",
            "r",
            "t",
            &instances,
            Some("b"),
            "state=failed&offset=2",
        );
        assert_eq!(options.len(), 3);
        assert_eq!(options[0].label, "0");
        assert_eq!(
            options[0].href,
            "/dags/d/runs/r/tasks/t/mapped/0?region_id=b&region_index=0&state=failed"
        );
        assert_eq!(
            options[1].href,
            "/dags/d/runs/r/tasks/t/mapped/1?state=failed"
        );
        assert_eq!(
            options[2].href,
            "/dags/d/runs/r/tasks/t/mapped/2?region_id=b&region_index=2&state=failed"
        );
        assert!(options.iter().all(|option| !option.href.contains("cursor")));
    }
}
