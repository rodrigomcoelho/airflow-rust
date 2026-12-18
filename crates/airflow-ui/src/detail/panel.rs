//! The left panel: view toggles, grid filters, the grid/graph widgets and the gantt slot.
//!
//! Ports `PanelButtons.tsx`, `GridFilters.tsx`, the grid half of `DetailsLayout.tsx:302-403` and
//! `Graph/Graph.tsx` from Apache Airflow 3.4.0. The widgets themselves are the FND-10/FND-11
//! crates; this module owns their data fetching, the view switch and the panel chrome.
//!
//! SSR timing follows ADR-119: the grid loads only in the wasm build (its first fetch is disabled
//! on the server). The graph structure is awaited by SSR when the graph is the initial view and
//! fetched by the client on a later switch; its task-instance states always load after hydration.
//! The gallery and the SSR tests build a static grid instead of going through the network.
//!
//! Gantt: the FND-12 timeline is mounted from the Grid structure and the per-task summary span;
//! the task summary has no per-try timestamps, so scheduled/queued and multiple-try segments are a
//! documented gap until the `/ui/gantt` endpoint lands.

use std::collections::BTreeMap;
use std::rc::Rc;

use airflow_ui_api::QueryKey;
use airflow_ui_api::dto::grid::{GridNode, GridRun, GridTISummaries};
use airflow_ui_kit::state::RunType;
use airflow_ui_kit::{
    DateRangeValue, FilterBar, FilterBarLabels, FilterConfig, FilterOption, FilterValue,
    FilterValues, RunTypeIcon, TaskState, Tooltip, TooltipSide,
};
use airflow_ui_widgets::gantt::{
    GANTT_CSS, GanttData, GanttDataItem, GanttGridSummary, GanttScroll, GanttTask, GanttTimeline,
    GanttTry,
};
use airflow_ui_widgets::graph::{
    Direction, GRAPH_CSS, GraphStructure, GraphView, LayoutOptions, NodeState, layout_cached,
};
use airflow_ui_widgets::grid::{
    GRID_CSS, Grid, GridNavigation, GridSelection, VersionIndicatorMode, compute_pagination_state,
    flatten_nodes,
};
use dioxus::prelude::*;

use crate::data::config::use_config;
use crate::data::detail;
use crate::data::error::QueryError;
use crate::data::grid;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::refresh::{AutoRefresh, RefetchInterval};
use crate::shell::use_shell;

use super::model::{DagView, effective_limit, width_based_config};
use super::query::DetailFilters;

/// `true` only in the wasm build; the grid's first paint is the shell, not its columns (ADR-119).
const CLIENT: bool = cfg!(all(feature = "web", target_arch = "wasm32"));

/// Every string the panel chrome shows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PanelLabels {
    pub show_grid: String,
    pub show_gantt: String,
    pub show_graph: String,
    pub options: String,
    pub number_of_runs: String,
    pub expand_all: String,
    pub collapse_all: String,
    pub version_indicator: String,
    pub version_options: Vec<(String, String)>,
    pub all_dependencies: String,
    pub graph_direction: String,
    pub direction_options: Vec<(String, String)>,
    pub task_filter: String,
    pub active_filter: String,
    pub click_task: String,
    pub selected_task: String,
    pub direction: String,
    pub upstream: String,
    pub downstream: String,
    pub both: String,
    pub depth: String,
    pub mode: String,
    pub static_mode: String,
    pub traverse_mode: String,
    pub clear_filter: String,
    pub no_graph_data: String,
    pub run_id_filter: String,
    pub state_filter: String,
    pub run_type_filter: String,
    pub triggering_user_filter: String,
    pub run_after_filter: String,
    pub start_date_filter: String,
    pub end_date_filter: String,
    pub close: String,
}

/// The grid/graph/gantt panel and its chrome.
#[component]
pub fn DetailMainPanel(
    dag_id: String,
    #[props(default)] run_id: Option<String>,
    #[props(default)] group_id: Option<String>,
    #[props(default)] task_id: Option<String>,
    #[props(default = "-1".to_string())] map_index: String,
    view: DagView,
    limit: usize,
    offset: usize,
    filters: DetailFilters,
    search_params: String,
    version: VersionIndicatorMode,
    #[props(default)] open_group_ids: Vec<String>,
    #[props(default)] all_dependencies: bool,
    #[props(default)] direction: Direction,
    language: String,
    timezone: String,
    labels: PanelLabels,
    filter_labels: FilterBarLabels,
    run_state_options: Vec<(String, String)>,
    run_type_options: Vec<(String, String)>,
    route_path: String,
    on_view_change: EventHandler<DagView>,
    on_limit_change: EventHandler<usize>,
    on_offset_change: EventHandler<usize>,
    on_jump_latest: EventHandler<()>,
    on_filters_change: EventHandler<DetailFilters>,
    on_version_change: EventHandler<VersionIndicatorMode>,
    on_open_groups_change: EventHandler<Vec<String>>,
    on_all_dependencies_change: EventHandler<bool>,
    on_direction_change: EventHandler<Direction>,
    on_select: EventHandler<GridSelection>,
    on_navigate: EventHandler<String>,
    on_graph_select: EventHandler<(String, bool)>,
) -> Element {
    let mut width = use_signal(|| 1_000.0_f64);
    let responsive = view == DagView::Gantt;
    let effective = effective_limit(limit, width(), responsive);
    let options = width_based_config(width(), responsive).options;
    let mut stream_open = use_signal(|| false);
    let mut options_open = use_signal(|| false);
    let structure_query = grid_structure_query(&filters, effective);
    let structure_key = detail::grid_structure_key(&structure_query);
    let structure_for_fetch = structure_query.clone();
    let dag_for_structure = dag_id.clone();
    let structure = use_query(
        structure_key,
        move || {
            let dag_id = dag_for_structure.clone();
            let query = structure_for_fetch.clone();
            async move {
                grid::grid_structure(dag_id, query)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions {
            placeholder_data: true,
            enabled: CLIENT,
            ..QueryOptions::default()
        },
    )?;
    let structure_nodes = structure.data.clone().unwrap_or_default();
    let groups = grid_group_ids(&structure_nodes);

    // The Graph view reads the same structure endpoint the React UI does, filtered by the
    // task-stream popover (`root`/`upstream`/`downstream`/`depth`). The first key is awaited by
    // SSR only when the graph is the initial view; a later switch fetches on the client.
    let graph_query = graph_structure_query(&filters);
    let graph_key = crate::data::graph::structure_key(&dag_id, &graph_query);
    let graph_query_for_fetch = graph_query.clone();
    let graph_dag_id = dag_id.clone();
    let graph_structure = use_query(
        graph_key,
        move || {
            let dag_id = graph_dag_id.clone();
            let query = graph_query_for_fetch.clone();
            async move {
                crate::data::graph::structure_data(dag_id, query)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions {
            placeholder_data: true,
            enabled: view == DagView::Graph,
            ..QueryOptions::default()
        },
    )?;
    // Task-instance state is merged after layout (`Graph.tsx:142-155`), so it never invalidates
    // the server-side ELK result.
    let summaries_run = run_id.clone().unwrap_or_default();
    let summaries_query = use_query(
        detail::grid_summaries_key(&dag_id, &summaries_run),
        {
            let dag_id = dag_id.clone();
            let run_id = summaries_run.clone();
            move || {
                let dag_id = dag_id.clone();
                let run_id = run_id.clone();
                async move {
                    detail::grid_summaries(dag_id, run_id, None)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: CLIENT && run_id.is_some(),
            ..QueryOptions::default()
        },
    )?;
    let graph_states = summaries_query
        .data
        .as_ref()
        .and_then(|summaries| {
            summaries
                .iter()
                .find(|summary| Some(summary.run_id.as_str()) == run_id.as_deref())
        })
        .map(|summary| NodeState::by_task_id(&summary.task_instances))
        .unwrap_or_default();

    let mode = navigation_mode(run_id.as_deref(), task_id.as_deref());
    rsx! {
        style { dangerous_inner_html: "{GRID_CSS}\n{GRAPH_CSS}\n{GANTT_CSS}" }
        div { class: "detail-panel",
            div {
                class: "detail-panel__buttons",
                onmounted: move |event: Event<MountedData>| {
                    let mounted = event.data();
                    spawn(async move {
                        if let Ok(rect) = mounted.get_client_rect().await {
                            width.set(rect.size.width);
                        }
                    });
                },
                div { class: "detail-panel__left",
                    div { class: "detail-toggle-group", role: "group",
                        button {
                            r#type: "button",
                            class: if view == DagView::Grid { "detail-toggle detail-toggle--active" } else { "detail-toggle" },
                            title: labels.show_grid.clone(),
                            "aria-label": labels.show_grid.clone(),
                            "aria-pressed": view == DagView::Grid,
                            "data-testid": "grid-view-button",
                            onclick: move |_| on_view_change.call(DagView::Grid),
                            {grid_icon()}
                        }
                        if run_id.is_some() {
                            button {
                                r#type: "button",
                                class: if view == DagView::Gantt { "detail-toggle detail-toggle--active" } else { "detail-toggle" },
                                title: labels.show_gantt.clone(),
                                "aria-label": labels.show_gantt.clone(),
                                "aria-pressed": view == DagView::Gantt,
                                onclick: move |_| on_view_change.call(DagView::Gantt),
                                {gantt_icon()}
                            }
                        }
                        button {
                            r#type: "button",
                            class: if view == DagView::Graph { "detail-toggle detail-toggle--active" } else { "detail-toggle" },
                            title: labels.show_graph.clone(),
                            "aria-label": labels.show_graph.clone(),
                            "aria-pressed": view == DagView::Graph,
                            onclick: move |_| on_view_change.call(DagView::Graph),
                            {graph_icon()}
                        }
                    }
                }
                div { class: "detail-panel__right",
                    if view != DagView::Graph {
                        RunTypeLegend {}
                    }
                    if !groups.is_empty() {
                        {
                            let groups = groups.clone();
                            let expanded = groups.iter().filter(|id| open_group_ids.contains(id)).count();
                            let all_open = expanded == groups.len();
                            let none_open = expanded == 0;
                            rsx! {
                                div { class: "detail-toggle-group",
                                    button {
                                        r#type: "button",
                                        class: "detail-toggle",
                                        title: labels.expand_all.clone(),
                                        "aria-label": labels.expand_all.clone(),
                                        "data-testid": "expand-all-button",
                                        disabled: all_open,
                                        onclick: {
                                            let groups = groups.clone();
                                            move |_| on_open_groups_change.call(groups.clone())
                                        },
                                        {expand_icon(false)}
                                    }
                                    button {
                                        r#type: "button",
                                        class: "detail-toggle",
                                        title: labels.collapse_all.clone(),
                                        "aria-label": labels.collapse_all.clone(),
                                        "data-testid": "collapse-all-button",
                                        disabled: none_open,
                                        onclick: move |_| on_open_groups_change.call(Vec::new()),
                                        {expand_icon(true)}
                                    }
                                }
                            }
                        }
                    }
                    button {
                        r#type: "button",
                        class: if filters.upstream || filters.downstream { "detail-toggle detail-toggle--active" } else { "detail-toggle" },
                        title: labels.task_filter.clone(),
                        "aria-label": labels.task_filter.clone(),
                        "aria-haspopup": "dialog",
                        "aria-expanded": stream_open(),
                        onclick: move |_| stream_open.toggle(),
                        {filter_icon()}
                    }
                    button {
                        r#type: "button",
                        class: "detail-toggle",
                        title: labels.options.clone(),
                        "aria-label": labels.options.clone(),
                        "aria-haspopup": "dialog",
                        "aria-expanded": options_open(),
                        onclick: move |_| options_open.toggle(),
                        {settings_icon()}
                    }
                }
                if stream_open() {
                    TaskStreamPopover {
                        task_id: task_id.clone(),
                        filters: filters.clone(),
                        labels: labels.clone(),
                        on_change: move |filters| on_filters_change.call(filters),
                        on_close: move |_| stream_open.set(false),
                    }
                }
                if !options_open() {
                    // The reference keeps its closed popover mounted in every view, so the hidden
                    // run-limit select keeps the Chakra select root's computed box in the snapshot.
                    div { class: "detail-popover", hidden: true,
                        // A native select keeps the UA `line-height: normal` / `overflow: clip`; the
                        // reference's closed Chakra select root is a plain flex column, so the
                        // stand-in is a div that carries the same computed box.
                        div {
                            class: "detail-input",
                            "data-testid": "display-dag-run-options",
                            "aria-hidden": "true",
                        }
                    }
                }
                if options_open() {
                    OptionsPopover {
                        view,
                        limit: effective,
                        options,
                        version,
                        all_dependencies,
                        direction,
                        labels: labels.clone(),
                        on_limit_change,
                        on_version_change,
                        on_all_dependencies_change,
                        on_direction_change,
                        on_close: move |_| options_open.set(false),
                    }
                }
            }
            if view != DagView::Graph {
                div { class: "detail-panel__filters",
                    FilterBar {
                        configs: filter_configs(&labels, &run_state_options, &run_type_options, view == DagView::Gantt),
                        initial_values: filter_values(&filters, view == DagView::Gantt),
                        show_preset_filters: false,
                        timezone: timezone.clone(),
                        labels: filter_labels.clone(),
                        advanced_search: vec![
                            (QueryKey::RunIdPattern, filters.run_id_advanced),
                            (QueryKey::TriggeringUserNamePattern, filters.triggering_user_advanced),
                        ],
                        on_filters_change: {
                            let current = filters.clone();
                            move |values| {
                                let mut next = current.clone();
                                apply_filter_values(&mut next, &values);
                                on_filters_change.call(next);
                            }
                        },
                        on_advanced_search_change: {
                            let current = filters.clone();
                            move |(key, enabled): (QueryKey, bool)| {
                                let mut next = current.clone();
                                if key == QueryKey::RunIdPattern {
                                    next.run_id_advanced = enabled;
                                } else if key == QueryKey::TriggeringUserNamePattern {
                                    next.triggering_user_advanced = enabled;
                                }
                                on_filters_change.call(next);
                            }
                        },
                    }
                }
            }
            div { class: "detail-panel__body",
                match view {
                    DagView::Graph => rsx! {
                        GraphPanel {
                            structure: graph_structure.data.clone(),
                            states: graph_states.clone(),
                            direction,
                            open_group_ids: open_group_ids.clone(),
                            selected_task_id: task_id.clone(),
                            selected_group_id: group_id.clone(),
                            no_data: labels.no_graph_data.clone(),
                            on_select: move |(id, is_group)| on_graph_select.call((id, is_group)),
                            on_open_groups: move |groups| on_open_groups_change.call(groups),
                        }
                    },
                    DagView::Gantt if run_id.is_some() => rsx! {
                        div { class: "detail-panel__shared-scroll",
                            div { class: "detail-panel__gantt-row",
                                GridPanel {
                                    dag_id: dag_id.clone(),
                                    run_id: run_id.clone(),
                                    group_id: group_id.clone(),
                                    task_id: task_id.clone(),
                                    map_index,
                                    limit: effective,
                                    offset,
                                    filters: filters.clone(),
                                    search_params: search_params.clone(),
                                    version,
                                    open_group_ids: open_group_ids.clone(),
                                    structure: structure_nodes.clone(),
                                    navigation_mode: mode,
                                    language: language.clone(),
                                    timezone: timezone.clone(),
                                    show_gantt: true,
                                    on_offset_change,
                                    on_jump_latest,
                                    on_open_groups_change,
                                    on_select,
                                    on_navigate,
                                }
                                GanttPanel {
                                    dag_id,
                                    run_id: run_id.clone().unwrap_or_default(),
                                    structure: structure_nodes,
                                    open_group_ids,
                                    selected_task_id: task_id,
                                    selected_group_id: group_id,
                                    filters: filters.clone(),
                                    timezone,
                                    language,
                                    search: search_params,
                                    no_data: labels.no_graph_data.clone(),
                                    on_navigate,
                                }
                            }
                        }
                    },
                    _ => rsx! {
                        GridPanel {
                            dag_id,
                            run_id,
                            group_id,
                            task_id,
                            map_index,
                            limit: effective,
                            offset,
                            filters: filters.clone(),
                            search_params,
                            version,
                            open_group_ids,
                            structure: structure_nodes,
                            language,
                            timezone,
                            on_offset_change,
                            on_jump_latest,
                            on_open_groups_change,
                            on_select,
                            on_navigate,
                            navigation_mode: mode,
                        }
                    },
                }
            }
        }
    }
}

fn grid_group_ids(structure: &[GridNode]) -> Vec<String> {
    fn walk(nodes: &[GridNode], out: &mut Vec<String>) {
        for node in nodes {
            if let Some(children) = &node.children {
                out.push(node.id.clone());
                walk(children, out);
            }
        }
    }
    let mut out = Vec::new();
    walk(structure, &mut out);
    out
}

fn navigation_mode(
    run_id: Option<&str>,
    task_id: Option<&str>,
) -> airflow_ui_widgets::grid::NavigationMode {
    match (run_id.is_some(), task_id.is_some()) {
        (true, true) => airflow_ui_widgets::grid::NavigationMode::TaskInstance,
        (true, false) => airflow_ui_widgets::grid::NavigationMode::Run,
        (false, true) => airflow_ui_widgets::grid::NavigationMode::Task,
        (false, false) => airflow_ui_widgets::grid::NavigationMode::TaskInstance,
    }
}

/// The filter configs `GridFilters.tsx:19-31` builds, with the labels and states translated.
fn filter_configs(
    labels: &PanelLabels,
    run_states: &[(String, String)],
    run_types: &[(String, String)],
    gantt: bool,
) -> Vec<FilterConfig> {
    let options = |items: &[(String, String)]| {
        items
            .iter()
            .map(|(value, label)| FilterOption::new(label.clone(), value.clone()))
            .collect()
    };
    let mut configs = vec![
        FilterConfig::advanced_text(QueryKey::RunIdPattern, labels.run_id_filter.clone())
            .without_hotkey(),
        FilterConfig::select(
            QueryKey::State,
            labels.state_filter.clone(),
            options(run_states),
        ),
        FilterConfig::select(
            QueryKey::RunType,
            labels.run_type_filter.clone(),
            options(run_types),
        ),
        FilterConfig::advanced_text(
            QueryKey::TriggeringUserNamePattern,
            labels.triggering_user_filter.clone(),
        )
        .without_hotkey(),
        FilterConfig::date_range(
            QueryKey::RunAfterRange,
            labels.run_after_filter.clone(),
            QueryKey::RunAfterGte,
            QueryKey::RunAfterLte,
        ),
    ];
    if gantt {
        configs.push(FilterConfig::date_range(
            QueryKey::StartDateRange,
            labels.start_date_filter.clone(),
            QueryKey::StartDateGte,
            QueryKey::StartDateLte,
        ));
        configs.push(FilterConfig::date_range(
            QueryKey::EndDateRange,
            labels.end_date_filter.clone(),
            QueryKey::EndDateGte,
            QueryKey::EndDateLte,
        ));
    }
    configs
}

fn filter_values(filters: &DetailFilters, gantt: bool) -> FilterValues {
    let mut values = Vec::new();
    let text = |value: &Option<String>| value.clone().map(FilterValue::Text);
    if let Some(value) = text(&filters.run_id) {
        values.push((QueryKey::RunIdPattern, value));
    }
    if let Some(value) = text(&filters.state) {
        values.push((QueryKey::State, value));
    }
    if let Some(value) = text(&filters.run_type) {
        values.push((QueryKey::RunType, value));
    }
    if let Some(value) = text(&filters.triggering_user) {
        values.push((QueryKey::TriggeringUserNamePattern, value));
    }
    if filters.run_after_gte.is_some() || filters.run_after_lte.is_some() {
        values.push((
            QueryKey::RunAfterRange,
            FilterValue::DateRange(DateRangeValue::new(
                filters.run_after_gte.clone(),
                filters.run_after_lte.clone(),
            )),
        ));
    }
    if gantt {
        if filters.start_date_gte.is_some() || filters.start_date_lte.is_some() {
            values.push((
                QueryKey::StartDateRange,
                FilterValue::DateRange(DateRangeValue::new(
                    filters.start_date_gte.clone(),
                    filters.start_date_lte.clone(),
                )),
            ));
        }
        if filters.end_date_gte.is_some() || filters.end_date_lte.is_some() {
            values.push((
                QueryKey::EndDateRange,
                FilterValue::DateRange(DateRangeValue::new(
                    filters.end_date_gte.clone(),
                    filters.end_date_lte.clone(),
                )),
            ));
        }
    }
    FilterValues::from_entries(values)
}

fn apply_filter_values(filters: &mut DetailFilters, values: &FilterValues) {
    let text = |key: QueryKey| {
        values
            .get(key)
            .and_then(FilterValue::as_text)
            .map(str::to_string)
    };
    filters.run_id = text(QueryKey::RunIdPattern);
    filters.state = text(QueryKey::State);
    filters.run_type = text(QueryKey::RunType);
    filters.triggering_user = text(QueryKey::TriggeringUserNamePattern);
    let range = |key: QueryKey| match values.get(key) {
        Some(FilterValue::DateRange(range)) => (range.start_date.clone(), range.end_date.clone()),
        _ => (None, None),
    };
    (filters.run_after_gte, filters.run_after_lte) = range(QueryKey::RunAfterRange);
    (filters.start_date_gte, filters.start_date_lte) = range(QueryKey::StartDateRange);
    (filters.end_date_gte, filters.end_date_lte) = range(QueryKey::EndDateRange);
}

/// The task-stream popover (`TaskStreamFilter.tsx`): an upstream/downstream stream around the
/// selected task, with an optional depth. Loop traversal mode belongs to the loops unit; this
/// first port keeps the static mode, which is the default.
#[component]
fn TaskStreamPopover(
    #[props(default)] task_id: Option<String>,
    filters: DetailFilters,
    labels: PanelLabels,
    on_change: EventHandler<DetailFilters>,
    on_close: EventHandler<()>,
) -> Element {
    let mut depth = use_signal(|| filters.depth.clone().unwrap_or_default());
    let direction_active = filters.upstream || filters.downstream;
    let has_root = filters.root.is_some();
    let active = if direction_active {
        let direction = match (filters.upstream, filters.downstream) {
            (true, true) => labels.both.clone(),
            (true, false) => labels.upstream.clone(),
            (false, true) => labels.downstream.clone(),
            (false, false) => String::new(),
        };
        Some(format!(
            "{}: {} - {direction}",
            labels.active_filter,
            filters.root.clone().unwrap_or_default()
        ))
    } else {
        None
    };
    let apply = {
        let current = filters.clone();
        let task_id = task_id.clone();
        Rc::new(move |(upstream, downstream, depth): (bool, bool, String)| {
            let mut next = current.clone();
            let has_direction = upstream || downstream;
            next.upstream = upstream;
            next.downstream = downstream;
            next.root = task_id.clone();
            next.depth = (has_direction && !depth.trim().is_empty()).then_some(depth);
            next.mode = has_direction.then(|| "static".to_string());
            on_change.call(next);
        })
    };
    let upstream_active = filters.upstream;
    let downstream_active = filters.downstream;
    rsx! {
        div { class: "detail-popover detail-popover--filter", role: "dialog",
            "data-testid": "task-stream-filter-popover",
            p { class: "detail-popover__title", "{labels.task_filter}" }
            if let Some(active) = active {
                p { class: "detail-popover__hint detail-popover__hint--active", "{active}" }
            }
            if task_id.is_none() {
                p { class: "detail-popover__hint", "{labels.click_task}" }
            } else if let Some(task_id) = &task_id {
                p { class: "detail-popover__hint", "{labels.selected_task}: {task_id}" }
            }
            p { class: "detail-popover__section", "{labels.direction}" }
            div { class: "detail-direction",
                button {
                    r#type: "button",
                    class: if filters.upstream && !filters.downstream { "detail-direction__choice detail-direction__choice--active" } else { "detail-direction__choice" },
                    disabled: task_id.is_none(),
                    onclick: {
                        let apply = apply.clone();
                        let depth = depth();
                        move |_| apply((true, false, depth.clone()))
                    },
                    "{labels.upstream}"
                }
                button {
                    r#type: "button",
                    class: if filters.downstream && !filters.upstream { "detail-direction__choice detail-direction__choice--active" } else { "detail-direction__choice" },
                    disabled: task_id.is_none(),
                    onclick: {
                        let apply = apply.clone();
                        let depth = depth();
                        move |_| apply((false, true, depth.clone()))
                    },
                    "{labels.downstream}"
                }
                button {
                    r#type: "button",
                    class: if filters.upstream && filters.downstream { "detail-direction__choice detail-direction__choice--active" } else { "detail-direction__choice" },
                    disabled: task_id.is_none(),
                    onclick: {
                        let apply = apply.clone();
                        let depth = depth();
                        move |_| apply((true, true, depth.clone()))
                    },
                    "{labels.both}"
                }
            }
            p { class: "detail-popover__section", "{labels.depth}" }
            input {
                r#type: "number",
                min: "1",
                class: "detail-input",
                placeholder: labels.depth.clone(),
                disabled: !has_root || !direction_active,
                value: "{depth}",
                oninput: move |event| depth.set(event.value()),
                onchange: {
                    let apply = apply.clone();
                    move |_| apply((upstream_active, downstream_active, depth()))
                },
            }
            p { class: "detail-popover__section", "{labels.mode}" }
            div { class: "detail-direction",
                button {
                    r#type: "button",
                    class: if filters.mode.as_deref() != Some("traverse") { "detail-direction__choice detail-direction__choice--active" } else { "detail-direction__choice" },
                    disabled: !direction_active,
                    onclick: {
                        let current = filters.clone();
                        move |_| {
                            let mut next = current.clone();
                            next.mode = Some("static".into());
                            on_change.call(next);
                        }
                    },
                    "{labels.static_mode}"
                }
                button {
                    r#type: "button",
                    class: if filters.mode.as_deref() == Some("traverse") { "detail-direction__choice detail-direction__choice--active" } else { "detail-direction__choice" },
                    disabled: !direction_active,
                    onclick: {
                        let current = filters.clone();
                        move |_| {
                            let mut next = current.clone();
                            next.mode = Some("traverse".into());
                            on_change.call(next);
                        }
                    },
                    "{labels.traverse_mode}"
                }
            }
            if direction_active {
                button {
                    r#type: "button",
                    class: "detail-link-button",
                    onclick: {
                        let mut cleared = filters.clone();
                        move |_| {
                            cleared.root = None;
                            cleared.upstream = false;
                            cleared.downstream = false;
                            cleared.depth = None;
                            cleared.mode = None;
                            on_change.call(cleared.clone());
                            on_close.call(());
                        }
                    },
                    "{labels.clear_filter}"
                }
            }
        }
    }
}

/// The options popover (`PanelButtons.tsx:188-257`): run limit + version indicator for the grid,
/// dependency + direction for the graph.
#[component]
fn OptionsPopover(
    view: DagView,
    limit: usize,
    options: Vec<usize>,
    version: VersionIndicatorMode,
    all_dependencies: bool,
    direction: Direction,
    labels: PanelLabels,
    on_limit_change: EventHandler<usize>,
    on_version_change: EventHandler<VersionIndicatorMode>,
    on_all_dependencies_change: EventHandler<bool>,
    on_direction_change: EventHandler<Direction>,
    on_close: EventHandler<()>,
) -> Element {
    let version_value = match version {
        VersionIndicatorMode::All => "all",
        VersionIndicatorMode::BundleVersion => "bundle",
        VersionIndicatorMode::DagVersion => "dag",
        VersionIndicatorMode::None => "none",
    };
    rsx! {
        div { class: "detail-popover", role: "dialog",
            if view == DagView::Graph {
                label { class: "detail-check",
                    input {
                        r#type: "checkbox",
                        checked: all_dependencies,
                        "data-testid": "show-all-dependencies",
                        onchange: move |event| on_all_dependencies_change.call(event.checked()),
                    }
                    span { "{labels.all_dependencies}" }
                }
                label { class: "detail-field",
                    span { class: "detail-field__label", "{labels.graph_direction}" }
                    select {
                        class: "detail-input",
                        value: match direction {
                            Direction::Right => "RIGHT",
                            Direction::Left => "LEFT",
                            Direction::Up => "UP",
                            Direction::Down => "DOWN",
                        },
                        onchange: move |event| {
                            let direction = match event.value().as_str() {
                                "LEFT" => Direction::Left,
                                "UP" => Direction::Up,
                                "DOWN" => Direction::Down,
                                _ => Direction::Right,
                            };
                            on_direction_change.call(direction);
                        },
                        for (value, label) in labels.direction_options.clone() {
                            option { value: "{value}", "{label}" }
                        }
                    }
                }
            } else {
                label { class: "detail-field",
                    span { class: "detail-field__label", "{labels.number_of_runs}" }
                    select {
                        class: "detail-input",
                        value: "{limit}",
                        onchange: move |event| {
                            if let Ok(value) = event.value().parse() {
                                on_limit_change.call(value);
                            }
                        },
                        for value in options {
                            option { value: "{value}", "{value}" }
                        }
                    }
                }
                label { class: "detail-field",
                    span { class: "detail-field__label", "{labels.version_indicator}" }
                    select {
                        class: "detail-input",
                        value: "{version_value}",
                        onchange: move |event| {
                            let mode = match event.value().as_str() {
                                "bundle" => VersionIndicatorMode::BundleVersion,
                                "dag" => VersionIndicatorMode::DagVersion,
                                "none" => VersionIndicatorMode::None,
                                _ => VersionIndicatorMode::All,
                            };
                            on_version_change.call(mode);
                        },
                        for (value, label) in labels.version_options.clone() {
                            option { value: "{value}", "{label}" }
                        }
                    }
                }
            }
            button {
                r#type: "button",
                class: "detail-link-button",
                "aria-label": labels.close.clone(),
                onclick: move |_| on_close.call(()),
                "✕"
            }
        }
    }
}

/// The grid panel. The query strings are the same keys the REST routes accept; `limit + 1`
/// over-fetches one run so the pager can tell whether older runs exist (`Grid.tsx:103-118`).
#[component]
fn GridPanel(
    dag_id: String,
    #[props(default)] run_id: Option<String>,
    #[props(default)] group_id: Option<String>,
    #[props(default)] task_id: Option<String>,
    #[props(default = "-1".to_string())] map_index: String,
    limit: usize,
    offset: usize,
    filters: DetailFilters,
    search_params: String,
    version: VersionIndicatorMode,
    #[props(default)] open_group_ids: Vec<String>,
    #[props(default)] structure: Vec<GridNode>,
    #[props(default)] navigation_mode: airflow_ui_widgets::grid::NavigationMode,
    language: String,
    timezone: String,
    #[props(default)] show_gantt: bool,
    on_offset_change: EventHandler<usize>,
    on_jump_latest: EventHandler<()>,
    on_open_groups_change: EventHandler<Vec<String>>,
    on_select: EventHandler<GridSelection>,
    on_navigate: EventHandler<String>,
) -> Element {
    let config = use_config()?;
    let auto_refresh = config
        .data
        .as_ref()
        .map(|config| AutoRefresh::from_seconds(config.auto_refresh_interval))
        .unwrap_or_default();
    let runs_query = grid_runs_query(&filters, offset, limit + 1);
    let runs_key = detail::grid_runs_key(&runs_query);
    let runs_for_fetch = runs_query.clone();
    let dag_for_runs = dag_id.clone();
    let runs = use_query(
        runs_key,
        move || {
            let dag_id = dag_for_runs.clone();
            let query = runs_for_fetch.clone();
            async move {
                grid::grid_runs(dag_id, query)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions {
            placeholder_data: true,
            enabled: CLIENT,
            refetch_interval: Some(RefetchInterval::dynamic(
                move |data: Option<&Vec<GridRun>>| {
                    data.is_some_and(|runs| {
                        runs.iter()
                            .any(|run| matches!(run.state.as_deref(), Some("queued" | "running")))
                    })
                    .then(|| auto_refresh.base())
                    .flatten()
                },
            )),
            ..QueryOptions::default()
        },
    )?;
    let all_runs = runs.data.clone().unwrap_or_default();
    let columns = all_runs.iter().take(limit).cloned().collect::<Vec<_>>();
    let run_ids = columns
        .iter()
        .map(|run| run.run_id.clone())
        .collect::<Vec<_>>();
    let summaries_param = run_ids.join("\n");
    let summaries_key = detail::grid_summaries_key(&dag_id, &summaries_param);
    let dag_for_summaries = dag_id.clone();
    let summaries = use_query(
        summaries_key,
        move || {
            let dag_id = dag_for_summaries.clone();
            let run_ids = summaries_param.clone();
            async move {
                detail::grid_summaries(dag_id, run_ids, None)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions {
            placeholder_data: true,
            enabled: CLIENT && !run_ids.is_empty(),
            ..QueryOptions::default()
        },
    )?;
    // `useGridPagination` reads the Dag's latest run through the existing latest-run query; the
    // Dag header mounts the same key, so the pager shares its cache and starts no extra poll.
    let dag_for_latest = dag_id.clone();
    let latest = use_query(
        detail::latest_run_key(&dag_id),
        move || {
            let dag_id = dag_for_latest.clone();
            async move {
                detail::dag_runs(dag_id, Some(detail::LATEST_RUN_QUERY.into()))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions {
            enabled: CLIENT,
            ..QueryOptions::default()
        },
    )?;
    let latest_run_id = latest
        .data
        .as_ref()
        .and_then(|runs| runs.dag_runs.first())
        .map(|run| run.dag_run_id.clone());
    let pagination = compute_pagination_state(
        Some(all_runs.as_slice()),
        latest_run_id.as_deref(),
        limit,
        offset,
    );
    let summaries_by_run: BTreeMap<String, GridTISummaries> = summaries
        .data
        .clone()
        .unwrap_or_default()
        .into_iter()
        .map(|summary| (summary.run_id.clone(), summary))
        .collect();
    let groups_for_toggle = open_group_ids.clone();
    let on_group = move |id: String| {
        let mut next = groups_for_toggle.clone();
        if let Some(index) = next.iter().position(|candidate| *candidate == id) {
            next.remove(index);
        } else {
            next.push(id);
        }
        on_open_groups_change.call(next);
    };
    rsx! {
        Grid {
            dag_id: dag_id.clone(),
            runs: columns,
            structure,
            summaries: summaries_by_run,
            open_group_ids: open_group_ids.clone(),
            selected_run_id: run_id.clone(),
            selected_task_id: task_id.clone(),
            selected_group_id: group_id.clone(),
            mode: navigation_mode,
            show_version_indicator: version,
            has_newer_runs: pagination.has_newer_runs,
            has_older_runs: pagination.has_older_runs,
            latest_not_visible: pagination.latest_not_visible,
            loading: runs.is_loading(),
            search_params: search_params.clone(),
            show_gantt,
            map_index,
            language: language.clone(),
            timezone: timezone.clone(),
            on_select: Some(on_select),
            on_toggle_group: Some(EventHandler::new(move |id: String| on_group(id))),
            on_navigate: Some(EventHandler::new(move |navigation: GridNavigation| {
                on_navigate.call(navigation.path)
            })),
            on_newer_runs: Some(EventHandler::new(move |_| {
                on_offset_change.call(offset.saturating_sub(limit))
            })),
            on_older_runs: Some(EventHandler::new(move |_| {
                on_offset_change.call(offset + limit)
            })),
            on_jump_to_latest: Some(on_jump_latest),
        }
    }
}

/// The Gantt timeline (FND-12). The widget is merged; its `/ui/gantt` BFF endpoint is not, so the
/// rows come from the Grid structure and each task's summary span is one execution bar. Per-try
/// segments (scheduled/queued/try splits) need that endpoint and stay a documented gap until the
/// Gantt data unit lands.
#[component]
fn GanttPanel(
    dag_id: String,
    run_id: String,
    structure: Vec<GridNode>,
    #[props(default)] open_group_ids: Vec<String>,
    #[props(default)] selected_task_id: Option<String>,
    #[props(default)] selected_group_id: Option<String>,
    #[props(default)] filters: DetailFilters,
    #[props(default = "UTC".to_string())] timezone: String,
    #[props(default = "en".to_string())] language: String,
    #[props(default)] search: String,
    no_data: String,
    on_navigate: EventHandler<String>,
) -> Element {
    let date_query = filters.gantt_date_query();
    let summaries_key = detail::grid_summaries_query_key(&dag_id, &run_id, &date_query);
    let dag_for_summaries = dag_id.clone();
    let run_for_summaries = run_id.clone();
    let dates_for_fetch = (!date_query.is_empty()).then_some(date_query);
    let summaries = use_query(
        summaries_key,
        move || {
            let dag_id = dag_for_summaries.clone();
            let run_id = run_for_summaries.clone();
            let dates = dates_for_fetch.clone();
            async move {
                detail::grid_summaries(dag_id, run_id, dates)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions {
            placeholder_data: true,
            enabled: CLIENT,
            ..QueryOptions::default()
        },
    )?;
    let flat = flatten_nodes(&structure, &open_group_ids);
    let rows: Vec<GanttTask> = flat
        .nodes
        .iter()
        .map(|task| GanttTask {
            id: task.id().to_string(),
            label: task.label().to_string(),
            depth: task.depth as u32,
            is_group: task.is_group,
            is_mapped: task.is_mapped(),
        })
        .collect();
    let summary = summaries.data.as_ref().and_then(|rows| rows.first());
    let mut tries = Vec::new();
    let mut group_summaries = Vec::new();
    if let Some(summary) = summary {
        for instance in &summary.task_instances {
            group_summaries.push(GanttGridSummary {
                task_id: instance.task_id.clone(),
                state: instance.state.as_deref().and_then(TaskState::from_api),
                min_start_date: instance.min_start_date.clone(),
                max_end_date: instance.max_end_date.clone(),
            });
            if let Some(start) = &instance.min_start_date {
                tries.push(GanttTry {
                    id: format!("{run_id}:{}", instance.task_id),
                    task_id: instance.task_id.clone(),
                    task_display_name: instance.task_display_name.clone(),
                    try_number: 1,
                    state: instance.state.as_deref().and_then(TaskState::from_api),
                    start_date: Some(start.clone()),
                    end_date: instance.max_end_date.clone(),
                    ..GanttTry::default()
                });
            }
        }
    }
    if rows.is_empty() {
        return rsx! {
            div { class: "detail-empty", "data-testid": "gantt-empty", "{no_data}" }
        };
    }
    let data = GanttData::build(
        &rows,
        &tries,
        &group_summaries,
        None,
        chrono::Utc::now().timestamp_millis(),
    );
    let navigate_dag = dag_id.clone();
    let navigate_run = run_id.clone();
    let on_segment = move |item: GanttDataItem| {
        let target = if item.is_group {
            format!("/dags/{navigate_dag}/tasks/group/{}", item.task_id)
        } else {
            let base = format!(
                "/dags/{navigate_dag}/runs/{navigate_run}/tasks/{}",
                item.task_id
            );
            if item.is_mapped
                && let Some(map_index) = item.map_index
            {
                format!("{base}/mapped/{map_index}")
            } else {
                base
            }
        };
        on_navigate.call(target);
    };
    rsx! {
        div { class: "detail-gantt", "data-testid": "detail-gantt",
            GanttTimeline {
                data,
                timezone,
                language,
                scroll: Some(GanttScroll::standalone()),
                selected_task_id,
                selected_group_id,
                dag_id,
                run_id,
                search,
                on_segment_click: Some(EventHandler::new(on_segment)),
            }
        }
    }
}

/// The graph panel. The structure comes from `/ui/api/graph/structure`, the native port of
/// `/ui/structure/structure_data`; layout runs through the same `compute_layout` the server uses.
/// Task-instance states are merged into the renderer after layout.
#[component]
fn GraphPanel(
    #[props(default)] structure: Option<GraphStructure>,
    #[props(default)] states: BTreeMap<String, NodeState>,
    #[props(default)] direction: Direction,
    #[props(default)] open_group_ids: Vec<String>,
    #[props(default)] selected_task_id: Option<String>,
    #[props(default)] selected_group_id: Option<String>,
    no_data: String,
    on_select: EventHandler<(String, bool)>,
    on_open_groups: EventHandler<Vec<String>>,
) -> Element {
    let Some(structure) = structure else {
        return rsx! {
            div { class: "detail-empty", "data-testid": "graph-empty", "{no_data}" }
        };
    };
    let options = LayoutOptions {
        direction,
        open_group_ids: open_group_ids.clone(),
        ..LayoutOptions::default()
    };
    let Ok(layout) = layout_cached(&structure, &options) else {
        return rsx! {
            div { class: "detail-empty", "data-testid": "graph-empty", "{no_data}" }
        };
    };
    let layout = (*layout).clone();
    let selected = selected_task_id.or(selected_group_id);
    let layout_for_click = layout.clone();
    let on_toggle = move |id: String| {
        let mut next = open_group_ids.clone();
        if let Some(index) = next.iter().position(|candidate| *candidate == id) {
            next.remove(index);
        } else {
            next.push(id);
        }
        on_open_groups.call(next);
    };
    let on_node = move |id: String| {
        let is_group = layout_for_click.node(&id).is_some_and(|node| node.is_group);
        on_select.call((id, is_group));
    };
    rsx! {
        div { class: "detail-graph", "data-testid": "detail-graph",
            GraphView {
                layout,
                states,
                selected_node_id: selected,
                on_select: Some(EventHandler::new(on_node)),
                on_toggle_group: Some(EventHandler::new(on_toggle)),
            }
        }
    }
}

fn grid_runs_query(filters: &DetailFilters, offset: usize, limit: usize) -> String {
    let mut pairs = vec![
        ("limit".to_string(), limit.to_string()),
        ("offset".to_string(), offset.to_string()),
        ("order_by".to_string(), "-run_after".to_string()),
    ];
    pairs.extend(filters.pairs(false));
    encode(&pairs)
}

fn grid_structure_query(filters: &DetailFilters, limit: usize) -> String {
    let mut pairs = vec![
        ("limit".to_string(), limit.to_string()),
        ("order_by".to_string(), "-run_after".to_string()),
    ];
    pairs.extend(filters.structure_pairs());
    encode(&pairs)
}

/// The Graph view's `structure_data` filters: the task-stream root and its upstream/downstream
/// walk (`useGraphSearchParams.ts`), not the grid's run/filter keys.
fn graph_structure_query(filters: &DetailFilters) -> String {
    let mut pairs = Vec::new();
    if filters.upstream || filters.downstream {
        if let Some(root) = &filters.root {
            pairs.push(("root".to_string(), root.clone()));
        }
        if filters.upstream {
            pairs.push(("include_upstream".to_string(), "true".to_string()));
        }
        if filters.downstream {
            pairs.push(("include_downstream".to_string(), "true".to_string()));
        }
        if let Some(depth) = &filters.depth {
            pairs.push(("depth".to_string(), depth.clone()));
        }
    }
    encode(&pairs)
}

fn encode(pairs: &[(String, String)]) -> String {
    form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs.iter().map(|(key, value)| (key, value)))
        .finish()
}

// Small inline icons: react-icons FiGrid, LuChartGantt, MdOutlineAccountTree, MdSettings, FiFilter,
// FiChevronsDown/Up.
/// `RUN_TYPE_LEGEND_ORDER` (`RunTypeLegend.tsx`): every run type the API can return needs a row.
const RUN_TYPE_LEGEND_ORDER: [(&str, Option<RunType>); 6] = [
    ("scheduled", None),
    ("manual", Some(RunType::Manual)),
    ("operator_triggered", Some(RunType::OperatorTriggered)),
    ("backfill", Some(RunType::Backfill)),
    ("asset_triggered", Some(RunType::AssetTriggered)),
    ("asset_materialization", Some(RunType::AssetMaterialization)),
];

/// `Grid/RunTypeLegend.tsx`: the info button the details toolbar mounts before its filters.
#[component]
fn RunTypeLegend() -> Element {
    let shell = use_shell();
    rsx! {
        Tooltip {
            side: TooltipSide::Bottom,
            content: rsx! {
                div { class: "detail-legend-panel",
                    p { class: "detail-legend-title",
                        {shell.t("dag", "grid.runTypeLegend")}
                    }
                    for (key, run_type) in RUN_TYPE_LEGEND_ORDER {
                        div { class: "detail-legend-row", key: "{key}",
                            if let Some(run_type) = run_type {
                                RunTypeIcon { run_type: Some(run_type), size: Some(14) }
                            } else {
                                span { class: "detail-legend-spacer", "aria-hidden": "true" }
                            }
                            span { class: "detail-legend-label",
                                {shell.t("common", run_type_key(key))}
                            }
                        }
                    }
                }
            },
            div { class: "detail-legend", "aria-label": shell.t("dag", "grid.runTypeLegend"),
                {info_icon(16)}
            }
        }
    }
}

/// `common:runTypes.<key>` needs a literal key, not a runtime-built one.
fn run_type_key(key: &str) -> &'static str {
    match key {
        "manual" => "runTypes.manual",
        "operator_triggered" => "runTypes.operator_triggered",
        "backfill" => "runTypes.backfill",
        "asset_triggered" => "runTypes.asset_triggered",
        "asset_materialization" => "runTypes.asset_materialization",
        _ => "runTypes.scheduled",
    }
}

fn info_icon(size: u32) -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "{size}",
            height: "{size}",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            circle { cx: "12", cy: "12", r: "10" }
            line { x1: "12", y1: "16", x2: "12", y2: "12" }
            line { x1: "12", y1: "8", x2: "12.01", y2: "8" }
        }
    }
}

fn grid_icon() -> Element {
    // `LuLayoutGrid` (lucide-react): four 7 px squares, 3 px inset.
    rsx! {
        svg {
            class: "airflow-icon",
            width: "16",
            height: "16",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            "aria-hidden": "true",
            rect { x: "3", y: "3", width: "7", height: "7" }
            rect { x: "14", y: "3", width: "7", height: "7" }
            rect { x: "14", y: "14", width: "7", height: "7" }
            rect { x: "3", y: "14", width: "7", height: "7" }
        }
    }
}

fn gantt_icon() -> Element {
    // `LuGanttChart` (lucide-react).
    rsx! {
        svg {
            class: "airflow-icon",
            width: "16",
            height: "16",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            "aria-hidden": "true",
            path { d: "M10 6h8" }
            path { d: "M12 16h6" }
            path { d: "M3 3v16a2 2 0 0 0 2 2h16" }
            path { d: "M8 11h7" }
        }
    }
}

fn graph_icon() -> Element {
    // `MdAccountTree` (react-icons/md): filled, no stroke.
    filled_icon(
        "M22 11V3h-7v3H9V3H2v8h7V8h2v10h4v3h7v-8h-7v3h-2V8h2v3zM7 9H4V5h3zm10 6h3v4h-3zm0-10h3v4h-3z",
    )
}

pub(crate) fn settings_icon() -> Element {
    // `MdSettings` (react-icons/md).
    filled_icon(
        "M19.14 12.94c.04-.3.06-.61.06-.94 0-.32-.02-.64-.07-.94l2.03-1.58a.49.49 0 0 0 .12-.61l-1.92-3.32a.49.49 0 0 0-.59-.22l-2.39.96c-.5-.38-1.03-.7-1.62-.94l-.36-2.54a.484.484 0 0 0-.48-.41h-3.84c-.24 0-.43.17-.47.41l-.36 2.54c-.59.24-1.13.57-1.62.94l-2.39-.96c-.22-.08-.47 0-.59.22L2.74 8.87c-.12.21-.08.47.12.61l2.03 1.58c-.05.3-.09.63-.09.94s.02.64.07.94l-2.03 1.58a.49.49 0 0 0-.12.61l1.92 3.32c.12.22.37.29.59.22l2.39-.96c.5.38 1.03.7 1.62.94l.36 2.54c.05.24.24.41.48.41h3.84c.24 0 .44-.17.47-.41l.36-2.54c.59-.24 1.13-.56 1.62-.94l2.39.96c.22.08.47 0 .59-.22l1.92-3.32c.12-.22.07-.47-.12-.61zM12 15.6c-1.98 0-3.6-1.62-3.6-3.6s1.62-3.6 3.6-3.6 3.6 1.62 3.6 3.6-1.62 3.6-3.6 3.6",
    )
}

fn filter_icon() -> Element {
    // `LuFilter` (lucide-react).
    rsx! {
        svg {
            class: "airflow-icon",
            width: "16",
            height: "16",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            "aria-hidden": "true",
            polygon { points: "22 3 2 3 10 12.46 10 19 14 21 14 12.46 22 3" }
        }
    }
}

fn expand_icon(collapse: bool) -> Element {
    // `MdExpandAll` / `MdUnfoldLess` (react-icons/md).
    if collapse {
        filled_icon("M8 19h3v3h2v-3h3l-4-4zm8-15h-3V1h-2v3H8l4 4zM4 9v2h16V9zM4 12h16v2H4z")
    } else {
        filled_icon("M4 20h16v2H4zM4 2h16v2H4zm9 7h3l-4-4-4 4h3v6H8l4 4 4-4h-3z")
    }
}

/// A filled react-icons glyph: no stroke, the 24 box painted by the path itself.
fn filled_icon(path: &str) -> Element {
    let path = path.to_string();
    rsx! {
        svg {
            class: "airflow-icon",
            width: "16",
            height: "16",
            view_box: "0 0 24 24",
            fill: "currentColor",
            stroke_width: "0",
            stroke: "currentColor",
            "aria-hidden": "true",
            path { fill: "none", d: "M0 0h24v24H0z" }
            path { d: path }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_run_type_legend_covers_every_api_run_type_in_upstream_order() {
        let keys: Vec<&str> = RUN_TYPE_LEGEND_ORDER.iter().map(|(key, _)| *key).collect();
        assert_eq!(
            keys,
            [
                "scheduled",
                "manual",
                "operator_triggered",
                "backfill",
                "asset_triggered",
                "asset_materialization",
            ]
        );
        for run_type in airflow_ui_kit::RunType::ALL {
            assert!(keys.contains(&run_type.as_str()));
        }
    }

    #[test]
    fn the_grid_pager_reuses_the_existing_latest_run_query() {
        assert_eq!(detail::LATEST_RUN_QUERY, "limit=1&order_by=-run_after");
        assert_eq!(
            detail::latest_run_key("etl"),
            detail::dag_run_list_key("etl", "limit=1&order_by=-run_after")
        );
        assert_ne!(
            detail::latest_run_key("etl"),
            detail::grid_runs_key(&grid_runs_query(&DetailFilters::default(), 0, 2))
        );
    }

    #[test]
    fn gantt_summaries_key_tracks_the_retained_date_filters() {
        let filters = DetailFilters {
            start_date_gte: Some("2026-01-01T00:00:00Z".into()),
            end_date_lte: Some("2026-01-02T00:00:00Z".into()),
            ..Default::default()
        };
        let query = filters.gantt_date_query();
        assert!(!query.is_empty());
        assert_eq!(
            detail::grid_summaries_key("etl", "run"),
            detail::grid_summaries_query_key("etl", "run", "")
        );
        assert_ne!(
            detail::grid_summaries_key("etl", "run"),
            detail::grid_summaries_query_key("etl", "run", &query)
        );
    }

    #[test]
    fn the_run_query_keeps_the_reference_window() {
        let filters = DetailFilters {
            state: Some("failed".into()),
            run_id: Some("etl".into()),
            run_after_gte: Some("2026-01-01T00:00:00Z".into()),
            ..Default::default()
        };
        let query = grid_runs_query(&filters, 20, 11);
        assert!(query.starts_with("limit=11&offset=20&order_by=-run_after"));
        assert!(query.contains("run_after_gte=2026-01-01T00%3A00%3A00Z"));
        assert!(query.contains("state=failed"));
        assert!(query.contains("run_id_prefix_pattern=etl"));
        assert!(!query.contains("start_date"));
    }

    #[test]
    fn structure_queries_drop_the_run_date_window() {
        let filters = DetailFilters {
            run_after_lte: Some("2026-01-01T00:00:00Z".into()),
            state: Some("success".into()),
            upstream: true,
            root: Some("extract".into()),
            depth: Some("2".into()),
            ..Default::default()
        };
        let query = grid_structure_query(&filters, 10);
        assert!(!query.contains("run_after_lte"));
        assert!(query.contains("state=success"));
        assert!(query.contains("upstream=true"));
        assert!(query.contains("root=extract"));
        assert!(query.contains("depth=2"));
    }

    #[test]
    fn graph_structure_queries_keep_only_the_task_stream() {
        let filters = DetailFilters {
            state: Some("success".into()),
            run_after_lte: Some("2026-01-01T00:00:00Z".into()),
            root: Some("extract".into()),
            upstream: true,
            depth: Some("2".into()),
            ..Default::default()
        };
        let query = graph_structure_query(&filters);
        assert!(query.contains("root=extract"));
        assert!(query.contains("include_upstream=true"));
        assert!(query.contains("depth=2"));
        assert!(!query.contains("include_downstream"));
        assert!(!query.contains("state="));
        assert!(!query.contains("run_after_lte"));

        let inactive = DetailFilters {
            root: Some("extract".into()),
            ..Default::default()
        };
        assert!(graph_structure_query(&inactive).is_empty());
    }

    #[test]
    fn filter_values_round_trip() {
        let filters = DetailFilters {
            run_id: Some("etl".into()),
            state: Some("failed".into()),
            run_after_gte: Some("2026-01-01".into()),
            run_after_lte: Some("2026-01-02".into()),
            ..Default::default()
        };
        let values = filter_values(&filters, false);
        let mut read = DetailFilters::default();
        apply_filter_values(&mut read, &values);
        assert_eq!(read.run_id.as_deref(), Some("etl"));
        assert_eq!(read.state.as_deref(), Some("failed"));
        assert_eq!(read.run_after_gte.as_deref(), Some("2026-01-01"));
        assert_eq!(read.run_after_lte.as_deref(), Some("2026-01-02"));
    }

    #[test]
    fn the_navigation_mode_follows_the_route_depth() {
        use airflow_ui_widgets::grid::NavigationMode;
        assert_eq!(navigation_mode(None, None), NavigationMode::TaskInstance);
        assert_eq!(navigation_mode(Some("run"), None), NavigationMode::Run);
        assert_eq!(navigation_mode(None, Some("task")), NavigationMode::Task);
        assert_eq!(
            navigation_mode(Some("run"), Some("task")),
            NavigationMode::TaskInstance
        );
    }

    #[test]
    fn group_ids_come_from_the_structure_tree() {
        let child = GridNode {
            id: "extract".into(),
            label: "extract".into(),
            children: None,
            is_mapped: None,
            is_loop: None,
            loop_max_iterations: None,
            loop_exit_task_id: None,
            loop_exit_criteria_doc: None,
            setup_teardown_type: None,
            doc_md: None,
        };
        let structure = vec![GridNode {
            id: "ingest".into(),
            label: "ingest".into(),
            children: Some(vec![child]),
            is_mapped: None,
            is_loop: None,
            loop_max_iterations: None,
            loop_exit_task_id: None,
            loop_exit_criteria_doc: None,
            setup_teardown_type: None,
            doc_md: None,
        }];
        assert_eq!(grid_group_ids(&structure), ["ingest"]);
    }
}
