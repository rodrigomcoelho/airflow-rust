//! Dioxus rendering of the run × task grid.
//!
//! Ports `layouts/Details/Grid/{Grid,Bar,GridTI,GridButton,TaskNames,
//! TaskInstancesColumn,GridPaginationButtons,RunTypeLegend,DurationAxis,DurationTick,
//! VersionIndicator}.tsx` from Apache Airflow 3.4.0. Every color is a kit semantic token, so
//! dark mode is the page's `.dark` class; the shell includes [`GRID_CSS`] once.
//!
//! TODO(FND-09 detail shell): wire the callbacks to the Dioxus router. The widget emits typed
//! selections and the reference path; the shell owns the route table and the URL state.

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use airflow_ui_api::dto::grid::{GridNode, GridRun, GridTISummaries, GridTaskInstanceSummary};
use dioxus::html::ModifiersInteraction;
use dioxus::html::geometry::PixelsVector2D;
use dioxus::html::input_data::MouseButton;
use dioxus::prelude::*;

use airflow_ui_kit::{RunTypeIcon, Time, render_duration};

use super::constants::{ROW_HEIGHT, TASK_BAR_HEIGHT_PX};
use super::model::{
    GridRunWithVersionFlags, GridTask, VersionIndicatorMode, aggregate_state, back_card_state,
    compute_pagination_state, estimate_task_name_column_width_px, flatten_nodes, max_run_duration,
    max_version_number, note_background, run_bar_height, runs_with_version_flags,
    scrollbar_spacer_width, sorted_state_entries,
};
use super::navigation::{
    GridNavigation, NavigationIndices, NavigationMode, build_path, grid_cell_id, indices_for,
    navigation_target, shortcut_direction, strip_execution_params, task_instance_path,
    task_link_search, task_row_id,
};
use super::scroll::ScrollRestore;
use super::strings::GridStrings;
use super::virtual_window::{ScrollMetrics, VirtualWindow, total_height, visible_window};

/// Grid stylesheet; the shell includes it once (it only defines static classes).
pub const GRID_CSS: &str = include_str!("../../assets/grid.css");

/// One user selection in the grid, forwarded to the detail shell.
#[derive(Debug, Clone, PartialEq)]
pub enum GridSelection {
    /// A run column: open the run page.
    Run {
        /// Run id.
        run_id: String,
    },
    /// A task-name row.
    Task {
        /// Task or group id.
        task_id: String,
        /// Whether the row is a group.
        is_group: bool,
    },
    /// A task-instance cell.
    TaskInstance {
        /// Run id.
        run_id: String,
        /// Task id.
        task_id: String,
        /// Whether the row is a group.
        is_group: bool,
        /// Whether the task/group is mapped.
        is_mapped: bool,
        /// Newest loop region, when the summary has one.
        latest_region_id: Option<String>,
        /// Newest loop region index.
        latest_region_index: Option<i32>,
    },
}

/// Crosshair hover state, also emitted to the shell so the Gantt can follow it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct GridHover {
    /// Hovered run column.
    pub run_id: Option<String>,
    /// Hovered task row.
    pub task_id: Option<String>,
}

/// Props for [`Grid`].
#[derive(Props, Clone, PartialEq)]
pub struct GridProps {
    /// Dag id, used in the reference links and DOM ids.
    pub dag_id: String,
    /// Run columns, newest first as the reference returns them (`-run_after`).
    pub runs: Vec<GridRun>,
    /// Task tree from `/ui/grid/structure`.
    pub structure: Vec<GridNode>,
    /// TI summaries keyed by run id, as they arrive from the NDJSON stream.
    #[props(default)]
    pub summaries: BTreeMap<String, GridTISummaries>,
    /// Expanded group ids.
    #[props(default)]
    pub open_group_ids: Vec<String>,
    /// Selected run id.
    #[props(default)]
    pub selected_run_id: Option<String>,
    /// Selected task id.
    #[props(default)]
    pub selected_task_id: Option<String>,
    /// Selected group id (takes precedence over the task id in the route).
    #[props(default)]
    pub selected_group_id: Option<String>,
    /// Navigation mode, derived by the shell from the current route.
    #[props(default)]
    pub mode: NavigationMode,
    /// Which version changes the header renders.
    #[props(default)]
    pub show_version_indicator: VersionIndicatorMode,
    /// `hasNewerRuns` from the pagination helper.
    #[props(default)]
    pub has_newer_runs: bool,
    /// `hasOlderRuns` from the pagination helper.
    #[props(default)]
    pub has_older_runs: bool,
    /// `latestNotVisible` from the pagination helper.
    #[props(default)]
    pub latest_not_visible: bool,
    /// Whether a page request is in flight (the pagination buttons' loading state).
    #[props(default)]
    pub loading: bool,
    /// Current query string, without the leading `?`.
    #[props(default)]
    pub search_params: String,
    /// A controlled scroll top (the shared Gantt scrollport); `None` uses the internal one.
    #[props(default)]
    pub scroll_top: Option<f64>,
    /// A controlled viewport height; `None` uses the internal `onscroll` metrics.
    #[props(default)]
    pub viewport_height: Option<f64>,
    /// Render beside the Gantt: the task-name column is sized from the flattened labels
    /// (`estimateTaskNameColumnWidthPx`) instead of growing to fill the viewport.
    #[props(default)]
    pub show_gantt: bool,
    /// Offset restored when the grid mounts (`useGridScrollRestore`).
    #[props(default)]
    pub initial_scroll_top: Option<f64>,
    /// Render only the visible row window. The detail shell keeps this on; SSR tests set it to
    /// false so a complete static grid can be asserted.
    #[props(default = true)]
    pub virtualize: bool,
    /// Locale for the labels; the shell passes the selected language.
    #[props(default = "en".to_string())]
    pub language: String,
    /// Timezone for the tooltip timestamps.
    #[props(default = "UTC".to_string())]
    pub timezone: String,
    /// Current map index of the route, for mapped-task links (`-1` when absent).
    #[props(default = "-1".to_string())]
    pub map_index: String,
    /// Called when the user selects a run, task or task instance.
    #[props(default)]
    pub on_select: Option<EventHandler<GridSelection>>,
    /// Called with the group id when its chevron is pressed.
    #[props(default)]
    pub on_toggle_group: Option<EventHandler<String>>,
    /// Called when a keyboard navigation produces a target.
    #[props(default)]
    pub on_navigate: Option<EventHandler<GridNavigation>>,
    /// Called when the crosshair changes so the Gantt can highlight the same row.
    #[props(default)]
    pub on_hover: Option<EventHandler<GridHover>>,
    /// Pager: previous (newer) page.
    #[props(default)]
    pub on_newer_runs: Option<EventHandler<()>>,
    /// Pager: next (older) page.
    #[props(default)]
    pub on_older_runs: Option<EventHandler<()>>,
    /// Pager: drop the `run_after_lte` ceiling and reset the offset.
    #[props(default)]
    pub on_jump_to_latest: Option<EventHandler<()>>,
    /// Called on scroll with the current metrics so the shell can store them.
    #[props(default)]
    pub on_scroll: Option<EventHandler<ScrollMetrics>>,
}

/// The run × task grid.
#[component]
pub fn Grid(props: GridProps) -> Element {
    let flattened = flatten_nodes(&props.structure, &props.open_group_ids);
    let rows = flattened.nodes;
    let strings = Rc::new(GridStrings::new(&props.language));
    let max = max_run_duration(&props.runs);
    let flags = runs_with_version_flags(&props.runs, props.show_version_indicator);
    let task_name_width = props
        .show_gantt
        .then(|| estimate_task_name_column_width_px(&rows));
    let mut internal = use_signal(ScrollMetrics::default);
    let mut hovered = use_signal(GridHover::default);

    let scroll_top = props.scroll_top.unwrap_or(internal.read().scroll_top);
    let viewport_height = props
        .viewport_height
        .unwrap_or(internal.read().client_height);
    let window = if props.virtualize {
        visible_window(
            rows.len(),
            scroll_top,
            viewport_height,
            props.scroll_top.is_some(),
        )
    } else {
        VirtualWindow::all(rows.len())
    };
    let spacer = scrollbar_spacer_width(props.has_newer_runs, props.latest_not_visible);
    let selected_run = props.selected_run_id.as_deref();
    let selected_task = props.selected_task_id.as_deref();
    let selected_group = props.selected_group_id.as_deref();
    let row_count = rows.len();
    let body_height = total_height(row_count);
    let current_indices = indices_for(
        &props.runs,
        &rows,
        selected_run,
        selected_task,
        selected_group,
    );
    let current_task = rows.get(current_indices.task_index).cloned();
    // `useNavigation` is disabled until the URL selects a run, task or group.
    let navigation_enabled = !props.dag_id.is_empty()
        && (selected_run.is_some() || selected_task.is_some() || selected_group.is_some());
    let on_select = props.on_select;
    let on_toggle_group = props.on_toggle_group;
    let on_hover = props.on_hover;
    let on_navigate = props.on_navigate;
    let on_scroll = props.on_scroll;
    let mode = props.mode;
    let navigation_runs = props.runs.clone();
    let navigation_rows = rows.clone();
    let key_dag_id = props.dag_id.clone();
    let key_map_index = props.map_index.clone();

    let handle_key = move |event: KeyboardEvent| {
        let key = event.key().to_string();
        if let Some(direction) = shortcut_direction(&key, event.modifiers().shift()) {
            if navigation_enabled
                && let Some(next) = super::navigation::next_indices(
                    mode,
                    current_indices,
                    direction,
                    navigation_runs.len(),
                    navigation_rows.len(),
                )
                && let Some(handler) = on_navigate
                && let Some(target) = navigation_target(
                    &key_dag_id,
                    mode,
                    &navigation_runs,
                    &navigation_rows,
                    next,
                    "/",
                    Some(&key_map_index),
                )
            {
                event.prevent_default();
                handler.call(target);
            }
            return;
        }
        if (key == " " || key == "Space" || key == "Spacebar")
            && let Some(task) = current_task.as_ref()
            && task.is_group
            && let Some(handler) = on_toggle_group
        {
            event.prevent_default();
            handler.call(task.id().to_string());
        }
    };

    let clear_hover = move |_| {
        if hovered().run_id.is_some() || hovered().task_id.is_some() {
            hovered.set(GridHover::default());
            if let Some(handler) = on_hover {
                handler.call(GridHover::default());
            }
        }
    };

    let on_scroll_handler = move |event: ScrollEvent| {
        let metrics = ScrollMetrics::new(event.scroll_top(), f64::from(event.client_height()));
        internal.set(metrics);
        if let Some(handler) = on_scroll {
            handler.call(metrics);
        }
    };

    // The virtualizer measures its scroll element on mount; without this the first client frame
    // would only know the overscan window until the user scrolls.
    let measure_viewport = props.scroll_top.is_none() && props.viewport_height.is_none();
    let initial = props.initial_scroll_top;
    let on_mounted = move |event: MountedEvent| {
        let data = event.data();
        spawn(async move {
            if measure_viewport && let Ok(rect) = data.get_client_rect().await {
                let scroll_top = internal.read().scroll_top;
                internal.set(ScrollMetrics::new(scroll_top, rect.height()));
            }
            if let Some(top) = initial {
                let _ = data
                    .scroll(PixelsVector2D::new(0.0, top), ScrollBehavior::Instant)
                    .await;
            }
        });
    };

    let rows_for_names = rows.clone();
    let window_for_names = window;
    let window_for_cells = window;
    let props_for_names = props.clone();
    let props_for_cells = props.clone();
    let props_for_pager = props.clone();
    let lines_for_bars = flags.clone();
    let strings_for_names = strings.clone();
    let strings_for_bars = strings.clone();
    let strings_for_cells = strings.clone();
    let strings_for_legend = strings.clone();
    let strings_for_pager = strings.clone();
    let names_style = task_name_width
        .map(|width| {
            format!(
                "width: {width}px; min-width: {width}px; max-width: {width}px; flex: 0 0 {width}px;"
            )
        })
        .unwrap_or_default();

    rsx! {
        div {
            class: "airflow-grid",
            class: if props.show_gantt { "airflow-grid--gantt" },
            tabindex: "0",
            onkeydown: handle_key,
            onpointerleave: clear_hover,
            div {
                class: "airflow-grid__scroller",
                onscroll: on_scroll_handler,
                onmounted: on_mounted,
                // Header
                div { class: "airflow-grid__header",
                    div {
                        class: "airflow-grid__names-header",
                        style: "{names_style}",
                        div {
                            class: "airflow-grid__duration-ticks",
                            style: "position: relative; height: 100px; display: flex; flex-direction: column-reverse;",
                            if !props.runs.is_empty() {
                                DurationTick { duration: max, bottom: 92.0, language: strings.language.clone() }
                                DurationTick { duration: max / 2.0, bottom: 46.0, language: strings.language.clone() }
                            }
                        }
                    }
                    div { class: "airflow-grid__runs-header",
                        div {
                            class: "airflow-grid__runs",
                            DurationAxis { top: 100.0 }
                            DurationAxis { top: 50.0 }
                            DurationAxis { top: 4.0 }
                            if !props.show_gantt {
                                div {
                                    class: "airflow-grid__spacer",
                                    style: "width: {spacer}px; min-width: {spacer}px;",
                                }
                            }
                            for flag in lines_for_bars.iter() {
                                RunBar {
                                    key: "{flag.run.run_id}",
                                    flag: flag.clone(),
                                    max,
                                    selected: selected_run == Some(flag.run.run_id.as_str()),
                                    hovered: hovered().run_id.as_deref() == Some(flag.run.run_id.as_str()),
                                    mode: props.show_version_indicator,
                                    dag_id: props_for_names.dag_id.clone(),
                                    search_params: props_for_names.search_params.clone(),
                                    strings: strings_for_bars.clone(),
                                    timezone: props.timezone.clone(),
                                    on_select,
                                }
                            }
                            PaginationButtons {
                                strings: strings_for_pager.clone(),
                                has_newer_runs: props_for_pager.has_newer_runs,
                                has_older_runs: props_for_pager.has_older_runs,
                                latest_not_visible: props_for_pager.latest_not_visible,
                                loading: props_for_pager.loading,
                                on_newer_runs: props_for_pager.on_newer_runs,
                                on_older_runs: props_for_pager.on_older_runs,
                                on_jump_to_latest: props_for_pager.on_jump_to_latest,
                            }
                            RunTypeLegend { strings: strings_for_legend }
                        }
                    }
                }
                // Body
                div {
                    class: "airflow-grid__body",
                    style: "height: {body_height}px;",
                    div {
                        class: "airflow-grid__names",
                        style: "{names_style}",
                        for index in window_for_names.range() {
                            if let Some(task) = rows_for_names.get(index) {
                                {
                                    let is_selected = selected_task == Some(task.id())
                                        || selected_group == Some(task.id());
                                    let summary = selected_run
                                        .and_then(|run_id| props_for_names.summaries.get(run_id));
                                    let search = task_link_search(
                                        &props_for_names.search_params,
                                        task.id(),
                                        summary,
                                    );
                                    let path = if task.is_group {
                                        format!("/dags/{}/tasks/group/{}", props_for_names.dag_id, task.id())
                                    } else {
                                        format!("/dags/{}/tasks/{}", props_for_names.dag_id, task.id())
                                    };
                                    rsx! {
                                        TaskNameRow {
                                            key: "{task.id()}",
                                            task: task.clone(),
                                            index,
                                            selected: is_selected,
                                            href: path,
                                            search,
                                            hovered: hovered().task_id.as_deref() == Some(task.id()),
                                            hovered_run: hovered().run_id.clone(),
                                            dag_id: props_for_names.dag_id.clone(),
                                            strings: strings_for_names.clone(),
                                            on_select,
                                            on_toggle_group,
                                            on_hover,
                                            on_select_group: selected_group.map(str::to_string),
                                        }
                                    }
                                }
                            }
                        }
                    }
                    div { class: "airflow-grid__columns",
                        if !props.show_gantt {
                            div {
                                class: "airflow-grid__spacer",
                                style: "width: {spacer}px; min-width: {spacer}px;",
                            }
                        }
                        for flag in flags.iter() {
                            {
                                let run = &flag.run;
                                let summary = props.summaries.get(&run.run_id);
                                let version_rows = version_change_rows(&rows, summary, props.show_version_indicator);
                                rsx! {
                                    TaskInstancesColumn {
                                        key: "{run.run_id}",
                                        run: run.clone(),
                                        rows: rows.clone(),
                                        window: window_for_cells,
                                        summary: summary.cloned(),
                                        selected_run: selected_run == Some(run.run_id.as_str()),
                                        selected_task: selected_task.map(str::to_string),
                                        selected_group: selected_group.map(str::to_string),
                                        version_rows,
                                        mode: props.show_version_indicator,
                                        map_index: props.map_index.clone(),
                                        dag_id: props_for_cells.dag_id.clone(),
                                        search_params: props_for_cells.search_params.clone(),
                                        strings: strings_for_cells.clone(),
                                        hovered: hovered().run_id.as_deref() == Some(run.run_id.as_str()),
                                        hovered_task: hovered().task_id.clone(),
                                        on_select,
                                        on_hover,
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// A deterministic CSS tooltip.
///
/// The kit `Tooltip` (dioxus-primitives) generates a random id per instance, which makes the SSR
/// output non-deterministic and risks a hydration mismatch; the grid renders instead a hidden
/// content node with an id derived from the run/task and shows it on hover or focus. The visual
/// recipe is the kit tooltip (inverted surface, 4/10 padding, radius 4, 12/16 medium text).
#[component]
fn GridTooltip(
    id: String,
    #[props(default = true)] below: bool,
    /// The reference mounts the tooltip content only while it is open; a hidden but mounted node
    /// would add its text and test ids to the parity snapshot.
    #[props(default = false)]
    open: bool,
    content: Element,
    children: Element,
) -> Element {
    rsx! {
        span {
            class: "airflow-grid__tip-root",
            "aria-describedby": open.then(|| id.clone()),
            {children}
            if open {
                span {
                    class: "airflow-grid__tip-content",
                    id: "{id}",
                    role: "tooltip",
                    "data-side": if below { "bottom" } else { "top" },
                    {content}
                }
            }
        }
    }
}

#[component]
fn DurationAxis(top: f64) -> Element {
    rsx! {
        div { class: "airflow-grid__axis", style: "top: {top}px;" }
    }
}

#[component]
fn DurationTick(duration: f64, bottom: f64, language: String) -> Element {
    let text = render_duration(Some(duration), &language).unwrap_or_default();
    // The reference tick is a Chakra `Text` (`<p>`): its block boxes are what `innerText` reads
    // as the blank separator line around each label.
    rsx! {
        p { class: "airflow-grid__tick", style: "bottom: {bottom}px;", "{text}" }
    }
}

#[component]
fn RunBar(
    flag: GridRunWithVersionFlags,
    max: f64,
    selected: bool,
    hovered: bool,
    mode: VersionIndicatorMode,
    dag_id: String,
    search_params: String,
    strings: Rc<GridStrings>,
    timezone: String,
    #[props(default)] on_select: Option<EventHandler<GridSelection>>,
) -> Element {
    let run = flag.run.clone();
    let height = run_bar_height(run.duration, max);
    let palette = run.state.as_deref().unwrap_or("none");
    let state_label = strings.state(run.state.as_deref());
    let duration = render_duration(Some(run.duration), &strings.language).unwrap_or_default();
    let background = note_background(run.has_note, palette)
        .unwrap_or_else(|| format!("var(--chakra-colors-{palette}-solid)"));
    let run_id = run.run_id.clone();
    let click = move |event: MouseEvent| {
        if let Some(handler) = on_select {
            event.prevent_default();
            handler.call(GridSelection::Run {
                run_id: run_id.clone(),
            });
        }
    };
    let search = strip_execution_params(&search_params);
    let href = if search.is_empty() {
        format!("/dags/{dag_id}/runs/{}", run.run_id)
    } else {
        format!("/dags/{dag_id}/runs/{}?{search}", run.run_id)
    };
    let tooltip = rsx! {
        div { class: "airflow-grid__tooltip",
            div { Time { datetime: run.run_after.clone(), timezone: timezone.clone() } }
            div { "{strings.run_id}: {run.run_id}" }
            div { "{strings.state}: {state_label}" }
            div { "{strings.duration}: {duration}" }
        }
    };
    rsx! {
        div {
            class: "airflow-grid__bar",
            class: if hovered { "grid-hover-col" },
            "data-run-id": "{run.run_id}",
            "data-selected": "{selected}",
            if flag.is_bundle_version_change && mode.shows_bundle_version() {
                span {
                    class: "airflow-grid__version-bundle",
                    title: "{strings.bundle_version}: {run.dag_versions.last().and_then(|v| v.bundle_version.clone()).unwrap_or_default()}",
                    {super::icons::git_commit(Some(15))}
                }
            }
            if flag.is_dag_version_change && mode.shows_dag_version() {
                div {
                    class: "airflow-grid__version-dag",
                    title: "v{max_version_number(&run).unwrap_or_default()}",
                    div { class: "airflow-grid__version-dag-line" }
                    div { class: "airflow-grid__version-dag-dot" }
                }
            }
            GridTooltip {
                id: "grid-run-tip-{run.run_id}",
                open: hovered,
                content: tooltip,
                a {
                    class: "airflow-grid__bar-button",
                    href: airflow_ui_api::with_base(&href),
                    onclick: click,
                    div {
                        class: "airflow-grid__bar-fill",
                        style: "height: {height}px; background: {background};",
                        if run.run_type != "scheduled" {
                            RunTypeIcon { run_type: airflow_ui_kit::RunType::from_api(&run.run_type), size: 10 }
                        }
                    }
                }
            }
        }
    }
}

#[component]
fn PaginationButtons(
    strings: Rc<GridStrings>,
    has_newer_runs: bool,
    has_older_runs: bool,
    latest_not_visible: bool,
    loading: bool,
    #[props(default)] on_newer_runs: Option<EventHandler<()>>,
    #[props(default)] on_older_runs: Option<EventHandler<()>>,
    #[props(default)] on_jump_to_latest: Option<EventHandler<()>>,
) -> Element {
    let disabled = loading;
    rsx! {
        if latest_not_visible || has_newer_runs {
            if latest_not_visible {
                button {
                    class: "airflow-grid__pager airflow-grid__pager--reset",
                    r#type: "button",
                    "aria-label": "{strings.reset_to_latest}",
                    title: "{strings.reset_to_latest}",
                    disabled,
                    onclick: move |_| {
                        if let Some(handler) = on_jump_to_latest {
                            handler.call(());
                        }
                    },
                    {super::icons::chevrons_right(Some(12))}
                }
            }
            if has_newer_runs {
                button {
                    class: "airflow-grid__pager airflow-grid__pager--newer",
                    r#type: "button",
                    "aria-label": "{strings.newer_runs}",
                    title: "{strings.newer_runs}",
                    disabled,
                    onclick: move |_| {
                        if let Some(handler) = on_newer_runs {
                            handler.call(());
                        }
                    },
                    {super::icons::chevron_right(Some(12))}
                }
            }
        }
        if has_older_runs {
            button {
                class: "airflow-grid__pager airflow-grid__pager--older",
                r#type: "button",
                "aria-label": "{strings.older_runs}",
                title: "{strings.older_runs}",
                disabled,
                onclick: move |_| {
                    if let Some(handler) = on_older_runs {
                        handler.call(());
                    }
                },
                {super::icons::chevron_left(Some(12))}
            }
        }
    }
}

#[component]
fn RunTypeLegend(strings: Rc<GridStrings>) -> Element {
    let legend = strings.legend();
    let mut open = use_signal(|| false);
    rsx! {
        GridTooltip {
            id: "grid-run-type-legend",
            below: false,
            open: open(),
            content: rsx! {
                div { class: "airflow-grid__legend-panel",
                    div { class: "airflow-grid__legend-title", "{strings.run_type_legend}" }
                    for (run_type, label) in legend {
                        div { class: "airflow-grid__legend-row", key: "{run_type}",
                            if run_type == "scheduled" {
                                span { class: "airflow-grid__legend-spacer" }
                            } else {
                                RunTypeIcon { run_type: airflow_ui_kit::RunType::from_api(&run_type) }
                            }
                            span { "{label}" }
                        }
                    }
                }
            },
            button {
                class: "airflow-grid__legend",
                r#type: "button",
                "aria-label": "{strings.run_type_legend}",
                onpointerenter: move |_| open.set(true),
                onpointerleave: move |_| open.set(false),
                onfocus: move |_| open.set(true),
                onblur: move |_| open.set(false),
                {super::icons::info(Some(14))}
            }
        }
    }
}

/// `TaskName.tsx` `MiddleTruncatedLabel`: keep the tail when the label is longer than 24 chars.
fn split_task_label(label: &str) -> (&str, Option<&str>) {
    const TAIL_LENGTH: usize = 12;
    let count = label.chars().count();
    if count <= TAIL_LENGTH * 2 {
        return (label, None);
    }
    let split = label
        .char_indices()
        .nth(count - TAIL_LENGTH)
        .map_or(label.len(), |(index, _)| index);
    (&label[..split], Some(&label[split..]))
}

#[component]
#[allow(clippy::too_many_arguments)]
fn TaskNameRow(
    task: GridTask,
    index: usize,
    selected: bool,
    href: String,
    search: String,
    hovered: bool,
    #[props(default)] hovered_run: Option<String>,
    dag_id: String,
    strings: Rc<GridStrings>,
    #[props(default)] on_select: Option<EventHandler<GridSelection>>,
    #[props(default)] on_toggle_group: Option<EventHandler<String>>,
    #[props(default)] on_hover: Option<EventHandler<GridHover>>,
    #[props(default)] on_select_group: Option<String>,
) -> Element {
    let _ = dag_id;
    let task_id = task.id().to_string();
    let is_group = task.is_group;
    let selected_group = on_select_group;
    let click_task_id = task_id.clone();
    let click_group = is_group;
    let click_is_selected_group = selected_group.as_deref() == Some(task_id.as_str());
    let chevron_id = task_id.clone();
    let hover_task_id = task_id.clone();
    let click_toggle_id = task_id.clone();
    let click = move |event: MouseEvent| {
        if event.trigger_button() != Some(MouseButton::Primary) {
            return;
        }
        if let Some(handler) = on_select {
            event.prevent_default();
            handler.call(GridSelection::Task {
                task_id: click_task_id.clone(),
                is_group: click_group,
            });
        }
        if click_group
            && click_is_selected_group
            && let Some(handler) = on_toggle_group
        {
            handler.call(click_toggle_id.clone());
        }
    };
    let enter = move |_| {
        if let Some(handler) = on_hover {
            handler.call(GridHover {
                run_id: hovered_run.clone(),
                task_id: Some(hover_task_id.clone()),
            });
        }
    };
    let indent = super::model::row_indent_px(task.depth);
    let mapped = task.is_mapped();
    let is_loop = task.node.is_loop.unwrap_or(false);
    let setup = task.node.setup_teardown_type;
    let row_href = if search.is_empty() {
        href
    } else {
        format!("{href}?{search}")
    };
    let raw_label = task.label();
    let (label_head, label_tail) = split_task_label(raw_label);
    let label = || {
        rsx! {
            span {
                class: "airflow-grid__row-label",
                style: "padding-left: {indent}px;",
                title: raw_label,
                span { class: "airflow-grid__row-label-text", "{label_head}" }
                if let Some(tail) = label_tail {
                    span { class: "airflow-grid__row-label-tail", "{tail}" }
                }
                if is_group && is_loop {
                    span { class: "airflow-grid__row-icon",
                        {super::icons::loop_icon(Some(14))}
                    }
                }
                if mapped {
                    span { class: "airflow-grid__row-label-suffix", " [ ]" }
                }
                if !is_group
                    && let Some(kind) = setup
                {
                    span { class: "airflow-grid__row-icon",
                        {super::icons::setup_arrow(Some(15), kind == airflow_ui_api::dto::grid::SetupTeardownType::Teardown)}
                    }
                }
            }
        }
    };
    rsx! {
        div {
            class: "airflow-grid__row",
            class: if hovered { "grid-hover-row" },
            style: format!(
                "top: 0; transform: translateY({}px);",
                index as f64 * ROW_HEIGHT
            ),
            "data-node-id": "{task_id}",
            "data-task-id": "{task_id}",
            "data-selected": "{selected}",
            "data-group": "{is_group}",
            "data-first": "{index == 0}",
            "data-testid": "task-{task_id}",
            id: task_row_id(&task_id),
            onpointerenter: enter,
            a {
                class: if is_group { "airflow-grid__row-link airflow-grid__row-link--group" } else { "airflow-grid__row-link" },
                href: airflow_ui_api::with_base(&row_href),
                "data-testid": "{task_id}",
                "data-group-id": if is_group { Some(task_id.clone()) },
                onclick: click,
                if is_group {
                    div { class: "airflow-grid__row-group",
                        {label()}
                        button {
                            class: "airflow-grid__group-toggle",
                            r#type: "button",
                            "data-open": "{task.is_open}",
                            "aria-label": "{strings.toggle_group}",
                            onclick: move |event| {
                                event.prevent_default();
                                event.stop_propagation();
                                if let Some(handler) = on_toggle_group {
                                    handler.call(chevron_id.clone());
                                }
                            },
                            {super::icons::chevron_up(Some(16))}
                        }
                    }
                } else {
                    {label()}
                }
            }
        }
    }
}

#[component]
#[allow(clippy::too_many_arguments)]
fn TaskInstancesColumn(
    run: GridRun,
    rows: Vec<GridTask>,
    window: VirtualWindow,
    summary: Option<GridTISummaries>,
    selected_run: bool,
    #[props(default)] selected_task: Option<String>,
    #[props(default)] selected_group: Option<String>,
    version_rows: BTreeSet<usize>,
    mode: VersionIndicatorMode,
    map_index: String,
    dag_id: String,
    search_params: String,
    strings: Rc<GridStrings>,
    hovered: bool,
    #[props(default)] hovered_task: Option<String>,
    #[props(default)] on_select: Option<EventHandler<GridSelection>>,
    #[props(default)] on_hover: Option<EventHandler<GridHover>>,
) -> Element {
    let run_id = run.run_id.clone();
    let enter = {
        let run_id = run_id.clone();
        let hovered_task = hovered_task.clone();
        move |_| {
            if let Some(handler) = on_hover {
                handler.call(GridHover {
                    run_id: Some(run_id.clone()),
                    task_id: hovered_task.clone(),
                });
            }
        }
    };
    rsx! {
        div {
            class: "airflow-grid__column",
            class: if hovered { "grid-hover-col" },
            "data-run-id": "{run.run_id}",
            "data-selected": "{selected_run}",
            onpointerenter: enter,
            for index in window.range() {
                if let Some(task) = rows.get(index) {
                    {
                        let summary_for_task = summary
                            .as_ref()
                            .and_then(|summary| summary.task_instances.iter().find(|ti| ti.task_id == task.id()));
                        let row_selected = selected_task.as_deref() == Some(task.id())
                            || selected_group.as_deref() == Some(task.id());
                        let instance_selected = selected_run && row_selected;
                        let search = task_link_search(&search_params, task.id(), summary.as_ref());
                        rsx! {
                            TaskCell {
                                key: "{task.id()}",
                                index,
                                task: task.clone(),
                                summary: summary_for_task.cloned(),
                                row_selected,
                                instance_selected,
                                version_change: version_rows.contains(&index),
                                mode,
                                map_index: map_index.clone(),
                                dag_id: dag_id.clone(),
                                run_id: run_id.clone(),
                                search,
                                strings: strings.clone(),
                                hovered_run: hovered,
                                hovered_task: hovered_task.as_deref() == Some(task.id()),
                                on_select,
                                on_hover,
                            }
                        }
                    }
                }
            }
        }
    }
}

#[component]
#[allow(clippy::too_many_arguments)]
fn TaskCell(
    index: usize,
    task: GridTask,
    summary: Option<GridTaskInstanceSummary>,
    row_selected: bool,
    instance_selected: bool,
    version_change: bool,
    mode: VersionIndicatorMode,
    map_index: String,
    dag_id: String,
    run_id: String,
    search: String,
    strings: Rc<GridStrings>,
    hovered_run: bool,
    hovered_task: bool,
    #[props(default)] on_select: Option<EventHandler<GridSelection>>,
    #[props(default)] on_hover: Option<EventHandler<GridHover>>,
) -> Element {
    let task_id = task.id().to_string();
    let is_group = task.is_group;
    let is_mapped = task.is_mapped();
    let enter = {
        let run_id = run_id.clone();
        let task_id = task_id.clone();
        move |_| {
            if let Some(handler) = on_hover {
                handler.call(GridHover {
                    run_id: Some(run_id.clone()),
                    task_id: Some(task_id.clone()),
                });
            }
        }
    };
    let Some(summary) = summary else {
        return rsx! {
            div {
                class: "airflow-grid__cell",
                class: if hovered_run { "grid-hover-col" },
                class: if hovered_task { "grid-hover-row" },
                style: format!("top: {}px;", index as f64 * ROW_HEIGHT),
                "data-first": "{index == 0}",
                "data-run-id": "{run_id}",
                "data-task-id": "{task_id}",
                onpointerenter: enter,
            }
        };
    };
    let front_state = summary.state.as_deref().unwrap_or("none");
    let stacked = is_mapped || is_group;
    let back_state = if stacked {
        // A mapped task stacks its instances even when they all share the state, so the card
        // keeps the reference's double shadow; a group only stacks a different back state.
        back_card_state(Some(front_state), summary.child_states.as_ref())
            .or_else(|| is_mapped.then(|| front_state.to_string()))
    } else {
        None
    };
    let badge_size = if stacked {
        TASK_BAR_HEIGHT_PX - 1.0
    } else {
        TASK_BAR_HEIGHT_PX
    };
    let note = note_background(summary.has_note, front_state);
    let shadow = back_state.as_ref().map_or_else(String::new, |state| {
        format!(
            "0.5px 0.5px 0 0 var(--chakra-colors-bg), 2.5px 2.5px 0 0 var(--chakra-colors-{state}-solid)"
        )
    });
    let state_label = strings.state(summary.state.as_deref());
    let duration = render_duration(
        summary
            .min_start_date
            .as_deref()
            .zip(summary.max_end_date.as_deref())
            .and_then(|(start, end)| {
                let start = chrono::DateTime::parse_from_rfc3339(start).ok()?;
                let end = chrono::DateTime::parse_from_rfc3339(end).ok()?;
                Some((end - start).num_milliseconds() as f64 / 1000.0)
            }),
        &strings.language,
    )
    .unwrap_or_default();
    let entries = sorted_state_entries(summary.child_states.as_ref());
    let click_task = task_id.clone();
    let click_run = run_id.clone();
    let click_group = is_group;
    let click_mapped = is_mapped;
    let click_region = summary.latest_region_id.clone();
    let click_region_index = summary.latest_region_index;
    let click = move |event: MouseEvent| {
        if let Some(handler) = on_select {
            event.prevent_default();
            handler.call(GridSelection::TaskInstance {
                run_id: click_run.clone(),
                task_id: click_task.clone(),
                is_group: click_group,
                is_mapped: click_mapped,
                latest_region_id: click_region.clone(),
                latest_region_index: click_region_index,
            });
        }
    };
    // `GridTI.tsx:70-79`: a cell without a Dag version links to the task page, not to a
    // task-instance URL the route table cannot resolve.
    let path = if summary.dag_version_number.is_some() {
        task_instance_path(
            "/", &dag_id, &run_id, &task_id, is_group, is_mapped, &map_index,
        )
    } else {
        format!(
            "/dags/{dag_id}/tasks/{}{task_id}",
            if is_group { "group/" } else { "" }
        )
    };
    let href = if search.is_empty() {
        path
    } else {
        format!("{path}?{search}")
    };
    let loop_max = task.node.loop_max_iterations;
    let tooltip = rsx! {
        div { class: "airflow-grid__tooltip",
            div { "{strings.task_id}: {task_id}" }
            div { "{strings.state}: {state_label}" }
            div { "{strings.run_id}: {run_id}" }
            if let Some(count) = summary.loop_iterations_count {
                div {
                    "{strings.loop_iterations}: {count}"
                    if let Some(max) = loop_max {
                        "/{max}"
                    }
                }
            }
            if let Some(start) = summary.min_start_date.clone() {
                div { "{strings.start_date}: " Time { datetime: Some(start) } }
            }
            if let Some(end) = summary.max_end_date.clone() {
                div { "{strings.end_date}: " Time { datetime: Some(end) } }
            }
            if !duration.is_empty() {
                div { "{strings.duration}: {duration}" }
            }
            if front_state == "up_for_retry"
                && let Some(retry) = summary.retry_at.clone()
            {
                div { "{strings.retry_at}: " Time { datetime: Some(retry) } }
            }
            for (state, count) in entries {
                div { class: "airflow-grid__tooltip-state",
                    span {
                        class: "airflow-grid__tooltip-swatch",
                        style: "background: var(--chakra-colors-{state}-solid);",
                    }
                    span { "{count} {strings.state(Some(state.as_str()))}" }
                }
            }
        }
    };
    rsx! {
        div {
            class: "airflow-grid__cell",
            class: if hovered_run { "grid-hover-col" },
            class: if hovered_task { "grid-hover-row" },
            style: format!(
                "top: 0; transform: translateY({}px);",
                index as f64 * ROW_HEIGHT
            ),
            "data-first": "{index == 0}",
            "data-run-id": "{run_id}",
            "data-task-id": "{task_id}",
            "data-selected": "{row_selected}",
            onpointerenter: enter,
            if version_change && mode.shows_dag_version() {
                div {
                    class: "airflow-grid__version-row",
                    "aria-label": "Version {summary.dag_version_number.unwrap_or_default()} indicator",
                    title: "v{summary.dag_version_number.unwrap_or_default()}",
                }
            }
            div { class: "airflow-grid__cell-inner",
                GridTooltip {
                    id: "grid-tip-{run_id}-{task_id}",
                    open: hovered_run && hovered_task,
                    content: tooltip,
                    // The reference puts the 2.5 px stack padding on the frame *outside* the link,
                    // so the link measures the 13 px badge (a group) or the 14 px badge (a task).
                    span {
                        class: "airflow-grid__badge-frame",
                        class: if stacked { "airflow-grid__badge-frame--stacked" },
                        a {
                            class: "airflow-grid__cell-link",
                            href: airflow_ui_api::with_base(&href),
                            id: grid_cell_id(&run_id, &task_id),
                            "data-testid": "grid-{run_id}-{task_id}",
                            onclick: click,
                            div {
                                class: "airflow-grid__badge",
                                "data-testid": "task-state-badge",
                                "data-selected": "{instance_selected}",
                                "data-note": "{note.is_some()}",
                                style: format!(
                                    "width: {badge_size}px; height: {badge_size}px; background: var(--chakra-colors-{front_state}-solid); {}",
                                    note.map(|gradient| format!("background: {gradient};")).unwrap_or_default()
                                        + if shadow.is_empty() { "" } else { "box-shadow: " }
                                        + &shadow
                                ),
                                airflow_ui_kit::StateIcon {
                                    state: airflow_ui_kit::TaskState::from_api(front_state),
                                    size: 10,
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Rows where the Dag version changes between two consecutive task cells.
///
/// Ports `TaskInstancesColumn.tsx:92-116`: only when the run mixes versions and the indicator
/// includes Dag versions; the first row never carries the line.
fn version_change_rows(
    rows: &[GridTask],
    summary: Option<&GridTISummaries>,
    mode: VersionIndicatorMode,
) -> BTreeSet<usize> {
    if !mode.shows_dag_version() {
        return BTreeSet::new();
    }
    let Some(summary) = summary else {
        return BTreeSet::new();
    };
    let versions: BTreeMap<&str, Option<i32>> = summary
        .task_instances
        .iter()
        .map(|ti| (ti.task_id.as_str(), ti.dag_version_number))
        .collect();
    let distinct: BTreeSet<i32> = versions.values().flatten().copied().collect();
    if distinct.len() <= 1 {
        return BTreeSet::new();
    }
    let mut changes = BTreeSet::new();
    for index in 1..rows.len() {
        let previous_id = rows[index - 1].id();
        let current_id = rows[index].id();
        // `TaskInstancesColumn.tsx:126-129`: both cells must exist; only then does a differing
        // version (including one side missing a version) draw the line.
        if versions.contains_key(previous_id) && versions.contains_key(current_id) {
            let previous = versions[previous_id];
            let current = versions[current_id];
            if previous != current {
                changes.insert(index);
            }
        }
    }
    changes
}

/// Computes the pagination flags for a fetched page, exposed for the shell.
pub fn pagination_for_page(
    runs: Option<&[GridRun]>,
    latest_run_id: Option<&str>,
    limit: usize,
    offset: usize,
) -> super::model::PaginationState {
    compute_pagination_state(runs, latest_run_id, limit, offset)
}

/// The scroll restore helper re-exported for the detail shell.
pub fn scroll_restore() -> ScrollRestore {
    ScrollRestore::new()
}

/// The current indices for the selected ids, exposed for the shell's own keyboard binding.
pub fn navigation_indices(
    runs: &[GridRun],
    rows: &[GridTask],
    run_id: Option<&str>,
    task_id: Option<&str>,
    group_id: Option<&str>,
) -> NavigationIndices {
    indices_for(runs, rows, run_id, task_id, group_id)
}

/// The reference path for the selected mode.
pub fn selection_path(
    dag_id: &str,
    mode: NavigationMode,
    run: &GridRun,
    task: &GridTask,
    pathname: &str,
    map_index: &str,
) -> String {
    build_path(dag_id, mode, run, task, pathname, map_index)
}

/// The aggregate state of a summary, exposed for the shell's header.
pub fn summary_state(summary: &GridTaskInstanceSummary) -> Option<String> {
    summary
        .child_states
        .as_ref()
        .and_then(aggregate_state)
        .or_else(|| summary.state.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: &str, children: Option<Vec<GridNode>>) -> GridNode {
        GridNode {
            id: id.into(),
            label: id.into(),
            children,
            is_mapped: None,
            is_loop: None,
            loop_max_iterations: None,
            loop_exit_task_id: None,
            loop_exit_criteria_doc: None,
            setup_teardown_type: None,
            doc_md: None,
        }
    }

    fn task(id: &str) -> GridTask {
        GridTask {
            node: node(id, None),
            depth: 0,
            is_group: false,
            is_open: false,
        }
    }

    #[test]
    fn version_rows_need_a_mixed_run_and_a_change() {
        use airflow_ui_api::dto::grid::{GridTISummaries, GridTaskInstanceSummary};
        let rows = vec![task("a"), task("b"), task("c")];
        let summary = GridTISummaries {
            run_id: "r".into(),
            dag_id: "d".into(),
            task_instances: vec![
                GridTaskInstanceSummary {
                    task_id: "a".into(),
                    task_display_name: "a".into(),
                    state: None,
                    child_states: None,
                    min_start_date: None,
                    max_end_date: None,
                    dag_version_number: Some(1),
                    has_note: false,
                    loop_iterations_count: None,
                    latest_region_id: None,
                    latest_region_index: None,
                    retry_at: None,
                },
                GridTaskInstanceSummary {
                    task_id: "b".into(),
                    task_display_name: "b".into(),
                    state: None,
                    child_states: None,
                    min_start_date: None,
                    max_end_date: None,
                    dag_version_number: Some(2),
                    has_note: false,
                    loop_iterations_count: None,
                    latest_region_id: None,
                    latest_region_index: None,
                    retry_at: None,
                },
                GridTaskInstanceSummary {
                    task_id: "c".into(),
                    task_display_name: "c".into(),
                    state: None,
                    child_states: None,
                    min_start_date: None,
                    max_end_date: None,
                    dag_version_number: Some(1),
                    has_note: false,
                    loop_iterations_count: None,
                    latest_region_id: None,
                    latest_region_index: None,
                    retry_at: None,
                },
            ],
        };
        let changes = version_change_rows(&rows, Some(&summary), VersionIndicatorMode::All);
        assert_eq!(changes, BTreeSet::from([1, 2]));
        assert!(version_change_rows(&rows, Some(&summary), VersionIndicatorMode::None).is_empty());
    }
}
