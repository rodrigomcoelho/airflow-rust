//! `DetailsLayout`'s presentational shell: header, split, tabs and slots.
//!
//! Ports `layouts/Details/DetailsLayout.tsx` (Apache Airflow 3.4.0) minus the data hooks, which
//! live in [`super::DetailsLayout`]. The split uses the arithmetic in [`super::split`] instead of
//! `react-resizable-panels` (`docs/research/ui-visual-parity.md:374`); the handle is pointer- and
//! keyboard-resizable and exposes the same two panels.
//!
//! Faithful details: the header puts the Dag status chip ahead of the breadcrumb, pause and trigger
//! on the right; the collapsed state removes the right pane and leaves a re-open chevron at the
//! edge; the right pane renders the page header, a progress bar, the tab strip and the tab content
//! in that order; the main pane owns the panel chrome and the grid/graph/gantt content.

use dioxus::prelude::*;

use airflow_ui_kit::{ApiError, ErrorAlert};

use super::breadcrumb::{Breadcrumb, BreadcrumbLabels, SwitchOption};
use super::model::{CrumbInput, DagView, DetailDag, DetailRun, NavTab};
use super::pause::{PauseLabels, TogglePause};
use super::split::{
    default_left_percent, keyboard_left_percent, min_left_percent, next_left_percent,
};
use super::tabs::NavTabs;
use super::trigger::{TriggerDagButton, TriggerLabels};

/// Every translated string the layout chrome needs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LayoutLabels {
    pub breadcrumb: BreadcrumbLabels,
    pub pause: PauseLabels,
    pub trigger: TriggerLabels,
    pub status_deactivated: String,
    pub show_details_panel: String,
    pub collapse_details_panel: String,
}

/// The presentational detail shell. Every data point arrives as a prop so SSR tests and the
/// gallery can render it without a query client or a server.
#[component]
pub fn DetailLayoutView(
    dag: DetailDag,
    #[props(default)] run: Option<DetailRun>,
    breadcrumb: CrumbInput,
    tabs: Vec<NavTab>,
    current_path: String,
    #[props(default)] current_search: String,
    view: DagView,
    #[props(default)] loading: bool,
    #[props(default)] pause_pending: bool,
    #[props(default)] error: Option<ApiError>,
    labels: LayoutLabels,
    #[props(default)] dag_options: Vec<SwitchOption>,
    #[props(default)] run_options: Vec<SwitchOption>,
    #[props(default)] map_options: Vec<SwitchOption>,
    #[props(default)] require_confirmation: bool,
    #[props(default = true)] show_actions: bool,
    #[props(default)] rtl: bool,
    #[props(default)] timezone: String,
    #[props(default)] header: Option<Element>,
    #[props(default)] panel: Option<Element>,
    children: Element,
    on_pause_change: EventHandler<String>,
    on_triggered: EventHandler<String>,
    on_navigate: EventHandler<String>,
) -> Element {
    let has_run = run.is_some();
    let mut left = use_signal(|| default_left_percent(view, has_run));
    let mut collapsed = use_signal(|| false);
    let mut width = use_signal(|| 1_000.0_f64);
    let mut dragging = use_signal(|| None::<f64>);
    let effect_view = view;
    let effect_has_run = has_run;
    use_effect(use_reactive(
        (&effect_view, &effect_has_run),
        move |(view, has_run)| {
            left.set(default_left_percent(view, has_run));
        },
    ));
    let left_value = left();
    let trigger_disabled = dag
        .allowed_run_types
        .as_ref()
        .is_some_and(|types| !types.iter().any(|kind| kind == "manual"));
    let crumbs = super::model::build_crumbs(&breadcrumb, &labels.breadcrumb.crumb);
    let panel_style = if collapsed() {
        "flex-basis:100%".to_string()
    } else {
        // `react-resizable-panels`: the handle is outside the resizable space, so 20% is 20% of
        // the group minus the 4 px handle.
        format!("flex-basis:calc((100% - 4px) * {left_value} / 100)")
    };
    rsx! {
        div {
            class: "detail-layout",
            "data-view": view.as_str(),
            div { class: "detail-header",
                div { class: "detail-header__left",
                    if dag.is_stale || error.is_some() {
                        span {
                            class: "detail-status-chip",
                            title: error.as_ref().map(|error| error.message.clone()).unwrap_or_else(|| labels.status_deactivated.clone()),
                            {warning_icon()}
                            {
                                error
                                    .as_ref()
                                    .map(|error| error.message.clone())
                                    .unwrap_or_else(|| labels.status_deactivated.clone())
                            }
                        }
                    }
                    Breadcrumb {
                        crumbs,
                        labels: labels.breadcrumb.clone(),
                        dag_options,
                        run_options,
                        map_options,
                        on_navigate,
                    }
                }
                div { class: "detail-header__right",
                    if show_actions && !dag.is_stale {
                        TogglePause {
                            dag_display_name: dag.dag_display_name.clone(),
                            scheduling_state: dag.scheduling_state.clone(),
                            has_unfinished_runs: dag.has_unfinished_runs,
                            require_confirmation,
                            is_pending: pause_pending,
                            labels: labels.pause.clone(),
                            on_change: move |state| on_pause_change.call(state),
                        }
                    }
                    if show_actions {
                        TriggerDagButton {
                            dag_id: dag.dag_id.clone(),
                            dag_display_name: dag.dag_display_name.clone(),
                            allowed_run_types: dag.allowed_run_types.clone(),
                            is_paused: dag.is_paused,
                            has_schedule: dag.timetable_summary.is_some(),
                            is_partitioned: dag.timetable_partitioned,
                            is_backfillable: dag.is_backfillable,
                            max_active_runs: dag.max_active_runs,
                            start_date: dag.start_date.clone(),
                            end_date: dag.end_date.clone(),
                            default_conf: dag.default_conf(),
                            selected_run_conf: run.as_ref().filter(|run| run.has_conf()).and_then(|run| run.conf.clone()),
                            timezone: timezone.clone(),
                            labels: labels.trigger.clone(),
                            on_triggered,
                            disabled_title: trigger_disabled.then(|| labels.trigger.manual_run_denied.clone()),
                        }
                    }
                }
            }
            if let Some(error) = error {
                ErrorAlert { error: Some(error) }
            }
            div {
                class: "detail-split",
                onmounted: move |event: Event<MountedData>| {
                    let mounted = event.data();
                    spawn(async move {
                        if let Ok(rect) = mounted.get_client_rect().await {
                            width.set(rect.size.width);
                        }
                    });
                },
                onpointermove: move |event: PointerEvent| {
                    let Some(last) = dragging() else {
                        return;
                    };
                    let x = event.client_coordinates().x;
                    let delta = x - last;
                    let next = next_left_percent(left_value_current(&left), delta, width(), rtl, view, has_run);
                    left.set(next);
                    dragging.set(Some(x));
                },
                onpointerup: move |_| dragging.set(None),
                onpointerleave: move |_| dragging.set(None),
                div {
                    class: "detail-split__main",
                    "data-testid": "main-panel",
                    style: "{panel_style}",
                    div { class: "detail-split__main-scroll",
                        if let Some(panel) = panel {
                            {panel}
                        }
                    }
                }
                if !collapsed() {
                    div {
                        class: "detail-split__handle",
                        role: "separator",
                        "aria-orientation": "vertical",
                        "aria-valuemin": min_left_percent(view, has_run),
                        "aria-valuemax": "80",
                        "aria-valuenow": "{left_value}",
                        "aria-label": labels.collapse_details_panel.clone(),
                        tabindex: "0",
                        onpointerdown: move |event: PointerEvent| {
                            event.prevent_default();
                            dragging.set(Some(event.client_coordinates().x));
                        },
                        onkeydown: move |event: KeyboardEvent| {
                            if let Some(next) = keyboard_left_percent(
                                left_value_current(&left),
                                event.key().to_string().as_str(),
                                rtl,
                                view,
                                has_run,
                            ) {
                                event.prevent_default();
                                left.set(next);
                            }
                        },
                        button {
                            r#type: "button",
                            class: "detail-split__collapse",
                            "aria-label": labels.collapse_details_panel.clone(),
                            title: labels.collapse_details_panel.clone(),
                            onclick: move |_| collapsed.set(true),
                            {chevron(rtl, true)}
                        }
                    }
                    div { class: "detail-split__details", "data-testid": "details-panel",
                        div { class: "detail-split__details-scroll",
                        div { class: "detail-split__details-inner",
                            if let Some(header) = header {
                                {header}
                            }
                            div {
                                class: "detail-progress",
                                style: if loading { "visibility:visible" } else { "visibility:hidden" },
                            }
                            NavTabs { tabs, current_path, current_search }
                            div { class: "detail-outlet",
                                {children}
                            }
                        }
                        }
                    }
                }
                if collapsed() {
                    button {
                        r#type: "button",
                        class: "detail-split__reopen",
                        title: labels.show_details_panel.clone(),
                        "aria-label": labels.show_details_panel.clone(),
                        "data-testid": "show-details-panel",
                        onclick: move |_| collapsed.set(false),
                        {chevron(rtl, false)}
                    }
                }
            }
        }
    }
}

/// Reads the current percentage from the signal without subscribing the event handler to a stale
/// render value; the handler runs between renders, so a plain read is enough.
fn left_value_current(left: &Signal<f64>) -> f64 {
    left.peek().to_owned()
}

fn chevron(rtl: bool, collapse: bool) -> Element {
    // `FaChevronRight` (react-icons/fa) of the reference's collapse trigger; RTL and the
    // re-open arrow mirror it.
    let transform = if collapse != rtl {
        "none"
    } else {
        "scaleX(-1)"
    };
    rsx! {
        svg {
            class: "airflow-icon",
            width: "24",
            height: "24",
            view_box: "0 0 320 512",
            fill: "currentColor",
            style: "transform: {transform};",
            "aria-hidden": "true",
            path { d: "M285.476 272.971L91.132 467.314c-9.373 9.373-24.569 9.373-33.941 0l-22.667-22.667c-9.357-9.357-9.375-24.522-.04-33.901L188.505 256 34.484 101.255c-9.335-9.379-9.317-24.544.04-33.901l22.667-22.667c9.373-9.373 24.569-9.373 33.941 0L285.475 239.03c9.373 9.372 9.373 24.568.001 33.941z" }
        }
    }
}

fn warning_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "14",
            height: "14",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            "aria-hidden": "true",
            path { d: "M10.3 3.9 1.8 18a2 2 0 0 0 1.7 3h17a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0z" }
            path { d: "M12 9v4M12 17h.01" }
        }
    }
}
