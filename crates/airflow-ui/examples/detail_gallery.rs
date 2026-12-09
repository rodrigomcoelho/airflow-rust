//! Static detail-shell gallery: a fixture Dag rendered through `DetailLayoutView` in the grid and
//! graph views.
//!
//! Run:
//!
//! ```sh
//! cargo run -p airflow-ui --example detail_gallery
//! ```
//!
//! The output is one HTML file with the kit token sheet, the detail recipes, and the real FND-10
//! grid and FND-11 graph widgets. No server function runs: this is the fixture the visual suite
//! screenshots until the Wave 2 routes mount the shell.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use airflow_ui::detail::DETAIL_CSS;
use airflow_ui::detail::breadcrumb::{BreadcrumbLabels, SwitchOption};
use airflow_ui::detail::layout::{DetailLayoutView, LayoutLabels};
use airflow_ui::detail::model::{CrumbInput, DagView, DetailDag, DetailRun, NavTab};
use airflow_ui::detail::pause::PauseLabels;
use airflow_ui::detail::trigger::TriggerLabels;
use airflow_ui_api::dto::grid::{GridNode, GridRun, GridTISummaries, GridTaskInstanceSummary};
use airflow_ui_widgets::graph::{GRAPH_CSS, GraphEdge, GraphNode, GraphStructure, NodeType};
use airflow_ui_widgets::grid::{GRID_CSS, Grid, VersionIndicatorMode};
use dioxus::prelude::*;
use serde_json::json;

fn main() {
    let output = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "target/ui-detail/detail.html".to_string());
    let body = dioxus_ssr::render_element(rsx! { Gallery {} });
    let css = airflow_ui_kit::stylesheet(&Default::default());
    let mut html = String::with_capacity(css.len() + body.len() + 16_384);
    write!(
        html,
        "<!doctype html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n\
         <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n\
         <title>Airflow detail shell gallery</title>\n<style>\n{css}\n{DETAIL_CSS}\n{GRID_CSS}\n{GRAPH_CSS}\n\
         {GALLERY_CSS}</style>\n</head>\n<body>\n\
         <div class=\"airflow-shell gallery-shell\"><div class=\"gallery-main\">{body}</div></div>\n\
         </body>\n</html>\n"
    )
    .expect("write gallery");
    if let Some(parent) = std::path::Path::new(&output).parent() {
        std::fs::create_dir_all(parent).expect("create gallery dir");
    }
    std::fs::write(&output, html).expect("write gallery file");
    println!("wrote {output}");
}

#[component]
fn Gallery() -> Element {
    let labels = labels();
    rsx! {
        section { class: "gallery-section",
            h1 { "Detail shell — grid" }
            div { class: "gallery-frame",
                DetailLayoutView {
                    dag: dag(),
                    run: Some(run()),
                    breadcrumb: crumbs(),
                    tabs: tabs(),
                    current_path: "/dags/canary".to_string(),
                    view: DagView::Grid,
                    labels: labels.clone(),
                    dag_options: dag_options(),
                    run_options: run_options(),
                    require_confirmation: false,
                    timezone: "UTC".to_string(),
                    panel: Some(rsx! { GridFixture {} }),
                    on_pause_change: move |_| {},
                    on_triggered: move |_| {},
                    on_navigate: move |_| {},
                    div { class: "gallery-tab-body",
                        h2 { "Overview" }
                        p { "The right panel is the Wave 2 route's outlet: its header, tabs and content all render above this fixture." }
                    }
                }
            }
        }
        section { class: "gallery-section",
            h1 { "Detail shell — graph" }
            div { class: "gallery-frame",
                DetailLayoutView {
                    dag: dag(),
                    run: Some(run()),
                    breadcrumb: crumbs(),
                    tabs: tabs(),
                    current_path: "/dags/canary".to_string(),
                    view: DagView::Graph,
                    labels,
                    dag_options: dag_options(),
                    run_options: run_options(),
                    timezone: "UTC".to_string(),
                    panel: Some(rsx! { GraphFixture {} }),
                    on_pause_change: move |_| {},
                    on_triggered: move |_| {},
                    on_navigate: move |_| {},
                    div { class: "gallery-tab-body", p { "Graph view fixture." } }
                }
            }
        }
    }
}

#[component]
fn GridFixture() -> Element {
    let mut summaries = BTreeMap::new();
    summaries.insert(
        "scheduled__2026-01-02".to_string(),
        GridTISummaries {
            run_id: "scheduled__2026-01-02".into(),
            dag_id: "canary".into(),
            task_instances: vec![
                summary("extract", Some("success")),
                summary("transform", Some("running")),
                summary("load", Some("queued")),
            ],
        },
    );
    summaries.insert(
        "manual__2026-01-01".to_string(),
        GridTISummaries {
            run_id: "manual__2026-01-01".into(),
            dag_id: "canary".into(),
            task_instances: vec![
                summary("extract", Some("success")),
                summary("transform", Some("failed")),
                summary("load", Some("upstream_failed")),
            ],
        },
    );
    rsx! {
        Grid {
            dag_id: "canary".to_string(),
            runs: runs(),
            structure: structure(),
            summaries,
            selected_run_id: Some("scheduled__2026-01-02".to_string()),
            show_version_indicator: VersionIndicatorMode::All,
            language: "en".to_string(),
            timezone: "UTC".to_string(),
            virtualize: false,
        }
    }
}

#[component]
fn GraphFixture() -> Element {
    rsx! {
        airflow_ui_widgets::graph::GraphView {
            layout: airflow_ui_widgets::graph::compute_layout(&graph_structure(), &Default::default()).unwrap(),
        }
    }
}

fn summary(task_id: &str, state: Option<&str>) -> GridTaskInstanceSummary {
    GridTaskInstanceSummary {
        task_id: task_id.into(),
        task_display_name: task_id.into(),
        state: state.map(str::to_string),
        child_states: None,
        min_start_date: Some("2026-01-02T00:00:00Z".into()),
        max_end_date: Some("2026-01-02T00:00:10Z".into()),
        dag_version_number: Some(1),
        has_note: false,
        loop_iterations_count: None,
        latest_region_id: None,
        latest_region_index: None,
        retry_at: None,
    }
}

fn runs() -> Vec<GridRun> {
    vec![
        GridRun {
            dag_id: "canary".into(),
            run_id: "scheduled__2026-01-02".into(),
            queued_at: Some("2026-01-02T00:00:00Z".into()),
            start_date: Some("2026-01-02T00:00:01Z".into()),
            end_date: Some("2026-01-02T00:00:11Z".into()),
            run_after: "2026-01-02T00:00:00Z".into(),
            state: Some("running".into()),
            run_type: "scheduled".into(),
            dag_versions: Vec::new(),
            has_missed_deadline: false,
            has_note: false,
            duration: 10.0,
        },
        GridRun {
            dag_id: "canary".into(),
            run_id: "manual__2026-01-01".into(),
            queued_at: Some("2026-01-01T00:00:00Z".into()),
            start_date: Some("2026-01-01T00:00:01Z".into()),
            end_date: Some("2026-01-01T00:00:04Z".into()),
            run_after: "2026-01-01T00:00:00Z".into(),
            state: Some("failed".into()),
            run_type: "manual".into(),
            dag_versions: Vec::new(),
            has_missed_deadline: false,
            has_note: true,
            duration: 3.0,
        },
    ]
}

fn structure() -> Vec<GridNode> {
    vec![
        GridNode {
            id: "ingest".into(),
            label: "ingest".into(),
            children: Some(vec![
                GridNode {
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
                },
                GridNode {
                    id: "transform".into(),
                    label: "transform".into(),
                    children: None,
                    is_mapped: None,
                    is_loop: None,
                    loop_max_iterations: None,
                    loop_exit_task_id: None,
                    loop_exit_criteria_doc: None,
                    setup_teardown_type: None,
                    doc_md: None,
                },
            ]),
            is_mapped: None,
            is_loop: None,
            loop_max_iterations: None,
            loop_exit_task_id: None,
            loop_exit_criteria_doc: None,
            setup_teardown_type: None,
            doc_md: None,
        },
        GridNode {
            id: "load".into(),
            label: "load".into(),
            children: None,
            is_mapped: None,
            is_loop: None,
            loop_max_iterations: None,
            loop_exit_task_id: None,
            loop_exit_criteria_doc: None,
            setup_teardown_type: None,
            doc_md: None,
        },
    ]
}

fn graph_structure() -> GraphStructure {
    GraphStructure {
        nodes: vec![
            GraphNode::new("extract", "extract", NodeType::Task),
            GraphNode::new("transform", "transform", NodeType::Task),
            GraphNode::new("load", "load", NodeType::Task),
        ],
        edges: vec![
            GraphEdge::new("extract", "transform"),
            GraphEdge::new("transform", "load"),
        ],
    }
}

fn dag() -> DetailDag {
    DetailDag {
        dag_id: "canary".into(),
        dag_display_name: "Canary".into(),
        is_paused: false,
        scheduling_state: "active".into(),
        is_stale: false,
        allowed_run_types: Some(vec!["scheduled".into(), "manual".into()]),
        timetable_summary: Some("@daily".into()),
        timetable_partitioned: false,
        is_backfillable: true,
        max_active_runs: Some(16),
        start_date: Some("2025-01-01T00:00:00Z".into()),
        end_date: None,
        params: json!({"limit": {"value": 3}}),
        has_unfinished_runs: Some(true),
    }
}

fn run() -> DetailRun {
    DetailRun {
        run_id: "scheduled__2026-01-02".into(),
        state: Some("running".into()),
        conf: Some(json!({"limit": 3})),
    }
}

fn crumbs() -> CrumbInput {
    CrumbInput {
        dag_id: "canary".into(),
        dag_display_name: "Canary".into(),
        run_id: Some("scheduled__2026-01-02".into()),
        run_state: Some("running".into()),
        ..Default::default()
    }
}

fn tabs() -> Vec<NavTab> {
    vec![
        NavTab::new("Overview", "/dags/canary"),
        NavTab::new("Runs", "/dags/canary/runs"),
        NavTab::new("Details", "/dags/canary/details"),
        NavTab::new("Review", "/dags/canary/plugin/review")
            .with_icon(Some("/static/rust-ui/plugins/review.svg".into())),
    ]
}

fn dag_options() -> Vec<SwitchOption> {
    vec![
        SwitchOption {
            label: "Canary".into(),
            state: Some("running".into()),
            href: "/dags/canary".into(),
        },
        SwitchOption {
            label: "Nightly ETL".into(),
            state: Some("success".into()),
            href: "/dags/nightly_etl".into(),
        },
    ]
}

fn run_options() -> Vec<SwitchOption> {
    vec![
        SwitchOption {
            label: "scheduled__2026-01-02".into(),
            state: Some("running".into()),
            href: "/dags/canary/runs/scheduled__2026-01-02".into(),
        },
        SwitchOption {
            label: "manual__2026-01-01".into(),
            state: Some("failed".into()),
            href: "/dags/canary/runs/manual__2026-01-01".into(),
        },
    ]
}

fn labels() -> LayoutLabels {
    LayoutLabels {
        breadcrumb: BreadcrumbLabels {
            crumb: airflow_ui::detail::model::CrumbLabels {
                dag: "Dag".into(),
                dag_run: "Dag Run".into(),
                task_group: "Task Group".into(),
                task_instance: "Task Instance".into(),
                task_instances: "Task Instances".into(),
                task: "Task".into(),
                map_index: "Map Index".into(),
                all_runs: "All Runs".into(),
                all_map_indexes: "All Map Indexes".into(),
                iteration: "Iteration".into(),
                all_iterations: "All".into(),
            },
            row: "Breadcrumb".into(),
            switch_dag: "Switch Dag".into(),
            switch_run: "Switch Dag Run".into(),
            switch_map_index: "Switch Map Index".into(),
            search_dags: "Search Dags".into(),
            search_runs: "Search Dag Runs".into(),
            search_map_indexes: "Search Map Indexes".into(),
            no_results: "No results found".into(),
            all_map_indexes: "All Map Indexes".into(),
        },
        pause: PauseLabels {
            pause: "Pause".into(),
            unpause: "Unpause".into(),
            draining_tooltip: "Draining {{dagDisplayName}} — pauses once running Dag runs finish. Click to resume.".into(),
            drain: "Drain then pause".into(),
            pause_now: "Pause now".into(),
            drain_prompt: "This Dag has Dag runs in progress. Draining lets them finish before the Dag pauses; pausing now stops scheduling immediately without waiting for them.".into(),
            confirm: "Confirm".into(),
            cancel: "Cancel".into(),
        },
        trigger: TriggerLabels {
            title: "Trigger Dag".into(),
            button: "Trigger".into(),
            logical_date: "Logical Date".into(),
            run_id: "Run ID".into(),
            run_id_help: "Optional - will be generated if not provided".into(),
            note: "Dag Run Note".into(),
            note_placeholder: "Add a note...".into(),
            conf: "Conf".into(),
            data_interval: "Data Interval".into(),
            data_interval_auto: "Inferred from Logical Date and Timetable".into(),
            data_interval_manual: "Specify Manually".into(),
            interval_start: "Start".into(),
            interval_end: "End".into(),
            partition_key: "Partition Key".into(),
            partition_key_help: "Optional - only applies to partitioned Dags".into(),
            dag_start_end_both: "Dag start date: {{startDate}}, end date: {{endDate}}".into(),
            dag_start_end_start: "Dag start date: {{startDate}}".into(),
            dag_start_end_end: "Dag end date: {{endDate}}".into(),
            no_task_will_run: "No task will run.".into(),
            paused_title: "Dag is paused".into(),
            unpause: "Unpause".into(),
            unpause_description: "The Dag becomes active.".into(),
            drain: "Drain".into(),
            drain_description: "Unfinished runs continue.".into(),
            keep_paused: "Keep paused".into(),
            keep_paused_description: "New runs wait.".into(),
            unfinished_runs: "1 unfinished Dag run will start or resume.".into(),
            trigger_options: "Trigger options".into(),
            trigger_again: "Trigger again with this config".into(),
            edit_config: "Edit config and trigger".into(),
            manual_run_denied: "Manual runs are not allowed for this Dag".into(),
            cancel: "Cancel".into(),
            close: "Close".into(),
            invalid_conf: "The configuration must be a JSON object".into(),
            invalid_date: "Enter a valid date".into(),
            invalid_interval: "The end must be after the start".into(),
        },
        status_deactivated: "Deactivated".into(),
        show_details_panel: "Show Details Panel".into(),
        collapse_details_panel: "Collapse Details Panel".into(),
    }
}

const GALLERY_CSS: &str = r#"
* , *::before, *::after { box-sizing: border-box; }
html, body { height: 100%; margin: 0; }
body {
  background: var(--chakra-colors-bg-subtle);
  color: var(--chakra-colors-fg);
  font-family: var(--chakra-fonts-body);
  line-height: 1.5;
}
.gallery-shell { height: 100vh; }
.gallery-main { height: 100vh; overflow: auto; padding: 16px; }
.gallery-section { margin-bottom: 32px; }
.gallery-section h1 {
  margin: 0 0 8px;
  font-size: 20px;
  line-height: 28px;
}
.gallery-frame {
  height: 640px;
  min-height: 0;
  padding: 12px;
  border: 1px solid var(--chakra-colors-border);
  border-radius: var(--chakra-radii-md);
  background: var(--chakra-colors-bg);
}
.gallery-tab-body { padding-block: 8px; }
.gallery-tab-body h2 { margin: 0 0 4px; font-size: 16px; }
.gallery-tab-body p { margin: 0; color: var(--chakra-colors-fg-muted); font-size: 14px; }
"#;
