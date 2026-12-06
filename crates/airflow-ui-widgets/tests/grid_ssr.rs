//! SSR render tests for the run × task grid.
//!
//! The page keeps the grid client-only (ADR-119), but every cell must still render from props so
//! the detail shell can hydrate it and the visual-parity fixture can screenshot it.

use std::collections::BTreeMap;

use airflow_ui_api::dto::grid::{
    GridNode, GridRun, GridRunVersion, GridTISummaries, GridTaskInstanceSummary, SetupTeardownType,
};
use airflow_ui_widgets::grid::model::VersionIndicatorMode;
use airflow_ui_widgets::grid::navigation::NavigationMode;
use airflow_ui_widgets::grid::render::Grid;
use dioxus::prelude::*;

fn render(view: Element) -> String {
    dioxus_ssr::render_element(view)
}

fn version(number: i32, bundle: &str) -> GridRunVersion {
    GridRunVersion {
        id: format!("version-{number}"),
        version_number: number,
        dag_id: "canary".into(),
        bundle_name: Some("dags-folder".into()),
        bundle_version: Some(bundle.into()),
        created_at: "2026-09-22T00:00:00Z".into(),
        dag_display_name: "Canary".into(),
        bundle_url: None,
    }
}

fn run(id: &str, state: &str, duration: f64, version_number: i32, bundle: &str) -> GridRun {
    GridRun {
        dag_id: "canary".into(),
        run_id: id.into(),
        queued_at: None,
        start_date: Some("2026-09-22T00:00:00Z".into()),
        end_date: Some("2026-09-22T00:00:05Z".into()),
        run_after: "2026-09-22T00:00:00Z".into(),
        state: Some(state.into()),
        run_type: "manual".into(),
        dag_versions: vec![version(version_number, bundle)],
        has_missed_deadline: false,
        has_note: false,
        duration,
    }
}

fn node(id: &str, label: &str, children: Option<Vec<GridNode>>) -> GridNode {
    GridNode {
        id: id.into(),
        label: label.into(),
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

fn structure() -> Vec<GridNode> {
    vec![
        node(
            "section",
            "section",
            Some(vec![
                GridNode {
                    is_mapped: Some(true),
                    ..node("section.transform", "transform", None)
                },
                node("section.load", "load", None),
            ]),
        ),
        GridNode {
            setup_teardown_type: Some(SetupTeardownType::Setup),
            ..node("extract", "extract", None)
        },
    ]
}

fn summary(run_id: &str, version_number: i32) -> GridTISummaries {
    let mut states = BTreeMap::new();
    states.insert("success".to_string(), 1);
    states.insert("failed".to_string(), 1);
    GridTISummaries {
        run_id: run_id.into(),
        dag_id: "canary".into(),
        task_instances: vec![
            GridTaskInstanceSummary {
                task_id: "section.transform".into(),
                task_display_name: "transform".into(),
                state: Some("success".into()),
                child_states: Some(states),
                min_start_date: Some("2026-09-22T00:00:01Z".into()),
                max_end_date: Some("2026-09-22T00:00:02Z".into()),
                dag_version_number: Some(version_number),
                has_note: true,
                loop_iterations_count: None,
                latest_region_id: None,
                latest_region_index: None,
                retry_at: None,
            },
            GridTaskInstanceSummary {
                task_id: "section.load".into(),
                task_display_name: "load".into(),
                state: Some("success".into()),
                child_states: None,
                min_start_date: None,
                max_end_date: None,
                dag_version_number: Some(version_number),
                has_note: false,
                loop_iterations_count: None,
                latest_region_id: None,
                latest_region_index: None,
                retry_at: None,
            },
            GridTaskInstanceSummary {
                task_id: "extract".into(),
                task_display_name: "extract".into(),
                state: Some("failed".into()),
                child_states: None,
                min_start_date: None,
                max_end_date: None,
                dag_version_number: Some(version_number + 1),
                has_note: false,
                loop_iterations_count: None,
                latest_region_id: None,
                latest_region_index: None,
                retry_at: None,
            },
        ],
    }
}

fn summaries() -> BTreeMap<String, GridTISummaries> {
    BTreeMap::from([
        ("manual__1".to_string(), summary("manual__1", 1)),
        ("manual__2".to_string(), summary("manual__2", 2)),
    ])
}

#[test]
fn renders_runs_bars_cells_and_names() {
    let html = render(rsx! {
        Grid {
            dag_id: "canary",
            runs: vec![
                run("manual__2", "running", 5.0, 2, "v2"),
                run("manual__1", "failed", 2.5, 1, "v1"),
            ],
            structure: structure(),
            summaries: summaries(),
            open_group_ids: vec!["section".to_string()],
            selected_run_id: Some("manual__1".to_string()),
            selected_task_id: Some("extract".to_string()),
            mode: NavigationMode::TaskInstance,
            show_version_indicator: VersionIndicatorMode::All,
            has_newer_runs: true,
            has_older_runs: true,
            latest_not_visible: true,
            search_params: "root=extract".to_string(),
            virtualize: false,
        }
    });

    assert!(html.contains(r#"data-testid="grid""#));
    assert!(html.contains("airflow-grid "));
    assert!(html.contains(r#"data-run-id="manual__2""#));
    assert!(html.contains(r#"data-run-id="manual__1""#));
    // The newest run (5s) fills the 100px header; the 2.5s run is half.
    assert!(html.contains("height: 100px"));
    assert!(html.contains("height: 50px"));
    assert!(html.contains(r#"id="task-section-transform""#));
    assert!(html.contains(r#"id="task-section-load""#));
    assert!(html.contains(r#"id="task-extract""#));
    assert!(html.contains(r#"id="grid-manual__1-extract""#));
    assert!(html.contains(r#"data-testid="grid-manual__1-extract""#));
    assert!(html.contains("Newer runs"));
    assert!(html.contains("Older runs"));
    assert!(html.contains("Reset to latest"));
    assert!(html.contains("Run Type Legend"));
    assert!(html.contains("airflow-grid__badge-frame--stacked"));
    assert!(html.contains(r#"data-selected="true""#));
    assert!(html.contains("airflow-grid__row-link"));
}

#[test]
fn closed_groups_hide_their_children_but_keep_the_group_row() {
    let html = render(rsx! {
        Grid {
            dag_id: "canary",
            runs: vec![run("manual__1", "success", 1.0, 1, "v1")],
            structure: structure(),
            summaries: summaries(),
            open_group_ids: Vec::<String>::new(),
            virtualize: false,
        }
    });
    assert!(html.contains(r#"id="task-section""#));
    assert!(!html.contains(r#"id="task-section-transform""#));
    assert!(!html.contains(r#"id="task-section-load""#));
    assert!(html.contains(r#"data-open="false""#));
}

#[test]
fn version_changes_add_the_bundle_and_dag_indicators() {
    let html = render(rsx! {
        Grid {
            dag_id: "canary",
            runs: vec![
                run("manual__2", "success", 1.0, 2, "v2"),
                run("manual__1", "success", 1.0, 1, "v1"),
            ],
            structure: structure(),
            summaries: summaries(),
            open_group_ids: vec!["section".to_string()],
            show_version_indicator: VersionIndicatorMode::All,
            virtualize: false,
        }
    });
    assert!(html.contains("airflow-grid__version-bundle"));
    assert!(html.contains("airflow-grid__version-dag"));
    assert!(html.contains("airflow-grid__version-row"));
}

#[test]
fn disabled_version_indicator_omits_the_markers() {
    let html = render(rsx! {
        Grid {
            dag_id: "canary",
            runs: vec![
                run("manual__2", "success", 1.0, 2, "v2"),
                run("manual__1", "success", 1.0, 1, "v1"),
            ],
            structure: structure(),
            summaries: summaries(),
            open_group_ids: vec!["section".to_string()],
            show_version_indicator: VersionIndicatorMode::None,
            virtualize: false,
        }
    });
    assert!(!html.contains("airflow-grid__version-bundle"));
    assert!(!html.contains("airflow-grid__version-dag"));
    assert!(!html.contains("airflow-grid__version-row"));
}

#[test]
fn empty_grid_renders_without_run_columns() {
    let html = render(rsx! {
        Grid {
            dag_id: "canary",
            runs: Vec::<GridRun>::new(),
            structure: structure(),
            virtualize: false,
        }
    });
    assert!(html.contains("airflow-grid"));
    assert!(!html.contains("data-run-id"));
    assert!(html.contains(r#"id="task-section""#));
}

#[test]
fn gantt_mode_sizes_the_task_column_from_the_labels() {
    let default_width = render(rsx! {
        Grid {
            dag_id: "canary",
            runs: vec![run("manual__1", "success", 1.0, 1, "v1")],
            structure: structure(),
            virtualize: false,
        }
    });
    // Without the Gantt the name column grows to fill the viewport, like `Grid.tsx:164-177`.
    assert!(!default_width.contains("max-width: 200px"));

    let gantt_width = render(rsx! {
        Grid {
            dag_id: "canary",
            runs: vec![run("manual__1", "success", 1.0, 1, "v1")],
            structure: structure(),
            show_gantt: true,
            virtualize: false,
        }
    });
    assert!(gantt_width.contains("min-width: 200px"));
    assert!(gantt_width.contains("airflow-grid--gantt"));
}

#[test]
fn cells_carry_the_crosshair_and_selection_contract() {
    let html = render(rsx! {
        Grid {
            dag_id: "canary",
            runs: vec![run("manual__1", "success", 1.0, 1, "v1")],
            structure: structure(),
            summaries: summaries(),
            open_group_ids: vec!["section".to_string()],
            selected_run_id: Some("manual__1".to_string()),
            selected_task_id: Some("section.load".to_string()),
            virtualize: false,
        }
    });
    // `GridTI.tsx:99-114`: the cell exposes both ids so the delegated crosshair can match it,
    // and `data-selected` marks the row while the badge marks the selected task instance.
    assert!(html.contains(r#"data-task-id="section.load""#));
    assert!(html.contains(r#"data-run-id="manual__1""#));
    assert!(html.contains(r#"data-selected="true""#));
    assert!(html.contains("airflow-grid__badge"));
}

#[test]
fn ssr_output_is_deterministic() {
    let view = || {
        rsx! {
            Grid {
                dag_id: "canary",
                runs: vec![run("manual__1", "success", 1.0, 1, "v1")],
                structure: structure(),
                summaries: summaries(),
                open_group_ids: vec!["section".to_string()],
                virtualize: false,
            }
        }
    };
    assert_eq!(render(view()), render(view()));
}
