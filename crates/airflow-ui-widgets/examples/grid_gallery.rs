//! Static gallery for the run × task grid.
//!
//! Renders the SSR HTML with the kit token sheet and the grid stylesheet inlined. This is the
//! fixture the visual-parity suite will screenshot once the detail shell provides the route.
//!
//! ```sh
//! cargo run -p airflow-ui-widgets --example grid_gallery
//! ```

use std::collections::BTreeMap;
use std::fmt::Write as _;

use airflow_ui_api::dto::grid::{
    GridNode, GridRun, GridRunVersion, GridTISummaries, GridTaskInstanceSummary, SetupTeardownType,
};
use airflow_ui_kit::stylesheet;
use airflow_ui_widgets::grid::model::VersionIndicatorMode;
use airflow_ui_widgets::grid::navigation::NavigationMode;
use airflow_ui_widgets::grid::render::{GRID_CSS, Grid};
use dioxus::prelude::*;

fn version(number: i32, bundle: &str) -> GridRunVersion {
    GridRunVersion {
        id: format!("version-{number}"),
        version_number: number,
        dag_id: "example_dag".into(),
        bundle_name: Some("dags-folder".into()),
        bundle_version: Some(bundle.into()),
        created_at: "2026-09-22T00:00:00Z".into(),
        dag_display_name: "Example Dag".into(),
        bundle_url: None,
    }
}

fn run(
    id: &str,
    state: &str,
    duration: f64,
    version_number: i32,
    bundle: &str,
    note: bool,
) -> GridRun {
    GridRun {
        dag_id: "example_dag".into(),
        run_id: id.into(),
        queued_at: None,
        start_date: Some("2026-09-22T00:00:00Z".into()),
        end_date: Some("2026-09-22T00:00:05Z".into()),
        run_after: "2026-09-22T00:00:00Z".into(),
        state: Some(state.into()),
        run_type: "manual".into(),
        dag_versions: vec![version(version_number, bundle)],
        has_missed_deadline: false,
        has_note: note,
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
        node("extract", "extract", None),
        GridNode {
            setup_teardown_type: Some(SetupTeardownType::Setup),
            ..node("prepare", "prepare", None)
        },
        node(
            "transform",
            "transform",
            Some(vec![
                GridNode {
                    is_mapped: Some(true),
                    ..node("transform.map", "map", None)
                },
                node("transform.reduce", "reduce", None),
            ]),
        ),
        node("load", "load", None),
    ]
}

fn ti(
    task_id: &str,
    state: &str,
    version: i32,
    note: bool,
    child_states: Option<&[(&str, i64)]>,
) -> GridTaskInstanceSummary {
    GridTaskInstanceSummary {
        task_id: task_id.into(),
        task_display_name: task_id.rsplit('.').next().unwrap_or(task_id).into(),
        state: Some(state.into()),
        child_states: child_states.map(|entries| {
            entries
                .iter()
                .map(|(state, count)| ((*state).to_string(), *count))
                .collect()
        }),
        min_start_date: Some("2026-09-22T00:00:01Z".into()),
        max_end_date: Some("2026-09-22T00:00:04Z".into()),
        dag_version_number: Some(version),
        has_note: note,
        loop_iterations_count: None,
        latest_region_id: None,
        latest_region_index: None,
        retry_at: None,
    }
}

fn summaries() -> BTreeMap<String, GridTISummaries> {
    BTreeMap::from([
        (
            "manual__2026-09-22".to_string(),
            GridTISummaries {
                run_id: "manual__2026-09-22".into(),
                dag_id: "example_dag".into(),
                task_instances: vec![
                    ti("extract", "success", 2, false, None),
                    ti("prepare", "success", 2, false, None),
                    ti(
                        "transform.map",
                        "failed",
                        2,
                        true,
                        Some(&[("failed", 2), ("success", 3)]),
                    ),
                    ti("transform.reduce", "upstream_failed", 2, false, None),
                    ti("load", "up_for_retry", 2, false, None),
                ],
            },
        ),
        (
            "scheduled__2026-09-21".to_string(),
            GridTISummaries {
                run_id: "scheduled__2026-09-21".into(),
                dag_id: "example_dag".into(),
                task_instances: vec![
                    ti("extract", "success", 1, false, None),
                    ti("prepare", "success", 1, false, None),
                    ti(
                        "transform.map",
                        "success",
                        1,
                        false,
                        Some(&[("success", 5)]),
                    ),
                    ti("transform.reduce", "success", 1, false, None),
                    ti("load", "success", 1, false, None),
                ],
            },
        ),
    ])
}

fn main() {
    let output = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "target/ui-grid-gallery/grid.html".to_string());
    let body = dioxus_ssr::render_element(rsx! {
        Grid {
            dag_id: "example_dag",
            runs: vec![
                run("manual__2026-09-22", "running", 9.0, 2, "v2", true),
                run("scheduled__2026-09-21", "failed", 4.5, 1, "v1", false),
                run("backfill__2026-09-20", "success", 2.0, 1, "v1", false),
            ],
            structure: structure(),
            summaries: summaries(),
            open_group_ids: vec!["transform".to_string()],
            selected_run_id: Some("manual__2026-09-22".to_string()),
            selected_task_id: Some("transform.map".to_string()),
            mode: NavigationMode::TaskInstance,
            show_version_indicator: VersionIndicatorMode::All,
            has_newer_runs: true,
            has_older_runs: true,
            latest_not_visible: true,
            search_params: "root=transform".to_string(),
            virtualize: false,
        }
    });
    let mut html = String::new();
    write!(
        html,
        "<!doctype html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n\
         <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n\
         <title>Airflow grid gallery</title>\n<style>\n{}\n{}</style>\n</head>\n\
         <body class=\"airflow-body\"><main style=\"height: 640px; padding: 24px;\">{}</main></body>\n</html>\n",
        stylesheet(&Default::default()),
        GRID_CSS,
        body
    )
    .expect("writing to a String cannot fail");
    if let Some(parent) = std::path::Path::new(&output).parent() {
        std::fs::create_dir_all(parent).expect("create the output directory");
    }
    std::fs::write(&output, html).expect("write the gallery");
    println!("grid gallery: {output}");
}
