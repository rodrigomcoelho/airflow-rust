//! Static charts fixture for visual review: all four SVG charts plus the pool
//! bar, in light and dark token scopes. Run:
//!
//! ```sh
//! cargo run -p airflow-ui-widgets --example charts
//! ```

use std::fmt::Write as _;

use airflow_ui_kit::state::TaskState;
use airflow_ui_kit::stylesheet;
use airflow_ui_widgets::charts::{
    CHARTS_CSS, ChartEvent, DurationChart, DurationEntry, DurationKind, LoopHistoryChart,
    LoopHistoryRun, LoopRunStatus, PoolBar, PoolSlots, SlowTaskInstance, SlowestTaskInstancesChart,
    TrendCountChart,
};
use dioxus::prelude::*;

fn main() {
    let output = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "target/ui-gantt/charts.html".to_string());
    let body = dioxus_ssr::render_element(rsx! { Gallery {} });
    let mut html = String::new();
    write!(
        html,
        "<!doctype html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n\
         <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n\
         <title>Airflow 3.4.0 charts</title>\n<style>\n{}</style>\n<style>\n{CHARTS_CSS}\n\
         .gallery {{ display:flex; gap:24px; padding:16px; }}\n\
         .gallery > section {{ flex:1; min-width:0; padding:12px; border:1px solid var(--chakra-colors-border); }}\n\
         .gallery h2 {{ margin:0 0 12px; font-size:14px; }}\n\
         .gallery h3 {{ margin:0 0 12px; font-size:13px; }}\n\
         </style>\n</head>\n<body>\n{body}\n</body>\n</html>\n",
        stylesheet(&Default::default())
    )
    .expect("writing to a String cannot fail");
    if let Some(parent) = std::path::Path::new(&output).parent() {
        std::fs::create_dir_all(parent)
            .unwrap_or_else(|error| panic!("cannot create {}: {error}", parent.display()));
    }
    std::fs::write(&output, html).unwrap_or_else(|error| panic!("cannot write {output}: {error}"));
    println!("wrote {output}");
}

#[component]
fn Gallery() -> Element {
    rsx! {
        div { class: "gallery",
            section { class: "light",
                h2 { "Light" }
                Charts {}
            }
            section { class: "dark",
                h2 { "Dark" }
                Charts {}
            }
        }
    }
}

#[component]
fn Charts() -> Element {
    rsx! {
        DurationChart {
            entries: duration_entries(),
            kind: DurationKind::DagRun,
            width_px: Some(760.0),
            now_ms: Some(1_710_417_900_000),
        }
        SlowestTaskInstancesChart {
            items: slow_tasks(),
            width_px: Some(760.0),
        }
        h3 { "Trend count" }
        TrendCountChart {
            events: vec![
                ChartEvent { timestamp: Some("2024-03-14T02:00:00Z".to_string()) },
                ChartEvent { timestamp: Some("2024-03-14T07:00:00Z".to_string()) },
            ],
            start_date: "2024-03-14T00:00:00Z".to_string(),
            end_date: "2024-03-14T10:00:00Z".to_string(),
        }
        LoopHistoryChart {
            runs: loop_runs(),
            dag_id: "tutorial".to_string(),
            group_id: "transform".to_string(),
            width_px: Some(760.0),
        }
        h3 { "Pool usage" }
        PoolBar {
            slots: PoolSlots::new(126, 3, 2, 1, 1),
            total_slots: 128,
            pool_name: Some("default_pool".to_string()),
        }
    }
}

fn duration_entries() -> Vec<DurationEntry> {
    vec![
        DurationEntry {
            run_after: "2024-03-14T10:00:00Z".to_string(),
            state: Some(TaskState::Success),
            queued_at: Some("2024-03-14T09:59:30Z".to_string()),
            start_date: Some("2024-03-14T10:00:00Z".to_string()),
            end_date: Some("2024-03-14T10:00:45Z".to_string()),
            href: Some("/dags/tutorial/runs/run-a".to_string()),
        },
        DurationEntry {
            run_after: "2024-03-14T11:00:00Z".to_string(),
            state: Some(TaskState::Failed),
            queued_at: Some("2024-03-14T10:59:50Z".to_string()),
            start_date: Some("2024-03-14T11:00:00Z".to_string()),
            end_date: Some("2024-03-14T11:01:10Z".to_string()),
            href: Some("/dags/tutorial/runs/run-b".to_string()),
        },
        DurationEntry {
            run_after: "2024-03-14T12:00:00Z".to_string(),
            state: Some(TaskState::Running),
            queued_at: Some("2024-03-14T11:59:55Z".to_string()),
            start_date: Some("2024-03-14T12:00:00Z".to_string()),
            end_date: None,
            href: Some("/dags/tutorial/runs/run-c".to_string()),
        },
    ]
}

fn slow_tasks() -> Vec<SlowTaskInstance> {
    vec![
        SlowTaskInstance {
            task_display_name: "extract".to_string(),
            run_after: "2024-03-14T10:00:00Z".to_string(),
            duration_seconds: 65.0,
            state: Some(TaskState::Success),
            href: Some("/dags/tutorial/runs/run-a/tasks/extract".to_string()),
        },
        SlowTaskInstance {
            task_display_name: "transform_wide_table".to_string(),
            run_after: "2024-03-14T10:00:00Z".to_string(),
            duration_seconds: 145.0,
            state: Some(TaskState::Failed),
            href: None,
        },
        SlowTaskInstance {
            task_display_name: "load".to_string(),
            run_after: "2024-03-14T11:00:00Z".to_string(),
            duration_seconds: 30.0,
            state: Some(TaskState::Running),
            href: None,
        },
    ]
}

fn loop_runs() -> Vec<LoopHistoryRun> {
    vec![
        LoopHistoryRun {
            run_id: "scheduled__2024-03-10".to_string(),
            status: LoopRunStatus::RanToCap,
            iterations_ran: 5,
            max_iterations: 5,
            loop_region_id: None,
        },
        LoopHistoryRun {
            run_id: "scheduled__2024-03-11".to_string(),
            status: LoopRunStatus::StoppedEarly,
            iterations_ran: 2,
            max_iterations: 5,
            loop_region_id: Some("region-a".to_string()),
        },
        LoopHistoryRun {
            run_id: "scheduled__2024-03-12".to_string(),
            status: LoopRunStatus::Failed,
            iterations_ran: 3,
            max_iterations: 5,
            loop_region_id: None,
        },
    ]
}
