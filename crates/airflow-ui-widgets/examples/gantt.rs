//! Static Gantt fixture for visual review.
//!
//! Renders the timeline in light and dark token scopes with scheduled, queued
//! and execution segments, a group aggregate and a pinned loop pass. Run:
//!
//! ```sh
//! cargo run -p airflow-ui-widgets --example gantt
//! ```

use std::fmt::Write as _;

use airflow_ui_kit::state::TaskState;
use airflow_ui_kit::stylesheet;
use airflow_ui_widgets::gantt::{
    GANTT_CSS, GanttData, GanttGridSummary, GanttLoopIteration, GanttRun, GanttTask, GanttTimeline,
    GanttTry,
};
use dioxus::prelude::*;

fn main() {
    let output = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "target/ui-gantt/gantt.html".to_string());
    let body = dioxus_ssr::render_element(rsx! { Gallery {} });
    let mut html = String::new();
    write!(
        html,
        "<!doctype html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n\
         <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n\
         <title>Airflow 3.4.0 Gantt</title>\n<style>\n{}</style>\n<style>\n{GANTT_CSS}\n\
         .gallery {{ display:flex; gap:24px; padding:16px; }}\n\
         .gallery > section {{ flex:1; min-width:0; height:520px; border:1px solid var(--chakra-colors-border); }}\n\
         .gallery h2 {{ margin:8px 12px; font-size:14px; }}\n\
         .gallery .airflow-gantt {{ height:480px; }}\n\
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
                GanttTimeline {
                    data: fixture(),
                    width_px: Some(900.0),
                    timezone: "UTC".to_string(),
                    selected_task_id: Some("extract".to_string()),
                    pinned_pass: Some("2".to_string()),
                    dag_id: "tutorial".to_string(),
                    run_id: "scheduled__2024-03-14T10:00:00+00:00".to_string(),
                    search: "view=gantt".to_string(),
                }
            }
            section { class: "dark",
                h2 { "Dark" }
                GanttTimeline {
                    data: fixture(),
                    width_px: Some(900.0),
                    timezone: "UTC".to_string(),
                    selected_group_id: Some("transform".to_string()),
                    group_members: vec!["transform.clean".to_string(), "transform.load".to_string()],
                    pinned_pass: Some("2".to_string()),
                    dag_id: "tutorial".to_string(),
                    run_id: "scheduled__2024-03-14T10:00:00+00:00".to_string(),
                    search: String::new(),
                }
            }
        }
    }
}

fn fixture() -> GanttData {
    let rows = vec![
        GanttTask {
            id: "extract".to_string(),
            label: "extract".to_string(),
            ..GanttTask::default()
        },
        GanttTask {
            id: "transform".to_string(),
            label: "transform".to_string(),
            is_group: true,
            ..GanttTask::default()
        },
        GanttTask {
            id: "transform.clean".to_string(),
            label: "clean".to_string(),
            depth: 1,
            ..GanttTask::default()
        },
        GanttTask {
            id: "transform.load".to_string(),
            label: "load".to_string(),
            depth: 1,
            ..GanttTask::default()
        },
    ];
    let mut tries = vec![
        GanttTry {
            id: "extract-1".to_string(),
            task_id: "extract".to_string(),
            task_display_name: "extract".to_string(),
            try_number: 1,
            state: Some(TaskState::Success),
            scheduled_dttm: Some("2024-03-14T09:58:00Z".to_string()),
            queued_dttm: Some("2024-03-14T09:59:00Z".to_string()),
            start_date: Some("2024-03-14T10:00:00Z".to_string()),
            end_date: Some("2024-03-14T10:02:00Z".to_string()),
            ..GanttTry::default()
        },
        GanttTry {
            id: "extract-2".to_string(),
            task_id: "extract".to_string(),
            task_display_name: "extract".to_string(),
            try_number: 2,
            state: Some(TaskState::Failed),
            start_date: Some("2024-03-14T10:03:00Z".to_string()),
            end_date: Some("2024-03-14T10:04:00Z".to_string()),
            ..GanttTry::default()
        },
    ];
    tries.push(loop_try("transform.clean", 2));
    tries.push(loop_try("transform.load", 2));
    let summaries = vec![GanttGridSummary {
        task_id: "transform".to_string(),
        state: Some(TaskState::Running),
        min_start_date: Some("2024-03-14T10:00:00Z".to_string()),
        max_end_date: Some("2024-03-14T10:06:00Z".to_string()),
    }];
    let run = GanttRun {
        run_id: "scheduled__2024-03-14T10:00:00+00:00".to_string(),
        state: Some(TaskState::Running),
        start_date: Some("2024-03-14T10:00:00Z".to_string()),
        end_date: Some("2024-03-14T10:10:00Z".to_string()),
    };
    GanttData::build(&rows, &tries, &summaries, Some(&run), 1_710_410_700_000)
}

fn loop_try(task_id: &str, iteration: i64) -> GanttTry {
    GanttTry {
        id: format!("{task_id}-{iteration}"),
        task_id: task_id.to_string(),
        task_display_name: task_id.to_string(),
        try_number: 1,
        state: Some(TaskState::Success),
        queued_dttm: Some("2024-03-14T10:00:30Z".to_string()),
        start_date: Some("2024-03-14T10:01:00Z".to_string()),
        end_date: Some("2024-03-14T10:05:00Z".to_string()),
        loop_iteration: Some(GanttLoopIteration {
            loop_id: "transform".to_string(),
            iteration,
        }),
        ..GanttTry::default()
    }
}
