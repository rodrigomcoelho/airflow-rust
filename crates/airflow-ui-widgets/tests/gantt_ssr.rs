//! SSR render tests for the Gantt timeline.

use airflow_ui_kit::state::TaskState;
use airflow_ui_widgets::gantt::{
    GANTT_ROW_OFFSET_PX, GanttData, GanttGridSummary, GanttLoopIteration, GanttRun, GanttScroll,
    GanttTask, GanttTimeline, GanttTry,
};
use dioxus::prelude::*;

fn render(view: Element) -> String {
    dioxus_ssr::render_element(view)
}

const MIN_MS: i64 = 1_710_410_400_000; // 2024-03-14T10:00:00Z
const RUN_END: &str = "2024-03-14T10:10:00Z";

fn node(id: &str) -> GanttTask {
    GanttTask {
        id: id.to_string(),
        label: id.to_string(),
        ..GanttTask::default()
    }
}

fn try_row(task_id: &str, try_number: i64, state: TaskState) -> GanttTry {
    GanttTry {
        id: format!("{task_id}-{try_number}"),
        task_id: task_id.to_string(),
        task_display_name: task_id.to_string(),
        try_number,
        state: Some(state),
        scheduled_dttm: Some("2024-03-14T09:58:00Z".to_string()),
        queued_dttm: Some("2024-03-14T09:59:00Z".to_string()),
        start_date: Some("2024-03-14T10:00:00Z".to_string()),
        end_date: Some("2024-03-14T10:05:00Z".to_string()),
        ..GanttTry::default()
    }
}

fn run() -> GanttRun {
    GanttRun {
        run_id: "run_1".to_string(),
        state: Some(TaskState::Success),
        start_date: Some("2024-03-14T10:00:00Z".to_string()),
        end_date: Some(RUN_END.to_string()),
    }
}

fn data() -> GanttData {
    GanttData::build(
        &[node("task_1"), node("task_2")],
        &[
            try_row("task_1", 1, TaskState::Failed),
            try_row("task_1", 2, TaskState::Success),
        ],
        &[],
        Some(&run()),
        MIN_MS + 300_000,
    )
}

#[test]
fn renders_axis_rows_and_one_bar_per_phase() {
    let html = render(rsx! {
        GanttTimeline { data: data(), width_px: Some(800.0) }
    });

    assert!(html.contains("airflow-gantt__axis"));
    assert!(html.contains("airflow-gantt__tick-label"));
    assert!(html.contains("0s"));
    assert!(html.contains(r#"data-task-id="task_1""#));
    assert!(html.contains(r#"data-task-id="task_2""#));
    // Two tries: scheduled + queued + execution each.
    assert_eq!(html.matches("class=\"airflow-gantt__bar\"").count(), 6);
    assert!(!html.contains("airflow-gantt__bar--group"));
    assert!(html.contains("airflow-gantt__grid-line"));
}

#[test]
fn renders_a_group_aggregate_with_its_hatch() {
    let group = GanttTask {
        is_group: true,
        ..node("group_1")
    };
    let data = GanttData::build(
        &[group],
        &[],
        &[GanttGridSummary {
            task_id: "group_1".to_string(),
            state: Some(TaskState::Running),
            min_start_date: Some("2024-03-14T10:00:00Z".to_string()),
            max_end_date: Some("2024-03-14T10:05:00Z".to_string()),
        }],
        Some(&run()),
        MIN_MS,
    );
    let html = render(rsx! {
        GanttTimeline { data, width_px: Some(800.0) }
    });

    assert!(html.contains("airflow-gantt__bar--group"));
    assert!(html.contains("airflow-gantt__row--group"));
}

#[test]
fn marks_the_selected_row_and_builds_link_and_pinned_pass() {
    let mut item_try = try_row("task_1", 2, TaskState::Success);
    item_try.loop_iteration = Some(GanttLoopIteration {
        loop_id: "refine".to_string(),
        iteration: 2,
    });
    let data = GanttData::build(&[node("task_1")], &[item_try], &[], Some(&run()), MIN_MS);
    let html = render(rsx! {
        GanttTimeline {
            data,
            width_px: Some(800.0),
            selected_task_id: Some("task_1".to_string()),
            pinned_pass: Some("2".to_string()),
            dag_id: "dag".to_string(),
            run_id: "run".to_string(),
            search: "view=gantt&try_number=9".to_string(),
        }
    });

    assert!(html.contains("data-selected=true"));
    assert!(html.contains("/dags/dag/runs/run/tasks/task_1?view=gantt"));
    assert!(html.contains("loop_id=refine"));
    assert!(html.contains("iteration=2"));
    assert!(!html.contains("try_number=9"));
    assert!(html.contains("airflow-gantt__bar--pinned"));
    assert!(html.contains("border-top:2px solid var(--airflow-gantt-pinned-outline)"));
    assert!(html.contains("Iteration 2"));
}

#[test]
fn translates_the_tooltip_with_the_upstream_keys() {
    let data = GanttData::build(
        &[node("task_1")],
        &[try_row("task_1", 1, TaskState::Running)],
        &[],
        Some(&run()),
        MIN_MS,
    );
    let html = render(rsx! {
        GanttTimeline { data, width_px: Some(800.0), language: "de".to_string() }
    });

    assert!(html.contains("task_1 · Laufend"));
    assert!(!html.contains("task_1 · Running"));
}

#[test]
fn shared_scroll_renders_only_the_visible_rows() {
    let rows = (0..100)
        .map(|index| node(&format!("task_{index}")))
        .collect::<Vec<_>>();
    let data = GanttData::build(&rows, &[], &[], Some(&run()), MIN_MS);
    let html = render(rsx! {
        GanttTimeline {
            data,
            width_px: Some(800.0),
            scroll: GanttScroll {
                top_px: GANTT_ROW_OFFSET_PX + 20.0 * 50.0,
                viewport_height_px: Some(100.0),
                first_row_offset_px: GANTT_ROW_OFFSET_PX,
            },
        }
    });

    assert!(html.contains(r#"data-task-id="task_50""#));
    assert!(!html.contains(r#"data-task-id="task_0""#));
    assert!(!html.contains(r#"data-task-id="task_99""#));
    assert!(html.contains("height:2000px"));
}

#[test]
fn labels_are_escaped() {
    let mut task = node("task_1");
    task.id = "<script>alert(1)</script>".to_string();
    let mut try_row = try_row("task_1", 1, TaskState::Success);
    try_row.task_id = task.id.clone();
    try_row.task_display_name = task.id.clone();
    let data = GanttData::build(&[task], &[try_row], &[], Some(&run()), MIN_MS);
    let html = render(rsx! {
        GanttTimeline { data, width_px: Some(800.0) }
    });

    assert!(!html.contains("<script>"));
    assert!(html.contains("&#60;script&#62;"));
}
