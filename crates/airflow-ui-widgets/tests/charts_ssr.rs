//! SSR render tests for the SVG charts and the pool bar.

use airflow_ui_kit::state::TaskState;
use airflow_ui_widgets::charts::{
    ChartEvent, DurationChart, DurationEntry, DurationKind, LoopHistoryChart, LoopHistoryRun,
    LoopRunStatus, PoolBar, PoolSlots, SlowTaskInstance, SlowestTaskInstancesChart,
    TrendCountChart,
};
use dioxus::prelude::*;

fn render(view: Element) -> String {
    dioxus_ssr::render_element(view)
}

fn duration_entry(state: TaskState, queued: &str, start: &str, end: &str) -> DurationEntry {
    DurationEntry {
        run_after: start.to_string(),
        state: Some(state),
        queued_at: Some(queued.to_string()),
        start_date: Some(start.to_string()),
        end_date: Some(end.to_string()),
        href: None,
    }
}

#[test]
fn duration_chart_draws_stacked_bars_median_and_legend() {
    let entries = vec![
        duration_entry(
            TaskState::Success,
            "2024-03-14T09:59:00Z",
            "2024-03-14T10:00:00Z",
            "2024-03-14T10:05:00Z",
        ),
        duration_entry(
            TaskState::Failed,
            "2024-03-14T10:02:00Z",
            "2024-03-14T10:02:00Z",
            "2024-03-14T10:04:00Z",
        ),
    ];
    let html = render(rsx! {
        DurationChart { entries, kind: DurationKind::DagRun, width_px: Some(800.0), now_ms: Some(0) }
    });

    assert!(html.contains("Last 2 Dag Runs"));
    assert_eq!(html.matches("class=\"airflow-chart__bar\"").count(), 2);
    assert_eq!(html.matches("<rect").count(), 4);
    assert!(html.contains("Queued Duration"));
    assert!(html.contains("Run Duration"));
    assert!(html.contains("Total: 4m"));
    assert!(html.contains("10:00:00"));
    assert!(html.contains("10:02:00"));
    assert!(html.contains("var(--chakra-colors-success-solid)"));
    assert!(html.contains("var(--chakra-colors-failed-solid)"));
}

#[test]
fn duration_chart_singular_title() {
    let html = render(rsx! {
        DurationChart {
            entries: vec![duration_entry(
                TaskState::Success,
                "2024-03-14T09:59:00Z",
                "2024-03-14T10:00:00Z",
                "2024-03-14T10:05:00Z",
            )],
            kind: DurationKind::TaskInstance,
            width_px: Some(800.0),
            now_ms: Some(0),
        }
    });
    assert!(html.contains("Last Task Instance"));
}

#[test]
fn slowest_chart_draws_horizontal_bars_and_end_labels() {
    let items = vec![
        SlowTaskInstance {
            task_display_name: "extract".to_string(),
            run_after: "2024-03-14T10:00:00Z".to_string(),
            duration_seconds: 65.0,
            state: Some(TaskState::Success),
            href: Some("/dags/dag/runs/run/tasks/extract".to_string()),
        },
        SlowTaskInstance {
            task_display_name: "load".to_string(),
            run_after: "2024-03-14T11:00:00Z".to_string(),
            duration_seconds: 125.0,
            state: Some(TaskState::Failed),
            href: None,
        },
    ];
    let html = render(rsx! {
        SlowestTaskInstancesChart { items, width_px: Some(800.0) }
    });

    assert!(html.contains("Slowest task instances"));
    assert!(html.contains("extract"));
    assert!(html.contains("load"));
    assert!(html.contains("1m 5s"));
    assert!(html.contains("2m 5s"));
    assert!(html.contains("Mar 14 10:00"));
    assert!(html.contains("href=\"/dags/dag/runs/run/tasks/extract\""));
}

#[test]
fn slowest_chart_empty_state() {
    let html = render(rsx! {
        SlowestTaskInstancesChart { items: Vec::new(), width_px: Some(800.0) }
    });
    assert!(html.contains("No completed task instances in this range"));
}

#[test]
fn trend_chart_turns_red_when_the_range_has_events() {
    let quiet = render(rsx! {
        TrendCountChart {
            events: Vec::new(),
            start_date: "2024-03-14T00:00:00Z".to_string(),
            end_date: "2024-03-14T10:00:00Z".to_string(),
        }
    });
    assert!(quiet.contains("airflow-trend-chart--ok"));
    assert!(!quiet.contains("airflow-trend-chart--alert"));

    let busy = render(rsx! {
        TrendCountChart {
            events: vec![ChartEvent { timestamp: Some("2024-03-14T05:00:00Z".to_string()) }],
            start_date: "2024-03-14T00:00:00Z".to_string(),
            end_date: "2024-03-14T10:00:00Z".to_string(),
        }
    });
    assert!(busy.contains("airflow-trend-chart--alert"));
    assert!(busy.contains("airflow-trend-chart__area"));
}

#[test]
fn loop_history_shows_stats_cap_and_links() {
    let runs = vec![
        LoopHistoryRun {
            run_id: "run-a".to_string(),
            status: LoopRunStatus::RanToCap,
            iterations_ran: 3,
            max_iterations: 3,
            loop_region_id: None,
        },
        LoopHistoryRun {
            run_id: "run-b".to_string(),
            status: LoopRunStatus::StoppedEarly,
            iterations_ran: 1,
            max_iterations: 3,
            loop_region_id: Some("region".to_string()),
        },
        LoopHistoryRun {
            run_id: "run-c".to_string(),
            status: LoopRunStatus::Failed,
            iterations_ran: 2,
            max_iterations: 3,
            loop_region_id: None,
        },
    ];
    let html = render(rsx! {
        LoopHistoryChart {
            runs,
            dag_id: "dag".to_string(),
            group_id: "loop".to_string(),
            width_px: Some(800.0),
        }
    });

    assert!(html.contains("Iterations per run"));
    assert!(html.contains("Median iterations"));
    assert!(html.contains("Hit the limit"));
    assert!(html.contains("Limit: 3"));
    assert!(html.contains("var(--chakra-colors-success-solid)"));
    assert!(html.contains("var(--chakra-colors-failed-solid)"));
    assert!(html.contains("/dags/dag/runs/run-b/tasks/group/loop"));
    assert!(html.contains("region_id=region"));
}

#[test]
fn pool_bar_keeps_deferred_as_info_until_it_consumes_slots() {
    let html = render(rsx! {
        PoolBar {
            slots: PoolSlots::new(128, 0, 0, 0, 1),
            total_slots: 128,
            pool_name: Some("default_pool".to_string()),
        }
    });
    assert!(html.contains("Deferred: 1"));
    assert!(!html.contains("task_state=deferred"));
    assert!(!html.contains("task_state=running"));

    let html = render(rsx! {
        PoolBar {
            slots: PoolSlots::new(127, 0, 0, 0, 1),
            total_slots: 128,
            pool_name: Some("default_pool".to_string()),
            include_deferred: true,
        }
    });
    assert!(html.contains("task_state=deferred"));
}

#[test]
fn pool_bar_links_used_slots_and_formats_thousands() {
    let html = render(rsx! {
        PoolBar {
            slots: PoolSlots::new(8766, 1234, 0, 0, 2345),
            total_slots: 10_000,
            pool_name: Some("default_pool".to_string()),
        }
    });
    assert!(html.contains("8,766"));
    assert!(html.contains("1,234"));
    assert!(html.contains("Deferred: 2,345"));
    assert!(html.contains("task_state=running"));
    assert!(html.contains("pool_name_pattern=default_pool"));
}

#[test]
fn translates_the_chart_labels_with_the_upstream_keys() {
    let entries = vec![duration_entry(
        TaskState::Success,
        "2024-03-14T09:59:00Z",
        "2024-03-14T10:00:00Z",
        "2024-03-14T10:05:00Z",
    )];
    let html = render(rsx! {
        DurationChart {
            entries,
            kind: DurationKind::DagRun,
            width_px: Some(800.0),
            now_ms: Some(0),
            language: "de".to_string(),
        }
    });
    assert!(html.contains("Letzter Dag Lauf"));
    assert!(html.contains("Zeit in der Warteschlange"));
    assert!(html.contains("Gesamt: 6 Min."));

    let html = render(rsx! {
        LoopHistoryChart {
            runs: vec![LoopHistoryRun {
                run_id: "run-a".to_string(),
                status: LoopRunStatus::RanToCap,
                iterations_ran: 3,
                max_iterations: 3,
                loop_region_id: None,
            }],
            dag_id: "dag".to_string(),
            group_id: "loop".to_string(),
            width_px: Some(800.0),
            language: "de".to_string(),
        }
    });
    assert!(html.contains("Iterationen pro Lauf"));
    assert!(html.contains("Median der Iterationen"));
    assert!(html.contains("Erreicht das Limit"));
    assert!(html.contains("Begrenzung: 3"));

    let html = render(rsx! {
        PoolBar {
            slots: PoolSlots::new(10, 2, 1, 1, 1),
            total_slots: 14,
            pool_name: Some("default_pool".to_string()),
            language: "de".to_string(),
        }
    });
    assert!(html.contains("Geplant: 1"));
    assert!(html.contains("Delegiert: 1"));

    let html = render(rsx! {
        SlowestTaskInstancesChart {
            items: Vec::new(),
            width_px: Some(800.0),
            language: "de".to_string(),
        }
    });
    assert!(html.contains("Keine abgeschlossenen Task Instanzen in diesem Bereich"));
}

#[test]
fn unlimited_pool_shows_infinity_and_still_sizes_slots() {
    let html = render(rsx! {
        PoolBar {
            slots: PoolSlots::new(-1, 5, 0, 0, 0),
            total_slots: -1,
            dashboard: true,
        }
    });
    assert!(html.contains("∞"));
    assert!(html.contains("flex:5"));
}
