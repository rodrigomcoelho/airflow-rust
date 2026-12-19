//! SSR render of the detail shell for a fixture Dag. No query client or server function runs; this
//! pins the markup the Wave 2 routes hydrate and the visual harness screenshots.

use airflow_ui::detail::breadcrumb::{BreadcrumbLabels, SwitchOption};
use airflow_ui::detail::layout::{DetailLayoutView, LayoutLabels};
use airflow_ui::detail::model::{CrumbInput, DagView, DetailDag, DetailRun, NavTab};
use airflow_ui::detail::pause::PauseLabels;
use airflow_ui::detail::trigger::TriggerLabels;
use dioxus::prelude::*;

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
            draining_tooltip: "Draining {{dagDisplayName}}".into(),
            drain: "Drain then pause".into(),
            pause_now: "Pause now".into(),
            drain_prompt: "Runs are in progress".into(),
            confirm: "Confirm".into(),
            cancel: "Cancel".into(),
        },
        trigger: TriggerLabels {
            title: "Trigger Dag".into(),
            button: "Trigger".into(),
            logical_date: "Logical Date".into(),
            run_id: "Run ID".into(),
            run_id_help: "Optional".into(),
            note: "Dag Run Note".into(),
            note_placeholder: "Add a note...".into(),
            conf: "Conf".into(),
            data_interval: "Data Interval".into(),
            data_interval_auto: "Auto".into(),
            data_interval_manual: "Manual".into(),
            interval_start: "Start".into(),
            interval_end: "End".into(),
            partition_key: "Partition Key".into(),
            partition_key_help: "Optional".into(),
            dag_start_end_both: "start {{startDate}}, end {{endDate}}".into(),
            dag_start_end_start: "start {{startDate}}".into(),
            dag_start_end_end: "end {{endDate}}".into(),
            no_task_will_run: "No task will run.".into(),
            paused_title: "Dag is paused".into(),
            unpause: "Unpause".into(),
            unpause_description: "Unpause".into(),
            drain: "Drain".into(),
            drain_description: "Drain".into(),
            keep_paused: "Keep paused".into(),
            keep_paused_description: "Keep paused".into(),
            unfinished_runs: "1 unfinished".into(),
            trigger_options: "Trigger options".into(),
            trigger_again: "Trigger again with this config".into(),
            edit_config: "Edit config and trigger".into(),
            manual_run_denied: "Manual runs are not allowed for this Dag".into(),
            cancel: "Cancel".into(),
            close: "Close".into(),
            invalid_conf: String::new(),
            invalid_date: String::new(),
            invalid_interval: String::new(),
        },
        status_deactivated: "Deactivated".into(),
        show_details_panel: "Show Details Panel".into(),
        collapse_details_panel: "Collapse Details Panel".into(),
    }
}

fn fixture() -> DetailDag {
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
        start_date: None,
        end_date: None,
        params: serde_json::json!({}),
        has_unfinished_runs: Some(true),
    }
}

fn render() -> String {
    dioxus_ssr::render_element(rsx! { ShellFixture {} })
}

#[component]
fn ShellFixture() -> Element {
    rsx! {
        DetailLayoutView {
            dag: fixture(),
            run: Some(DetailRun {
                run_id: "scheduled__2026-01-02".into(),
                state: Some("running".into()),
                conf: Some(serde_json::json!({"limit": 3})),
            }),
            breadcrumb: CrumbInput {
                dag_id: "canary".into(),
                dag_display_name: "Canary".into(),
                run_id: Some("scheduled__2026-01-02".into()),
                run_state: Some("running".into()),
                ..Default::default()
            },
            tabs: vec![
                NavTab::new("Overview", "/dags/canary"),
                NavTab::new("Details", "/dags/canary/details"),
                NavTab::new("Review", "/dags/canary/plugin/review")
                    .with_icon(Some("/static/rust-ui/plugin.svg".into()))
                    .with_show_icon_with_label(true),
            ],
            current_path: "/dags/canary".to_string(),
            view: DagView::Grid,
            loading: true,
            labels: labels(),
            dag_options: vec![SwitchOption {
                label: "Canary".into(),
                state: Some("running".into()),
                href: "/dags/canary".into(),
            }],
            run_options: vec![SwitchOption {
                label: "scheduled__2026-01-02".into(),
                state: Some("running".into()),
                href: "/dags/canary/runs/scheduled__2026-01-02".into(),
            }],
            timezone: "UTC".to_string(),
            header: Some(rsx! { div { "fixture header" } }),
            panel: Some(rsx! { div { "fixture panel" } }),
            on_pause_change: move |_| {},
            on_triggered: move |_| {},
            on_navigate: move |_| {},
            div { class: "fixture-outlet", "fixture outlet" }
        }
    }
}

#[test]
fn the_shell_renders_the_header_breadcrumb_tabs_and_split() {
    let html = render();
    assert!(html.contains(r#"data-testid="main-panel""#), "{html}");
    assert!(html.contains(r#"data-testid="dag-breadcrumb""#));
    assert!(html.contains("Canary"));
    assert!(html.contains("scheduled__2026-01-02"));
    assert_eq!(html.matches(r#"aria-current="page""#).count(), 1);
    assert!(html.contains("data-testid=\"toggle-pause\""));
    assert!(html.contains("data-testid=\"trigger-dag-button\""));
    assert!(html.contains("class=\"detail-split__handle\""));
    assert!(html.contains("fixture header"));
    assert!(html.contains("fixture panel"));
    assert!(html.contains("fixture outlet"));
    assert!(html.contains("class=\"detail-progress\""));
    assert!(html.contains("visibility:visible"));
    assert!(html.contains("/static/rust-ui/plugin.svg"));
    assert!(html.contains("data-testid=\"switch-dag\""));
    assert!(html.contains("data-testid=\"switch-dag-run\""));
    assert!(!html.contains("data-testid=\"show-details-panel\""));
}

#[component]
fn StaleFixture() -> Element {
    let mut dag = fixture();
    dag.is_stale = true;
    rsx! {
        DetailLayoutView {
            dag,
            breadcrumb: CrumbInput {
                dag_id: "canary".into(),
                dag_display_name: "Canary".into(),
                ..Default::default()
            },
            tabs: Vec::<NavTab>::new(),
            current_path: "/dags/canary".to_string(),
            view: DagView::Grid,
            labels: labels(),
            on_pause_change: move |_| {},
            on_triggered: move |_| {},
            on_navigate: move |_| {},
            div { "outlet" }
        }
    }
}

#[test]
fn the_stale_chip_and_the_hidden_actions_follow_the_dag_record() {
    let html = dioxus_ssr::render_element(rsx! { StaleFixture {} });
    assert!(html.contains("Deactivated"));
    assert!(!html.contains("data-testid=\"toggle-pause\""));
    assert!(html.contains("data-testid=\"trigger-dag-button\""));
}
