//! SSR render tests for the log viewer.

use std::collections::BTreeSet;

use airflow_ui_widgets::logs::model::{
    LogDisplayOptions, LogFilters, LogLevel, LogParseOptions, LogRecord, LogsLabels, StructuredLog,
    parse_logs, visible_logs,
};
use airflow_ui_widgets::logs::view::{LogsView, TaskLogContent};
use dioxus::prelude::*;
use serde_json::Value;

fn render(view: Element) -> String {
    dioxus_ssr::render_element(view)
}

fn structured(event: &str, level: &str, logger: &str, timestamp: &str) -> LogRecord {
    LogRecord::Structured(StructuredLog {
        timestamp: Some(timestamp.into()),
        level: Some(level.into()),
        event: event.into(),
        logger: Some(logger.into()),
        fields: vec![("logger".into(), Value::String(logger.into()))],
        details: Vec::new(),
    })
}

fn records() -> Vec<LogRecord> {
    vec![
        structured(
            "starting attempt",
            "info",
            "task.stdout",
            "2025-09-11T17:44:52.597476Z",
        ),
        LogRecord::Text("::group::Pre Execute".into()),
        structured(
            "inside group",
            "warning",
            "task.stdout",
            "2025-09-11T17:44:52.597500Z",
        ),
        LogRecord::Text("::endgroup::".into()),
        LogRecord::Text("\u{1b}[31mplain red\u{1b}[0m".into()),
    ]
}

#[test]
fn renders_the_toolbar_and_the_open_rows() {
    let html = render(rsx! {
        LogsView { records: records(), task_id: "extract".to_string() }
    });

    assert!(html.contains("airflow-logs"));
    assert!(html.contains("All Log Levels"), "{html}");
    assert!(html.contains("Search logs..."));
    assert!(html.contains("log-search-input"));
    assert!(html.contains("data-testid=\"log-settings-button\""));
    assert!(html.contains("data-testid=\"download-logs-button\""));
    // The first structured line is open; the group is collapsed by default.
    assert!(html.contains("starting attempt"));
    assert!(html.contains("INFO"));
    assert!(html.contains("2025-09-11 17:44:52"));
    assert!(html.contains("Pre Execute"));
    assert!(html.contains("▶"));
    assert!(!html.contains("inside group"));
    // Plain ANSI line keeps its colour span and text.
    assert!(html.contains("plain red"));
    assert!(html.contains("var(--chakra-colors-red-fg)"));
    assert!(html.contains("virtual-scroll-container"));
    assert!(html.contains("virtualized-list"));
}

#[test]
fn level_and_source_filters_hide_structured_lines() {
    let html = render(rsx! {
        LogsView {
            records: records(),
            filters: LogFilters { levels: vec![LogLevel::Error], sources: Vec::new() },
        }
    });
    assert!(!html.contains("starting attempt"));
    assert!(html.contains("plain red"));

    let html = render(rsx! {
        LogsView {
            records: records(),
            filters: LogFilters { levels: Vec::new(), sources: vec!["other".into()] },
        }
    });
    assert!(!html.contains("starting attempt"));
    assert!(html.contains("plain red"));
}

#[test]
fn display_toggles_hide_timestamp_level_and_source() {
    let html = render(rsx! {
        LogsView {
            records: records(),
            display: LogDisplayOptions {
                show_timestamp: false,
                show_level: false,
                show_source: true,
                wrap: true,
            },
        }
    });
    assert!(!html.contains("2025-09-11 17:44:52"));
    assert!(!html.contains(">INFO<"));
    assert!(html.contains("airflow-logs__key\">source"));
    assert!(html.contains("task.stdout"));
    assert!(html.contains("airflow-logs__code--wrap"));
}

#[test]
fn pending_try_shows_the_alert_and_the_previous_try_button() {
    let tries = vec![
        airflow_ui_widgets::logs::view::LogTry {
            try_number: 1,
            state: Some(airflow_ui_kit::TaskState::Failed),
        },
        airflow_ui_widgets::logs::view::LogTry {
            try_number: 2,
            state: Some(airflow_ui_kit::TaskState::UpForRetry),
        },
    ];
    let html = render(rsx! {
        LogsView {
            records: records(),
            tries,
            selected_try: Some(2),
            pending_try: true,
            task_state: airflow_ui_kit::TaskState::UpForRetry,
        }
    });
    assert!(html.contains("airflow-logs__alert"));
    assert!(html.contains("Try 2 is waiting to retry."));
    assert!(html.contains("This try hasn&#39;t started yet."), "{html}");
    assert!(html.contains("View logs for failed try 1"));
    assert!(!html.contains("virtual-scroll-container"));
}

#[test]
fn external_log_link_and_try_buttons_render() {
    let tries = vec![
        airflow_ui_widgets::logs::view::LogTry {
            try_number: 1,
            state: Some(airflow_ui_kit::TaskState::Failed),
        },
        airflow_ui_widgets::logs::view::LogTry {
            try_number: 2,
            state: None,
        },
    ];
    let html = render(rsx! {
        LogsView {
            records: records(),
            tries,
            selected_try: Some(2),
            external_log: Some(airflow_ui_widgets::logs::view::ExternalLog {
                name: "s3".into(),
                url: "https://example.com/log".into(),
                try_number: 1,
            }),
        }
    });
    assert!(html.contains("log-attempt-select-button-1"));
    assert!(html.contains("log-attempt-select-button-2"));
    assert!(html.contains("https://example.com/log"));
    assert!(html.contains("View logs in s3 (attempt 2)"));
}

#[component]
fn ContentFixture(records: Vec<LogRecord>) -> Element {
    let parsed = parse_logs(
        &records,
        &LogParseOptions {
            timezone: "UTC".into(),
            ..LogParseOptions::default()
        },
    );
    let visible = visible_logs(&parsed.entries, &BTreeSet::new());
    rsx! {
        TaskLogContent {
            labels: LogsLabels::default(),
            entries: parsed.entries.clone(),
            visible,
            display: parsed.display.clone(),
            search_query: Some("plain".to_string()),
            visible_matches: [1usize].into_iter().collect(),
            current_match: Some(1),
            on_toggle_group: move |_| {},
        }
    }
}

#[test]
fn search_highlights_the_current_text_row() {
    let html = render(rsx! {
        ContentFixture { records: vec![
            LogRecord::Text("first".into()),
            LogRecord::Text("plain red".into()),
        ] }
    });
    assert!(html.contains("airflow-logs__row--current"));
    assert!(html.contains("<mark"));
    assert!(html.contains("plain"));
}

#[component]
fn GroupFixture() -> Element {
    let records = vec![
        LogRecord::Text("::group::Outer".into()),
        LogRecord::Text("outer".into()),
    ];
    let parsed = parse_logs(&records, &LogParseOptions::default());
    let visible = visible_logs(&parsed.entries, &BTreeSet::new());
    rsx! {
        TaskLogContent {
            labels: LogsLabels::default(),
            entries: parsed.entries.clone(),
            visible,
            display: parsed.display.clone(),
            on_toggle_group: move |_| {},
        }
    }
}

#[test]
fn collapsed_group_headers_render_with_the_marker() {
    let html = render(rsx! { GroupFixture {} });
    assert!(html.contains("group-header-0"));
    assert!(html.contains("▶"));
    assert!(!html.contains(">outer<"));
}
