//! Runs the log parser over a small NDJSON fixture and prints the viewer rows
//! and the download payload. `cargo run -p airflow-ui-widgets --example logs`.

use airflow_ui_widgets::logs::model::{
    LogFilters, LogLevel, LogParseOptions, LogsLabels, download_text, parse_content, parse_logs,
};

fn main() {
    let raw = r#"
{"timestamp":"2025-09-11T17:44:52.597476Z","level":"info","event":"starting attempt","logger":"task.stdout","ti_id":"ti-1","dag_id":"canary","task_id":"extract","run_id":"scheduled__1","try_number":1}
{"timestamp":"2025-09-11T17:44:52.597500Z","level":"info","event":"::group::Pre Execute","logger":"task.stdout"}
{"timestamp":"2025-09-11T17:44:52.597550Z","level":"warning","event":"\u001b[33minside group\u001b[0m","logger":"task.stdout"}
{"timestamp":"2025-09-11T17:44:52.597560Z","level":"info","event":"::endgroup::","logger":"task.stdout"}
{"timestamp":"2025-09-11T17:44:52.597600Z","level":"error","event":"boom","logger":"task.stdout","error_detail":[{"exc_type":"ValueError","exc_value":"bad value","frames":[{"filename":"/opt/airflow/dags/canary.py","lineno":7,"line":"raise ValueError()","name":"run"}]}]}
"#;

    let records = parse_content(raw);
    let options = LogParseOptions {
        filters: LogFilters {
            levels: Vec::new(),
            sources: Vec::new(),
        },
        timezone: "UTC".into(),
        labels: LogsLabels::default(),
        ..LogParseOptions::default()
    };
    let parsed = parse_logs(&records, &options);

    for entry in &parsed.entries {
        let line = entry
            .line_number
            .map(|number| format!("{number:>3}"))
            .unwrap_or_else(|| "   ".to_string());
        println!("{line} {}", entry.text);
    }
    println!("sources: {:?}", parsed.sources);

    let errors = LogParseOptions {
        filters: LogFilters {
            levels: vec![LogLevel::Error],
            sources: Vec::new(),
        },
        ..options.clone()
    };
    let download = download_text(&records, &errors);
    println!("--- download (error only) ---\n{download}");

    assert!(
        parsed
            .entries
            .iter()
            .any(|entry| entry.text.contains("Pre Execute"))
    );
    assert!(
        parsed
            .entries
            .iter()
            .any(|entry| entry.text.contains("ValueError: bad value"))
    );
    assert!(download.contains("boom"));
    assert!(!download.contains("inside group"));
}
