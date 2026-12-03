use airflow_cli_dags::{DagRow, table};

const ROWS: &str = include_str!("fixtures/dags-rows.json");
const GOLDEN: &str = include_str!("fixtures/dags-list.stdout");

#[test]
fn renders_the_recorded_stdout_byte_for_byte() {
    let rows: Vec<DagRow> = serde_json::from_str(ROWS).expect("fixture rows parse");
    assert_eq!(table(&rows), GOLDEN);
}

#[test]
fn every_line_is_the_piped_console_width() {
    let rows: Vec<DagRow> = serde_json::from_str(ROWS).expect("fixture rows parse");
    let rendered = table(&rows);
    assert!(rendered.ends_with('\n'));
    assert!(rendered.lines().all(|line| line.chars().count() == 200));
}
