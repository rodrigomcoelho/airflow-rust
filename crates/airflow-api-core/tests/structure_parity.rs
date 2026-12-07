//! Replays the `GET /ui/structure/structure_data` responses captured from Apache Airflow 3.4.0
//! over the `ui_parity_states` fixture Dag. The serialized `data->'dag'` document comes from the
//! reference database; the expected JSON is the reference endpoint's body.

use airflow_api_core::ui::structure::{StructureQuery, structure_from_dag};
use serde_json::Value;

fn dag() -> Value {
    serde_json::from_str(include_str!("fixtures/ui_parity_states.dag.json"))
        .expect("valid serialized Dag fixture")
}

fn expected(name: &str) -> Value {
    let body = match name {
        "default" => include_str!("fixtures/ui_parity_states.default.json"),
        "subset_task" => include_str!("fixtures/ui_parity_states.subset_task.json"),
        "subset_group" => include_str!("fixtures/ui_parity_states.subset_group.json"),
        "subset_depth" => include_str!("fixtures/ui_parity_states.subset_depth.json"),
        "subset_missing" => include_str!("fixtures/ui_parity_states.subset_missing.json"),
        other => panic!("unknown fixture {other}"),
    };
    serde_json::from_str(body).expect("valid reference response")
}

fn actual(query: StructureQuery) -> Value {
    serde_json::to_value(structure_from_dag(&dag(), &query, "topological"))
        .expect("the structure serializes")
}

#[test]
fn default_response_matches_the_reference() {
    assert_eq!(actual(StructureQuery::default()), expected("default"));
}

#[test]
fn task_subset_matches_the_reference() {
    assert_eq!(
        actual(StructureQuery {
            root: Some("group_a.group_first".to_string()),
            include_upstream: true,
            include_downstream: true,
            ..StructureQuery::default()
        }),
        expected("subset_task")
    );
}

#[test]
fn group_root_subset_matches_the_reference() {
    assert_eq!(
        actual(StructureQuery {
            root: Some("group_a".to_string()),
            ..StructureQuery::default()
        }),
        expected("subset_group")
    );
}

#[test]
fn depth_limited_subset_matches_the_reference() {
    assert_eq!(
        actual(StructureQuery {
            root: Some("state_success".to_string()),
            include_downstream: true,
            depth: Some(1),
            ..StructureQuery::default()
        }),
        expected("subset_depth")
    );
}

#[test]
fn missing_root_returns_an_empty_graph() {
    assert_eq!(
        actual(StructureQuery {
            root: Some("nope".to_string()),
            include_upstream: true,
            ..StructureQuery::default()
        }),
        expected("subset_missing")
    );
}
