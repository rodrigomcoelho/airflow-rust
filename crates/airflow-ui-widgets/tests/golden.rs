//! Golden layout tests against elkjs 0.12.1.
//!
//! Each `tests/golden/<name>.json` fixture contains the structure plus layout
//! options; `<name>.expected.json` is generated once by
//! `scripts/generate-golden.mjs` with elkjs 0.12.1 and the same
//! `max(200, len * 9)` text measurement the server uses. Regenerate the expected
//! files only when a fixture or the upstream graph builder changes, then review
//! the position diff.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use airflow_ui_widgets::graph::{Direction, GraphStructure, LayoutOptions, compute_layout};
use serde::Deserialize;

#[derive(Deserialize)]
struct Fixture {
    options: FixtureOptions,
    structure: GraphStructure,
}

#[derive(Deserialize)]
struct FixtureOptions {
    direction: Direction,
    #[serde(default)]
    open_group_ids: Vec<String>,
}

#[derive(Deserialize)]
struct Expected {
    width: f64,
    height: f64,
    nodes: Vec<ExpectedNode>,
    edges: Vec<ExpectedEdge>,
}

#[derive(Deserialize)]
struct ExpectedNode {
    id: String,
    x: f64,
    y: f64,
    width: f64,
    height: f64,
}

#[derive(Deserialize)]
struct ExpectedEdge {
    id: String,
    source: String,
    target: String,
    sections: Vec<Vec<ExpectedPoint>>,
    labels: Vec<ExpectedPoint>,
}

#[derive(Deserialize)]
struct ExpectedPoint {
    x: f64,
    y: f64,
}

const TOLERANCE: f64 = 0.01;

fn assert_close(actual: f64, expected: f64, context: &str) {
    assert!(
        (actual - expected).abs() <= TOLERANCE,
        "{context}: expected {expected}, got {actual}"
    );
}

#[test]
fn layouts_match_elkjs_0_12_1() {
    let golden_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden");
    let mut checked = 0;

    for entry in fs::read_dir(&golden_dir).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        if !name.ends_with(".json") || name.ends_with(".expected.json") {
            continue;
        }

        let fixture: Fixture = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        let expected: Expected = serde_json::from_str(
            &fs::read_to_string(path.with_extension("expected.json")).unwrap(),
        )
        .unwrap();

        let layout = compute_layout(
            &fixture.structure,
            &LayoutOptions {
                direction: fixture.options.direction,
                open_group_ids: fixture.options.open_group_ids,
                ..LayoutOptions::default()
            },
        )
        .unwrap();

        assert_close(layout.width, expected.width, &format!("{name} root width"));
        assert_close(
            layout.height,
            expected.height,
            &format!("{name} root height"),
        );

        let nodes: BTreeMap<&str, _> = layout
            .nodes
            .iter()
            .map(|node| (node.id.as_str(), node))
            .collect();
        assert_eq!(nodes.len(), expected.nodes.len(), "{name}: node count");
        for expected_node in &expected.nodes {
            let context = format!("{name} node {}", expected_node.id);
            let node = nodes
                .get(expected_node.id.as_str())
                .unwrap_or_else(|| panic!("{context}: missing"));
            assert_close(node.x, expected_node.x, &format!("{context} x"));
            assert_close(node.y, expected_node.y, &format!("{context} y"));
            assert_close(node.width, expected_node.width, &format!("{context} width"));
            assert_close(
                node.height,
                expected_node.height,
                &format!("{context} height"),
            );
        }

        let edges: BTreeMap<&str, _> = layout
            .edges
            .iter()
            .map(|edge| (edge.id.as_str(), edge))
            .collect();
        assert_eq!(edges.len(), expected.edges.len(), "{name}: edge count");
        for expected_edge in &expected.edges {
            let context = format!("{name} edge {}", expected_edge.id);
            let edge = edges
                .get(expected_edge.id.as_str())
                .unwrap_or_else(|| panic!("{context}: missing"));
            assert_eq!(edge.source, expected_edge.source, "{context}: source");
            assert_eq!(edge.target, expected_edge.target, "{context}: target");
            assert_eq!(
                edge.sections.len(),
                expected_edge.sections.len(),
                "{context}: section count"
            );
            for (section, expected_section) in edge.sections.iter().zip(&expected_edge.sections) {
                let points: Vec<(&f64, &f64)> =
                    std::iter::once((&section.start_point.x, &section.start_point.y))
                        .chain(section.bend_points.iter().map(|point| (&point.x, &point.y)))
                        .chain(std::iter::once((
                            &section.end_point.x,
                            &section.end_point.y,
                        )))
                        .collect();
                assert_eq!(
                    points.len(),
                    expected_section.len(),
                    "{context}: point count"
                );
                for ((x, y), expected_point) in points.iter().zip(expected_section) {
                    assert_close(**x, expected_point.x, &format!("{context} section x"));
                    assert_close(**y, expected_point.y, &format!("{context} section y"));
                }
            }
            assert_eq!(
                edge.labels.len(),
                expected_edge.labels.len(),
                "{context}: label count"
            );
            for (label, expected_label) in edge.labels.iter().zip(&expected_edge.labels) {
                assert_close(
                    label.x.unwrap_or_default(),
                    expected_label.x,
                    &format!("{context} label x"),
                );
                assert_close(
                    label.y.unwrap_or_default(),
                    expected_label.y,
                    &format!("{context} label y"),
                );
            }
        }

        checked += 1;
    }

    assert!(
        checked >= 5,
        "expected at least five golden fixtures, got {checked}"
    );
}
