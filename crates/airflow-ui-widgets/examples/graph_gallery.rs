//! Static graph fixture for visual review: the SVG renderer with pan/zoom, minimap, an open task
//! group, edge labels and Dag-run states, in light and dark token scopes. Run:
//!
//! ```sh
//! cargo run -p airflow-ui-widgets --example graph_gallery
//! ```

use std::collections::BTreeMap;
use std::fmt::Write as _;

use airflow_ui_kit::stylesheet;
use airflow_ui_widgets::graph::{
    Direction, GRAPH_CSS, GraphEdge, GraphLayout, GraphNode, GraphStructure, GraphView,
    LayoutOptions, NodeState, NodeType, SetupTeardownType, compute_layout,
};
use dioxus::prelude::*;

fn main() {
    let output = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "target/ui-graph/graph.html".to_string());
    let body = dioxus_ssr::render_element(rsx! { Gallery {} });
    let mut html = String::new();
    write!(
        html,
        "<!doctype html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n\
         <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n\
         <title>Airflow 3.4.0 graph</title>\n<style>\n{}</style>\n<style>\n{GRAPH_CSS}\n\
         .gallery {{ display:flex; gap:24px; padding:16px; }}\n\
         .gallery > section {{ flex:1; min-width:0; height:720px; border:1px solid var(--chakra-colors-border); background:var(--chakra-colors-bg); }}\n\
         .gallery h2 {{ margin:8px 12px; font-size:14px; }}\n\
         .gallery .airflow-graph {{ height:680px; }}\n\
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
    let layout = layout();
    let states = states();
    rsx! {
        div { class: "gallery",
            section { class: "light",
                h2 { "Light" }
                GraphView {
                    layout: layout.clone(),
                    states: states.clone(),
                    selected_node_id: Some("extract".to_string()),
                }
            }
            section { class: "dark",
                h2 { "Dark" }
                GraphView {
                    layout,
                    states,
                    selected_node_id: Some("transform.clean".to_string()),
                }
            }
        }
    }
}

fn layout() -> GraphLayout {
    compute_layout(
        &structure(),
        &LayoutOptions {
            direction: Direction::Right,
            open_group_ids: vec!["transform".to_string()],
            dag_version: Some(3),
            ..LayoutOptions::default()
        },
    )
    .expect("the fixture graph lays out")
}

fn structure() -> GraphStructure {
    GraphStructure {
        nodes: vec![
            GraphNode {
                operator: Some("BashOperator".to_string()),
                setup_teardown_type: Some(SetupTeardownType::Setup),
                ..GraphNode::new("start", "start", NodeType::Task)
            },
            GraphNode::new("extract", "extract", NodeType::Task),
            GraphNode {
                children: Some(vec![
                    GraphNode {
                        operator: Some("PythonOperator".to_string()),
                        ..GraphNode::new("transform.clean", "clean", NodeType::Task)
                    },
                    GraphNode {
                        operator: Some("PythonOperator".to_string()),
                        is_mapped: Some(true),
                        ..GraphNode::new("transform.load", "load", NodeType::Task)
                    },
                ]),
                ..GraphNode::new("transform", "transform", NodeType::Task)
            },
            GraphNode {
                operator: Some("PythonOperator".to_string()),
                is_loop: Some(true),
                loop_max_iterations: Some(3),
                ..GraphNode::new("report", "report", NodeType::Task)
            },
        ],
        edges: vec![
            GraphEdge {
                label: Some("dataset ready".to_string()),
                ..GraphEdge::new("start", "extract")
            },
            GraphEdge::new("extract", "transform"),
            GraphEdge::new("transform.clean", "transform.load"),
            GraphEdge::new("transform", "report"),
        ],
    }
}

fn states() -> BTreeMap<String, NodeState> {
    BTreeMap::from([
        (
            "start".to_string(),
            NodeState {
                state: Some("success".to_string()),
                child_states: BTreeMap::from([("success".to_string(), 1)]),
            },
        ),
        (
            "extract".to_string(),
            NodeState {
                state: Some("running".to_string()),
                child_states: BTreeMap::from([("running".to_string(), 1)]),
            },
        ),
        (
            "transform".to_string(),
            NodeState {
                state: Some("failed".to_string()),
                child_states: BTreeMap::from([
                    ("failed".to_string(), 1),
                    ("success".to_string(), 1),
                ]),
            },
        ),
        (
            "transform.clean".to_string(),
            NodeState {
                state: Some("success".to_string()),
                child_states: BTreeMap::from([("success".to_string(), 1)]),
            },
        ),
        (
            "transform.load".to_string(),
            NodeState {
                state: Some("up_for_retry".to_string()),
                child_states: BTreeMap::from([
                    ("failed".to_string(), 2),
                    ("success".to_string(), 1),
                ]),
            },
        ),
        (
            "report".to_string(),
            NodeState {
                state: Some("scheduled".to_string()),
                child_states: BTreeMap::from([("scheduled".to_string(), 1)]),
            },
        ),
    ])
}
