//! SSR render tests for the graph component and the standalone SVG export.

use std::collections::BTreeMap;

use airflow_ui_widgets::graph::{
    AssetConditionType, Direction, EdgeLabel, EdgeSection, EdgeType, GraphEdge, GraphKind,
    GraphLayout, GraphNode, GraphStructure, GraphView, LayoutEdge, LayoutNode, LayoutOptions,
    NodeState, NodeType, Point, SetupTeardownType, Viewport, compute_layout, export_svg,
};
use dioxus::prelude::*;

fn render(view: Element) -> String {
    dioxus_ssr::render_element(view)
}

fn task(id: &str, label: &str) -> GraphNode {
    GraphNode::new(id, label, NodeType::Task)
}

fn simple_layout() -> GraphLayout {
    let structure = GraphStructure {
        nodes: vec![task("extract", "extract"), task("transform", "transform")],
        edges: vec![GraphEdge::new("extract", "transform")],
    };
    compute_layout(&structure, &LayoutOptions::default()).unwrap()
}

#[test]
fn renders_nodes_edges_labels_and_dots() {
    let mut edge = GraphEdge::new("extract", "transform");
    edge.label = Some("data".to_string());
    edge.is_setup_teardown = Some(true);
    let structure = GraphStructure {
        nodes: vec![task("extract", "extract"), task("transform", "transform")],
        edges: vec![edge],
    };
    let layout = compute_layout(&structure, &LayoutOptions::default()).unwrap();
    let html = render(rsx! {
        GraphView { layout }
    });

    assert!(html.contains("airflow-graph__svg"));
    assert!(html.contains(r#"data-node-id="extract""#));
    assert!(html.contains(r#"data-edge-id="extract-transform""#));
    assert!(html.contains(">data</text>"));
    assert!(html.contains(r#"stroke-dasharray="10,5""#));
    assert!(html.contains("airflow-graph-dots"));
    assert!(html.contains("airflow-graph__controls"));
    assert!(html.contains("airflow-graph__minimap"));
}

#[test]
fn renders_every_node_type() {
    let nodes = vec![
        task("task", "task"),
        GraphNode {
            node_type: NodeType::Dag,
            ..GraphNode::new("dag", "dag", NodeType::Dag)
        },
        GraphNode::new("asset", "asset", NodeType::Asset),
        GraphNode::new("alias", "alias", NodeType::AssetAlias),
        GraphNode::new("condition", "condition", NodeType::AssetCondition),
        GraphNode::new("join", "join", NodeType::Join),
        GraphNode::new("sensor", "sensor", NodeType::Sensor),
        GraphNode::new("trigger", "trigger", NodeType::Trigger),
        GraphNode::new("name", "name", NodeType::AssetNameRef),
        GraphNode::new("uri", "uri", NodeType::AssetUriRef),
        GraphNode {
            asset_condition_type: Some(AssetConditionType::AndGate),
            ..GraphNode::new("condition", "condition", NodeType::AssetCondition)
        },
    ];
    let layout = compute_layout(
        &GraphStructure {
            nodes,
            edges: Vec::new(),
        },
        &LayoutOptions::default(),
    )
    .unwrap();
    let html = render(rsx! {
        GraphView { layout, show_minimap: false, show_controls: false }
    });

    for id in [
        "task",
        "dag",
        "asset",
        "alias",
        "condition",
        "join",
        "sensor",
        "trigger",
        "name",
        "uri",
    ] {
        assert!(
            html.contains(&format!(r#"data-node-id="{id}""#)),
            "missing {id}"
        );
    }
    assert!(html.contains("AND"));
    assert!(html.contains(r#"r="5""#));
}

#[test]
fn the_page_draws_asset_and_dag_nodes_as_html() {
    #[component]
    fn Page(layout: GraphLayout) -> Element {
        let page_node = use_callback(|node: LayoutNode| rsx! { b { "{node.label}" } });
        rsx! { GraphView { layout, page_node, kind: GraphKind::Asset } }
    }
    let layout = compute_layout(
        &GraphStructure {
            nodes: vec![
                GraphNode::new("dag:d", "d", NodeType::Dag),
                GraphNode::new("asset:1", "raw", NodeType::Asset),
                task("task:t", "t"),
            ],
            edges: vec![GraphEdge::new("dag:d", "asset:1")],
        },
        &LayoutOptions::default(),
    )
    .unwrap();
    let html = render(rsx! { Page { layout: layout.clone() } });

    assert!(html.contains("<b>d</b>") && html.contains("<b>raw</b>"));
    assert!(html.contains(r#"data-testid="rf__node-asset:1""#));
    assert!(html.contains(r#"data-testid="rf__edge-dag:d-asset:1""#));
    // Each node is drawn once: the page's two as HTML, the task as a card.
    assert_eq!(html.matches("data-node-id=").count(), 3);
    assert_eq!(html.matches(r#"class="airflow-graph__card""#).count(), 1);
    // The export has no page to draw them, so it keeps the cards.
    let svg = export_svg(&layout, &BTreeMap::new(), false);
    assert_eq!(svg.matches(r#"class="airflow-graph__card""#).count(), 3);
}

#[test]
fn group_toggle_and_open_groups_render() {
    let structure = GraphStructure {
        nodes: vec![
            GraphNode {
                children: Some(vec![task("a", "a"), task("b", "b")]),
                ..GraphNode::new("group", "group", NodeType::Task)
            },
            task("after", "after"),
        ],
        edges: vec![GraphEdge::new("a", "b"), GraphEdge::new("b", "after")],
    };

    let collapsed = compute_layout(&structure, &LayoutOptions::default()).unwrap();
    let html = render(rsx! {
        GraphView { layout: collapsed, show_minimap: false }
    });
    assert!(html.contains("+ 2 Tasks"));
    assert!(html.contains("Task Group"));

    let expanded = compute_layout(
        &structure,
        &LayoutOptions {
            open_group_ids: vec!["group".to_string()],
            ..LayoutOptions::default()
        },
    )
    .unwrap();
    let html = render(rsx! {
        GraphView { layout: expanded, show_minimap: false }
    });
    assert!(html.contains("- 2 Tasks"));
    assert!(html.contains(r#"data-node-id="a""#));
    assert!(html.contains(r#"data-edge-id="a-b""#));
}

#[test]
fn selection_marks_the_node_and_its_edges() {
    let layout = simple_layout();
    let html = render(rsx! {
        GraphView {
            layout,
            selected_node_id: Some("extract".to_string()),
            show_minimap: false,
            show_controls: false,
        }
    });

    assert!(html.contains(r#"stroke="var(--chakra-colors-blue-500)""#));
    assert!(html.contains(r#"stroke-width="3""#));
}

#[test]
fn long_task_labels_keep_their_tail_and_full_title() {
    let long = "mysql___d___dashboard___commerce___vbp___d___0";
    let mut layout = GraphLayout {
        width: 600.0,
        height: 300.0,
        nodes: vec![LayoutNode {
            id: "long".to_string(),
            label: long.to_string(),
            node_type: NodeType::Task,
            width: 216.0,
            height: 80.0,
            ..LayoutNode::default()
        }],
        edges: Vec::new(),
    };
    let html = render(rsx! {
        GraphView { layout: layout.clone(), show_minimap: false, show_controls: false }
    });
    assert!(html.contains("\u{2026}_vbp___d___0"), "{html}");
    assert!(html.contains(&format!("<title>{long}</title>")), "{html}");

    layout.nodes[0].tooltip = Some("Task Group".to_string());
    let html = render(rsx! {
        GraphView { layout, show_minimap: false, show_controls: false }
    });
    assert!(html.contains("<title>Task Group</title>"), "{html}");
    assert!(!html.contains(&format!("<title>{long}</title>")), "{html}");
}

#[test]
fn labels_are_escaped() {
    let layout = simple_layout();
    let mut layout = layout;
    layout.nodes[0].label = "<script>alert(1)</script>".to_string();
    let html = render(rsx! {
        GraphView { layout, show_minimap: false, show_controls: false }
    });

    assert!(!html.contains("<script>"));
    assert!(html.contains("&#60;script&#62;"));
}

#[test]
fn minimap_is_hidden_above_five_hundred_nodes() {
    let nodes: Vec<GraphNode> = (0..501)
        .map(|index| task(&format!("t{index}"), &format!("t{index}")))
        .collect();
    let layout = compute_layout(
        &GraphStructure {
            nodes,
            edges: Vec::new(),
        },
        &LayoutOptions::default(),
    )
    .unwrap();
    let html = render(rsx! {
        GraphView { layout, show_controls: false }
    });

    assert!(!html.contains("airflow-graph__minimap"));
}

#[test]
fn handles_loop_mapped_and_custom_colors() {
    let layout = GraphLayout {
        width: 600.0,
        height: 300.0,
        nodes: vec![
            LayoutNode {
                id: "loop".to_string(),
                label: "loop".to_string(),
                node_type: NodeType::Task,
                width: 400.0,
                height: 80.0,
                is_loop: true,
                loop_max_iterations: Some(10),
                ui_color: Some("purple.600".to_string()),
                ui_fgcolor: Some("#ffffff".to_string()),
                setup_teardown_type: Some(SetupTeardownType::Setup),
                ..LayoutNode::default()
            },
            LayoutNode {
                id: "mapped".to_string(),
                label: "mapped".to_string(),
                node_type: NodeType::Task,
                width: 216.0,
                height: 90.0,
                is_mapped: true,
                ..LayoutNode::default()
            },
        ],
        edges: Vec::new(),
    };
    let html = render(rsx! {
        GraphView { layout, show_minimap: false }
    });

    assert!(html.contains("↻ 10"));
    assert!(html.contains("↗"));
    assert!(html.contains("var(--chakra-colors-purple-600)"));
    assert!(html.contains(r##"fill="#ffffff""##));
    // No task-instance summaries: upstream renders no state row at all.
    assert!(!html.contains("airflow-graph__state-badge"));
    assert!(!html.contains("airflow-graph__state-bar"));
}

#[test]
fn task_instance_states_color_the_card_border_bar_and_minimap() {
    let structure = GraphStructure {
        nodes: vec![
            GraphNode {
                is_mapped: Some(true),
                ..task("extract", "extract")
            },
            GraphNode::group("group", "group", vec![task("group.a", "a")]),
            task("load", "load"),
        ],
        edges: vec![
            GraphEdge::new("extract", "load"),
            GraphEdge::new("group", "load"),
        ],
    };
    let layout = compute_layout(&structure, &LayoutOptions::default()).unwrap();
    let states = BTreeMap::from([
        (
            "extract".to_string(),
            NodeState {
                state: Some("failed".to_string()),
                child_states: BTreeMap::from([
                    ("failed".to_string(), 1),
                    ("success".to_string(), 2),
                ]),
            },
        ),
        (
            "group".to_string(),
            NodeState {
                state: Some("running".to_string()),
                child_states: BTreeMap::from([
                    ("running".to_string(), 1),
                    ("success".to_string(), 2),
                ]),
            },
        ),
    ]);
    let html = render(rsx! {
        GraphView { layout, states, show_controls: false }
    });

    // State border beats the neutral border; the badge and the proportional bar use the tokens.
    assert!(html.contains(r#"stroke="var(--chakra-colors-failed-solid)""#));
    assert!(html.contains(r#"data-state="failed""#));
    assert!(html.contains(">failed</text>"));
    assert!(html.contains("airflow-graph__state-bar"));
    assert!(html.contains(r#"data-state="success""#));
    // The collapsed group is coloured by its aggregate state in the minimap.
    assert!(html.contains(r#"fill="var(--chakra-colors-running-solid)""#));
}

#[test]
fn selection_keeps_the_blue_border_over_the_state_color() {
    let layout = compute_layout(
        &GraphStructure {
            nodes: vec![task("extract", "extract")],
            edges: Vec::new(),
        },
        &LayoutOptions::default(),
    )
    .unwrap();
    let states = BTreeMap::from([(
        "extract".to_string(),
        NodeState {
            state: Some("failed".to_string()),
            child_states: BTreeMap::new(),
        },
    )]);
    let html = render(rsx! {
        GraphView {
            layout,
            states,
            selected_node_id: Some("extract".to_string()),
            show_minimap: false,
            show_controls: false,
        }
    });

    assert!(html.contains(r#"stroke="var(--chakra-colors-blue-500)""#));
    assert!(!html.contains(r#"stroke="var(--chakra-colors-failed-solid)""#));
}

#[test]
fn default_viewport_is_the_padded_bounds() {
    let layout = simple_layout();
    let viewport = Viewport::fit(&layout, 0.1);
    let html = render(rsx! {
        GraphView { layout, show_minimap: false, show_controls: false }
    });
    assert!(html.contains(&format!(r#"viewBox="{}""#, viewport.view_box())));
}

#[test]
fn export_svg_is_standalone_and_embeds_tokens() {
    let mut layout = simple_layout();
    layout.edges.push(LayoutEdge {
        id: "data-edge".to_string(),
        source: "extract".to_string(),
        target: "transform".to_string(),
        edge_type: Some(EdgeType::Data),
        labels: vec![EdgeLabel {
            id: "label".to_string(),
            text: "label".to_string(),
            width: 200.0,
            height: 16.0,
            x: Some(10.0),
            y: Some(10.0),
        }],
        sections: vec![EdgeSection {
            id: None,
            start_point: Point { x: 0.0, y: 0.0 },
            bend_points: vec![Point { x: 10.0, y: 10.0 }],
            end_point: Point { x: 20.0, y: 20.0 },
        }],
        ..LayoutEdge::default()
    });

    let states = BTreeMap::new();
    let svg = export_svg(&layout, &states, false);
    assert!(svg.starts_with("<svg xmlns=\"http://www.w3.org/2000/svg\""));
    assert!(svg.contains("--chakra-colors-blue-500"));
    assert!(svg.contains(">extract</text>"));
    assert!(svg.contains(">label</text>"));
    assert!(svg.contains("M 0 0 L 10 10 L 20 20"));
    assert!(!svg.contains("onclick"));
    assert!(!svg.contains("data-dioxus-id"));

    let dark = export_svg(&layout, &states, true);
    assert!(dark.contains(r#"class="airflow-graph-export chakra-theme dark""#));
}

#[test]
fn ssr_output_is_deterministic() {
    let layout = simple_layout();
    let first = render(rsx! {
        GraphView { layout: layout.clone() }
    });
    let second = render(rsx! {
        GraphView { layout }
    });
    assert_eq!(first, second);
}

#[test]
fn direction_choice_reaches_the_layout() {
    let structure = GraphStructure {
        nodes: vec![task("a", "a"), task("b", "b")],
        edges: vec![GraphEdge::new("a", "b")],
    };
    let right = compute_layout(
        &structure,
        &LayoutOptions {
            direction: Direction::Right,
            ..LayoutOptions::default()
        },
    )
    .unwrap();
    let down = compute_layout(
        &structure,
        &LayoutOptions {
            direction: Direction::Down,
            ..LayoutOptions::default()
        },
    )
    .unwrap();

    let right_a = right.node("a").unwrap();
    let right_b = right.node("b").unwrap();
    let down_a = down.node("a").unwrap();
    let down_b = down.node("b").unwrap();

    assert!(right_a.x < right_b.x);
    assert!(down_a.y < down_b.y);
}
