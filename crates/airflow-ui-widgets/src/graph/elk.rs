//! Server-side ELK layout, ported from the 3.4.0 React graph.
//!
//! [`compute_layout`] is the entry point; the graph builder is a line-by-line
//! port of `airflow-core/src/airflow/ui/src/components/Graph/elkGraphUtils.ts`
//! (graph building, group edge rewriting and the node-size budget), and
//! `flatten_graph` ports `reactflowUtils.ts` (`flattenGraph`). [`compute_layout`]
//! runs the same ELK options through `elk-layout` 0.12.4, the pure-Rust port of
//! ELK 0.12.2 that `elkjs` 0.12.1 wraps.
//!
//! Text measurement: the browser measures `bold 18px <system-ui>` on a canvas with a
//! 200 px floor, and the upstream fallback when the canvas is unavailable is
//! `max(200, len * 9)` (`elkGraphUtils.ts:75-83`). A server has no canvas and no
//! guarantee of the same font, so it uses the fallback; a client passes the widths it
//! measured in [`LayoutOptions::text_widths`]. Golden layouts were generated with the
//! fallback, so positions match elkjs exactly for the recorded fixtures.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use serde::{Deserialize, Serialize};

use super::types::{
    AssetConditionType, Direction, EdgeLabel, EdgeSection, EdgeType, GraphEdge, GraphNode,
    GraphStructure, LayoutEdge, LayoutNode, LayoutOptions, NodeType, Point, SetupTeardownType,
};

/// The minimum node and edge-label width upstream clamps to (`elkGraphUtils.ts:79`).
pub const MIN_WIDTH: f64 = 200.0;

/// The per-character width used by the upstream canvas fallback.
pub const CHAR_WIDTH: f64 = 9.0;

/// Width of a label: `max(200, len * 9)`.
///
/// Matches the upstream fallback exactly, including the 200 px floor for short
/// labels. Edge labels use the same function, so a short edge label still
/// reserves 200 px, as it does in the React UI.
pub fn text_width(text: &str) -> f64 {
    (text.chars().count() as f64 * CHAR_WIDTH).max(MIN_WIDTH)
}

/// [`text_width`] with the browser's own measurement when there is one.
fn measured_width(text: &str, widths: &BTreeMap<String, f64>) -> f64 {
    widths
        .get(text)
        .map_or_else(|| text_width(text), |width| width.max(MIN_WIDTH))
}

/// Errors from ELK or from serializing the graph.
#[derive(Debug)]
pub enum LayoutError {
    /// `elk-layout` rejected the graph.
    Elk(String),
    /// JSON (de)serialization failed.
    Json(serde_json::Error),
}

impl std::fmt::Display for LayoutError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Elk(message) => write!(formatter, "ELK layout failed: {message}"),
            Self::Json(error) => write!(formatter, "graph JSON failed: {error}"),
        }
    }
}

impl std::error::Error for LayoutError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Json(error) => Some(error),
            Self::Elk(_) => None,
        }
    }
}

impl From<serde_json::Error> for LayoutError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

/// The elkjs-compatible graph document exchanged with `elk-layout`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ElkGraph {
    pub id: String,
    #[serde(default)]
    pub children: Vec<ElkNode>,
    #[serde(default)]
    pub edges: Vec<ElkEdge>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub layout_options: BTreeMap<String, String>,
    #[serde(default)]
    pub width: Option<f64>,
    #[serde(default)]
    pub height: Option<f64>,
}

/// A node carrying both the layout input fields and the metadata the renderer needs.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ElkNode {
    pub id: String,
    #[serde(default)]
    pub label: String,
    #[serde(default, rename = "type")]
    pub node_type: NodeType,
    #[serde(default)]
    pub x: Option<f64>,
    #[serde(default)]
    pub y: Option<f64>,
    #[serde(default)]
    pub width: f64,
    #[serde(default)]
    pub height: f64,
    #[serde(default)]
    pub children: Vec<ElkNode>,
    #[serde(default)]
    pub edges: Vec<ElkEdge>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub layout_options: BTreeMap<String, String>,
    #[serde(default)]
    pub is_group: bool,
    #[serde(default)]
    pub is_open: bool,
    #[serde(default)]
    pub is_loop: bool,
    #[serde(default)]
    pub is_mapped: bool,
    #[serde(default)]
    pub child_count: usize,
    #[serde(default)]
    pub loop_max_iterations: Option<i64>,
    #[serde(default)]
    pub asset_condition: Option<AssetConditionType>,
    #[serde(default)]
    pub setup_teardown_type: Option<SetupTeardownType>,
    #[serde(default)]
    pub operator: Option<String>,
    #[serde(default)]
    pub team: Option<String>,
    #[serde(default)]
    pub tooltip: Option<String>,
    #[serde(default)]
    pub parent_node: Option<String>,
    #[serde(default)]
    pub ui_color: Option<String>,
    #[serde(default)]
    pub ui_fgcolor: Option<String>,
}

/// An edge document; ELK adds `sections` and label coordinates.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ElkEdge {
    pub id: String,
    #[serde(default)]
    pub sources: Vec<String>,
    #[serde(default)]
    pub targets: Vec<String>,
    #[serde(default)]
    pub labels: Vec<ElkLabel>,
    #[serde(default)]
    pub sections: Vec<ElkSection>,
    #[serde(default)]
    pub is_setup_teardown: Option<bool>,
    #[serde(default)]
    pub edge_type: Option<EdgeType>,
    #[serde(default)]
    pub parent_node: Option<String>,
}

/// An edge label box.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ElkLabel {
    pub id: String,
    pub text: String,
    #[serde(default)]
    pub width: f64,
    #[serde(default)]
    pub height: f64,
    #[serde(default)]
    pub x: Option<f64>,
    #[serde(default)]
    pub y: Option<f64>,
}

/// An ELK edge section.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ElkSection {
    #[serde(default)]
    pub id: Option<String>,
    pub start_point: ElkPoint,
    #[serde(default)]
    pub bend_points: Vec<ElkPoint>,
    pub end_point: ElkPoint,
}

/// An ELK point.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct ElkPoint {
    /// X coordinate.
    pub x: f64,
    /// Y coordinate.
    pub y: f64,
}

/// The options [`generate_elk_graph`] needs beyond the structure itself.
#[derive(Clone, Copy, Debug)]
pub(crate) struct GenerateOptions<'a> {
    pub direction: Direction,
    pub open_group_ids: &'a [String],
    pub text_widths: &'a BTreeMap<String, f64>,
}

/// Builds the elkjs graph exactly as `generateElkGraph` does.
///
/// Closed groups drop their internal edges and rewrite crossing edges to the
/// group id; open groups keep internal edges and apply the uniform-external
/// connectivity collapse only when every externally connected child has the
/// same `(sources, targets)` profile (`elkGraphUtils.ts:137-203, 291-439`).
pub(crate) fn generate_elk_graph(
    structure: &GraphStructure,
    options: GenerateOptions<'_>,
) -> ElkGraph {
    let mut filtered_edges = structure.edges.clone();

    let children = structure
        .nodes
        .iter()
        .map(|node| format_node(node, options, &structure.edges, &mut filtered_edges))
        .collect();

    let edges = filtered_edges
        .iter()
        .map(|edge| format_edge(edge, None, options))
        .collect();

    let mut layout_options = BTreeMap::new();
    layout_options.insert(
        "elk.core.options.EdgeLabelPlacement".to_string(),
        "CENTER".to_string(),
    );
    layout_options.insert(
        "elk.direction".to_string(),
        options.direction.as_elk().to_string(),
    );
    layout_options.insert(
        "elk.layered.nodePlacement.strategy".to_string(),
        "SIMPLE".to_string(),
    );
    if filtered_edges.len() > 100 {
        layout_options.insert("elk.layered.thoroughness".to_string(), "3".to_string());
    }
    if !options.open_group_ids.is_empty() {
        layout_options.insert(
            "hierarchyHandling".to_string(),
            "INCLUDE_CHILDREN".to_string(),
        );
    }
    layout_options.insert("spacing.edgeLabel".to_string(), "10.0".to_string());

    ElkGraph {
        id: "root".to_string(),
        children,
        edges,
        layout_options,
        width: None,
        height: None,
    }
}

fn format_node(
    node: &GraphNode,
    options: GenerateOptions<'_>,
    all_edges: &[GraphEdge],
    filtered_edges: &mut Vec<GraphEdge>,
) -> ElkNode {
    let is_open = options.open_group_ids.iter().any(|id| id == &node.id);
    let child_count = node.children.as_ref().map_or(0, |children| {
        children
            .iter()
            .filter(|child| child.node_type != NodeType::Join)
            .count()
    });
    let child_ids: Vec<String> = node
        .children
        .as_ref()
        .map(|children| nested_child_ids(children))
        .unwrap_or_default();

    if is_open && let Some(children) = &node.children {
        let child_id_set: BTreeSet<&str> = child_ids.iter().map(String::as_str).collect();

        // Children first: their own formatting may remove edges owned by a
        // nested open group from `filtered_edges`.
        let formatted_children: Vec<ElkNode> = children
            .iter()
            .map(|child| format_node(child, options, all_edges, filtered_edges))
            .collect();

        if has_uniform_external_connectivity(&child_id_set, all_edges) {
            *filtered_edges =
                rewrite_group_edges(filtered_edges.clone(), &child_id_set, &node.id, true);
        }

        let mut internal_edges = Vec::new();
        filtered_edges.retain(|edge| {
            let is_internal = child_id_set.contains(edge.source_id.as_str())
                && child_id_set.contains(edge.target_id.as_str());
            if is_internal {
                internal_edges.push(format_edge(edge, Some(&node.id), options));
            }
            !is_internal
        });

        let mut layout_options = BTreeMap::new();
        layout_options.insert(
            "elk.padding".to_string(),
            "[top=80,left=15,bottom=15,right=15]".to_string(),
        );
        if options.direction == Direction::Right {
            layout_options.insert("elk.portConstraints".to_string(), "FIXED_SIDE".to_string());
        }

        return ElkNode {
            id: node.id.clone(),
            label: node.label.clone(),
            node_type: node.node_type,
            x: None,
            y: None,
            width: 0.0,
            height: 0.0,
            children: formatted_children,
            edges: internal_edges,
            layout_options,
            is_group: true,
            is_open: true,
            is_loop: node.is_loop.unwrap_or(false),
            is_mapped: node.is_mapped.unwrap_or(false),
            child_count,
            loop_max_iterations: node.loop_max_iterations,
            asset_condition: node.asset_condition_type,
            setup_teardown_type: node.setup_teardown_type,
            operator: node.operator.clone(),
            team: node.team.clone(),
            tooltip: node.tooltip.clone(),
            parent_node: None,
            ui_color: node.ui_color.clone(),
            ui_fgcolor: node.ui_fgcolor.clone(),
        };
    }

    if !is_open && node.children.is_some() {
        let child_id_set: BTreeSet<&str> = child_ids.iter().map(String::as_str).collect();
        *filtered_edges =
            rewrite_group_edges(filtered_edges.clone(), &child_id_set, &node.id, false);
    }

    let mut label = node.label.clone();
    if node.is_mapped == Some(true) {
        label.push_str("[1000]");
    }
    if let Some(children) = &node.children {
        label.push_str(&format!(" + {} tasks", children.len()));
    }
    let mut width = measured_width(&label, options.text_widths) + 16.0;
    if node.is_loop == Some(true) {
        width += measured_width(
            &format!(" {}", node.loop_max_iterations.unwrap_or_default()),
            options.text_widths,
        ) + 20.0;
    }
    let has_state_bar = node.is_mapped == Some(true) || node.children.is_some();
    let mut height = if has_state_bar { 90.0 } else { 80.0 };

    if node.node_type == NodeType::Join {
        width = 10.0;
        height = 10.0;
    } else if node.node_type == NodeType::AssetCondition {
        width = 30.0;
        height = 30.0;
    }

    let mut layout_options = BTreeMap::new();
    if options.direction == Direction::Right {
        layout_options.insert("elk.portConstraints".to_string(), "FIXED_SIDE".to_string());
    }

    ElkNode {
        id: node.id.clone(),
        label: node.label.clone(),
        node_type: node.node_type,
        x: None,
        y: None,
        width,
        height,
        children: Vec::new(),
        edges: Vec::new(),
        layout_options,
        is_group: node.children.is_some(),
        is_open: false,
        is_loop: node.is_loop.unwrap_or(false),
        is_mapped: node.is_mapped.unwrap_or(false),
        child_count,
        loop_max_iterations: node.loop_max_iterations,
        asset_condition: node.asset_condition_type,
        setup_teardown_type: node.setup_teardown_type,
        operator: node.operator.clone(),
        team: node.team.clone(),
        tooltip: node.tooltip.clone(),
        parent_node: None,
        ui_color: node.ui_color.clone(),
        ui_fgcolor: node.ui_fgcolor.clone(),
    }
}

fn format_edge(
    edge: &GraphEdge,
    parent_node: Option<&str>,
    options: GenerateOptions<'_>,
) -> ElkEdge {
    let labels = edge
        .label
        .as_ref()
        .map(|label| {
            vec![ElkLabel {
                id: label.clone(),
                text: label.clone(),
                width: measured_width(label, options.text_widths),
                height: 16.0,
                x: None,
                y: None,
            }]
        })
        .unwrap_or_default();

    ElkEdge {
        id: format!("{}-{}", edge.source_id, edge.target_id),
        sources: vec![edge.source_id.clone()],
        targets: vec![edge.target_id.clone()],
        labels,
        sections: Vec::new(),
        is_setup_teardown: edge.is_setup_teardown,
        edge_type: edge.edge_type,
        parent_node: parent_node.map(str::to_string),
    }
}

fn nested_child_ids(children: &[GraphNode]) -> Vec<String> {
    let mut ids = Vec::new();
    for child in children {
        ids.push(child.id.clone());
        if let Some(grandchildren) = &child.children {
            ids.extend(nested_child_ids(grandchildren));
        }
    }
    ids
}

/// Every externally connected child must share the same source and target sets.
///
/// Port of `hasUniformExternalConnectivity` (`elkGraphUtils.ts:137`), including
/// the requirement of at least two externally connected children. Internal and
/// fully external edges are ignored.
pub fn has_uniform_external_connectivity(
    child_id_set: &BTreeSet<&str>,
    edges: &[GraphEdge],
) -> bool {
    let mut profiles: BTreeMap<&str, (BTreeSet<&str>, BTreeSet<&str>)> = BTreeMap::new();

    for edge in edges {
        let source_is_child = child_id_set.contains(edge.source_id.as_str());
        let target_is_child = child_id_set.contains(edge.target_id.as_str());

        if !source_is_child && target_is_child {
            profiles
                .entry(edge.target_id.as_str())
                .or_default()
                .0
                .insert(edge.source_id.as_str());
        }
        if source_is_child && !target_is_child {
            profiles
                .entry(edge.source_id.as_str())
                .or_default()
                .1
                .insert(edge.target_id.as_str());
        }
    }

    if profiles.len() < 2 {
        return false;
    }

    let mut values = profiles.values();
    let Some(reference) = values.next() else {
        return false;
    };
    values.all(|profile| profile == reference)
}

fn rewrite_group_edges(
    edges: Vec<GraphEdge>,
    child_id_set: &BTreeSet<&str>,
    group_id: &str,
    preserve_internal: bool,
) -> Vec<GraphEdge> {
    let mut seen = HashSet::new();

    edges
        .into_iter()
        .filter(|edge| {
            preserve_internal
                || !(child_id_set.contains(edge.source_id.as_str())
                    && child_id_set.contains(edge.target_id.as_str()))
        })
        .map(|mut edge| {
            let source_is_child = child_id_set.contains(edge.source_id.as_str());
            let target_is_child = child_id_set.contains(edge.target_id.as_str());

            if preserve_internal && source_is_child && target_is_child {
                return edge;
            }

            if source_is_child {
                edge.source_id = group_id.to_string();
            }
            if target_is_child {
                edge.target_id = group_id.to_string();
            }
            edge
        })
        .filter(|edge| seen.insert((edge.source_id.clone(), edge.target_id.clone())))
        .collect()
}

/// Runs ELK over the generated graph and returns absolute coordinates.
pub fn compute_layout(
    structure: &GraphStructure,
    options: &LayoutOptions,
) -> Result<super::types::GraphLayout, LayoutError> {
    let graph = generate_elk_graph(
        structure,
        GenerateOptions {
            direction: options.direction,
            open_group_ids: &options.open_group_ids,
            text_widths: &options.text_widths,
        },
    );
    let value = serde_json::to_value(&graph)?;
    let laid_out = elk_layout::layout_value(value, "{}")
        .map_err(|error| LayoutError::Elk(error.to_string()))?;
    let graph: ElkGraph = serde_json::from_value(laid_out)?;
    Ok(flatten_graph(&graph))
}

/// Flattens ELK's nested coordinates into absolute node/edge positions.
///
/// Port of `flattenGraph` (`reactflowUtils.ts:62-123`): child `x`/`y` and every
/// section point or label coordinate receive the parent offset, and parent edges
/// come first. Edges duplicated between the root list and a group list are
/// deduplicated by id, first occurrence wins.
fn flatten_graph(graph: &ElkGraph) -> super::types::GraphLayout {
    let mut nodes = Vec::new();
    let mut edges = Vec::new();

    flatten_children(&graph.children, 0, None, 0.0, 0.0, &mut nodes, &mut edges);

    let mut seen = HashSet::new();
    let mut all_edges: Vec<LayoutEdge> = graph
        .edges
        .iter()
        .map(|edge| flatten_edge(edge, 0.0, 0.0))
        .collect();
    all_edges.extend(edges);
    all_edges.retain(|edge| seen.insert(edge.id.clone()));

    let max_x = nodes
        .iter()
        .map(|node| node.x + node.width)
        .fold(0.0_f64, f64::max);
    let max_y = nodes
        .iter()
        .map(|node| node.y + node.height)
        .fold(0.0_f64, f64::max);

    super::types::GraphLayout {
        width: graph.width.unwrap_or(max_x).max(max_x),
        height: graph.height.unwrap_or(max_y).max(max_y),
        nodes,
        edges: all_edges,
    }
}

fn flatten_children(
    children: &[ElkNode],
    level: usize,
    parent_node: Option<&str>,
    parent_x: f64,
    parent_y: f64,
    nodes: &mut Vec<LayoutNode>,
    edges: &mut Vec<LayoutEdge>,
) {
    for child in children {
        let x = parent_x + child.x.unwrap_or(0.0);
        let y = parent_y + child.y.unwrap_or(0.0);

        nodes.push(LayoutNode {
            id: child.id.clone(),
            label: child.label.clone(),
            node_type: child.node_type,
            x,
            y,
            width: child.width,
            height: child.height,
            depth: level,
            is_group: child.is_group,
            is_open: child.is_open,
            is_loop: child.is_loop,
            is_mapped: child.is_mapped,
            child_count: child.child_count,
            loop_max_iterations: child.loop_max_iterations,
            operator: child.operator.clone(),
            team: child.team.clone(),
            tooltip: child.tooltip.clone(),
            asset_condition_type: child.asset_condition,
            setup_teardown_type: child.setup_teardown_type,
            parent_node: parent_node.map(str::to_string),
            ui_color: child.ui_color.clone(),
            ui_fgcolor: child.ui_fgcolor.clone(),
        });

        for edge in &child.edges {
            edges.push(flatten_edge(edge, x, y));
        }

        flatten_children(
            &child.children,
            level + 1,
            Some(&child.id),
            x,
            y,
            nodes,
            edges,
        );
    }
}

fn flatten_edge(edge: &ElkEdge, offset_x: f64, offset_y: f64) -> LayoutEdge {
    LayoutEdge {
        id: edge.id.clone(),
        source: edge.sources.first().cloned().unwrap_or_default(),
        target: edge.targets.first().cloned().unwrap_or_default(),
        is_setup_teardown: edge.is_setup_teardown.unwrap_or(false),
        edge_type: edge.edge_type,
        labels: edge
            .labels
            .iter()
            .map(|label| EdgeLabel {
                id: label.id.clone(),
                text: label.text.clone(),
                width: label.width,
                height: label.height,
                x: label.x.map(|x| x + offset_x),
                y: label.y.map(|y| y + offset_y),
            })
            .collect(),
        sections: edge
            .sections
            .iter()
            .map(|section| EdgeSection {
                id: section.id.clone(),
                start_point: Point {
                    x: section.start_point.x + offset_x,
                    y: section.start_point.y + offset_y,
                },
                bend_points: section
                    .bend_points
                    .iter()
                    .map(|point| Point {
                        x: point.x + offset_x,
                        y: point.y + offset_y,
                    })
                    .collect(),
                end_point: Point {
                    x: section.end_point.x + offset_x,
                    y: section.end_point.y + offset_y,
                },
            })
            .collect(),
        parent_node: edge.parent_node.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::types::{AssetConditionType, GraphEdge, GraphNode, GraphStructure, NodeType};

    fn node(id: &str) -> GraphNode {
        GraphNode::new(id, id, NodeType::Task)
    }

    fn generate(nodes: Vec<GraphNode>, edges: Vec<GraphEdge>, open: &[&str]) -> ElkGraph {
        let open_group_ids: Vec<String> = open.iter().map(|id| (*id).to_string()).collect();
        generate_elk_graph(
            &GraphStructure { nodes, edges },
            GenerateOptions {
                direction: Direction::Right,
                open_group_ids: &open_group_ids,
                text_widths: &BTreeMap::new(),
            },
        )
    }

    #[test]
    fn uniform_external_connectivity_matches_upstream_cases() {
        let ids: BTreeSet<&str> = ["a1", "branch", "a2", "a3", "group_done"]
            .into_iter()
            .collect();

        let vanilla = [
            GraphEdge::new("start", "a1"),
            GraphEdge::new("group_done", "final_task"),
        ];
        assert!(!has_uniform_external_connectivity(&ids, &vanilla));

        let mixed = [
            GraphEdge::new("start", "a1"),
            GraphEdge::new("group_done", "final_task"),
            GraphEdge::new("a2", "final_task"),
            GraphEdge::new("a3", "final_task"),
        ];
        assert!(!has_uniform_external_connectivity(&ids, &mixed));

        let canonical = [
            GraphEdge::new("upstream", "T1"),
            GraphEdge::new("upstream", "T2"),
            GraphEdge::new("upstream", "T3"),
            GraphEdge::new("T1", "downstream"),
            GraphEdge::new("T2", "downstream"),
            GraphEdge::new("T3", "downstream"),
        ];
        let canonical_ids: BTreeSet<&str> = ["T1", "T2", "T3"].into_iter().collect();
        assert!(has_uniform_external_connectivity(
            &canonical_ids,
            &canonical
        ));
    }

    #[test]
    fn open_group_keeps_internal_edges_and_individual_escape_edges() {
        let nodes = vec![
            node("start"),
            GraphNode::group(
                "group_a",
                "group_a",
                vec![
                    node("a1"),
                    node("branch"),
                    node("a2"),
                    node("a3"),
                    node("group_done"),
                ],
            ),
            node("final_task"),
        ];
        let edges = vec![
            GraphEdge::new("start", "a1"),
            GraphEdge::new("a1", "branch"),
            GraphEdge::new("branch", "a2"),
            GraphEdge::new("branch", "a3"),
            GraphEdge::new("a2", "group_done"),
            GraphEdge::new("a3", "group_done"),
            GraphEdge::new("group_done", "final_task"),
            GraphEdge::new("a2", "final_task"),
            GraphEdge::new("a3", "final_task"),
        ];

        let graph = generate(nodes, edges, &["group_a"]);
        let group = graph
            .children
            .iter()
            .find(|child| child.id == "group_a")
            .unwrap();
        assert!(group.is_open);
        let internal: BTreeSet<&str> = group.edges.iter().map(|edge| edge.id.as_str()).collect();
        assert_eq!(
            internal,
            [
                "a1-branch",
                "branch-a2",
                "branch-a3",
                "a2-group_done",
                "a3-group_done"
            ]
            .into_iter()
            .collect()
        );
        let root: BTreeSet<&str> = graph.edges.iter().map(|edge| edge.id.as_str()).collect();
        assert_eq!(
            root,
            [
                "start-a1",
                "group_done-final_task",
                "a2-final_task",
                "a3-final_task"
            ]
            .into_iter()
            .collect()
        );
    }

    #[test]
    fn canonical_open_group_collapses_crossing_edges() {
        let nodes = vec![
            node("upstream"),
            GraphNode::group(
                "cleanup_group",
                "cleanup_group",
                vec![node("T1"), node("T2"), node("T3"), node("T_internal")],
            ),
            node("downstream"),
        ];
        let edges = vec![
            GraphEdge::new("upstream", "T1"),
            GraphEdge::new("upstream", "T2"),
            GraphEdge::new("upstream", "T3"),
            GraphEdge::new("T1", "downstream"),
            GraphEdge::new("T2", "downstream"),
            GraphEdge::new("T3", "downstream"),
            GraphEdge::new("T1", "T_internal"),
        ];

        let graph = generate(nodes, edges, &["cleanup_group"]);
        let group = graph
            .children
            .iter()
            .find(|child| child.id == "cleanup_group")
            .unwrap();
        let internal: BTreeSet<&str> = group.edges.iter().map(|edge| edge.id.as_str()).collect();
        assert_eq!(internal, ["T1-T_internal"].into_iter().collect());
        let root: BTreeSet<&str> = graph.edges.iter().map(|edge| edge.id.as_str()).collect();
        assert_eq!(
            root,
            ["upstream-cleanup_group", "cleanup_group-downstream"]
                .into_iter()
                .collect()
        );
    }

    #[test]
    fn closed_group_drops_internal_edges_and_rewrites_crossings() {
        let nodes = vec![
            node("start"),
            GraphNode::group("group_a", "group_a", vec![node("a1"), node("a2")]),
            node("final_task"),
        ];
        let edges = vec![
            GraphEdge::new("start", "a1"),
            GraphEdge::new("a1", "a2"),
            GraphEdge::new("a2", "final_task"),
        ];

        let graph = generate(nodes, edges, &[]);
        let root: BTreeSet<&str> = graph.edges.iter().map(|edge| edge.id.as_str()).collect();
        assert_eq!(
            root,
            ["start-group_a", "group_a-final_task"]
                .into_iter()
                .collect()
        );
        let group = graph
            .children
            .iter()
            .find(|child| child.id == "group_a")
            .unwrap();
        assert!(group.is_group);
        assert!(!group.is_open);
        assert!(group.children.is_empty());
    }

    #[test]
    fn a_measured_label_sets_the_node_width_above_the_floor() {
        let structure = GraphStructure {
            nodes: vec![node("wide"), node("narrow")],
            edges: Vec::new(),
        };
        let layout = compute_layout(
            &structure,
            &LayoutOptions {
                text_widths: [("wide".to_string(), 219.5), ("narrow".to_string(), 40.0)].into(),
                ..LayoutOptions::default()
            },
        )
        .unwrap();
        assert_eq!(layout.node("wide").unwrap().width, 235.5);
        assert_eq!(layout.node("narrow").unwrap().width, 216.0);
    }

    #[test]
    fn node_sizes_match_the_upstream_budget() {
        let mut mapped = node("mapped");
        mapped.is_mapped = Some(true);
        let mut looping = node("loop");
        looping.is_loop = Some(true);
        looping.loop_max_iterations = Some(1000);
        let mut join = node("join");
        join.node_type = NodeType::Join;
        let mut gate = node("gate");
        gate.node_type = NodeType::AssetCondition;
        gate.asset_condition_type = Some(AssetConditionType::AndGate);
        let group = GraphNode::group("group", "group", vec![node("c1"), node("c2")]);

        let graph = generate(vec![mapped, looping, join, gate, group], Vec::new(), &[]);

        let size = |id: &str| {
            let child = graph.children.iter().find(|child| child.id == id).unwrap();
            (child.width, child.height)
        };
        assert_eq!(size("mapped"), (216.0, 90.0));
        assert_eq!(size("loop"), (216.0 + 200.0 + 20.0, 80.0));
        assert_eq!(size("join"), (10.0, 10.0));
        assert_eq!(size("gate"), (30.0, 30.0));
        assert_eq!(size("group"), (216.0, 90.0));
        assert_eq!(
            graph
                .children
                .iter()
                .find(|child| child.id == "group")
                .unwrap()
                .label,
            "group"
        );
    }

    #[test]
    fn root_options_match_upstream() {
        let graph = generate(vec![node("a")], Vec::new(), &[]);
        assert_eq!(graph.layout_options["elk.direction"], "RIGHT");
        assert_eq!(
            graph.layout_options["elk.layered.nodePlacement.strategy"],
            "SIMPLE"
        );
        assert_eq!(
            graph.layout_options["elk.core.options.EdgeLabelPlacement"],
            "CENTER"
        );
        assert_eq!(graph.layout_options["spacing.edgeLabel"], "10.0");
        assert!(!graph.layout_options.contains_key("hierarchyHandling"));
        assert!(
            !graph
                .layout_options
                .contains_key("elk.layered.thoroughness")
        );

        let with_open = generate(vec![node("a")], Vec::new(), &["a"]);
        assert_eq!(
            with_open.layout_options["hierarchyHandling"],
            "INCLUDE_CHILDREN"
        );

        let edges: Vec<GraphEdge> = (0..101)
            .map(|index| GraphEdge::new(format!("n{index}"), format!("n{}", index + 1)))
            .collect();
        let large = generate(vec![node("a")], edges, &[]);
        assert_eq!(large.layout_options["elk.layered.thoroughness"], "3");
    }

    #[test]
    fn edge_labels_reserve_the_minimum_width() {
        let mut edge = GraphEdge::new("a", "b");
        edge.label = Some("x".to_string());
        edge.is_setup_teardown = Some(true);
        let graph = generate(vec![node("a"), node("b")], vec![edge], &[]);

        let label = &graph.edges[0].labels[0];
        assert_eq!(label.width, 200.0);
        assert_eq!(label.height, 16.0);
        assert_eq!(graph.edges[0].is_setup_teardown, Some(true));
    }

    #[test]
    fn compute_layout_places_a_chain_left_to_right() {
        let structure = GraphStructure {
            nodes: vec![node("a"), node("b"), node("c")],
            edges: vec![GraphEdge::new("a", "b"), GraphEdge::new("b", "c")],
        };
        let layout = compute_layout(
            &structure,
            &LayoutOptions {
                direction: Direction::Right,
                ..LayoutOptions::default()
            },
        )
        .unwrap();

        let x = |id: &str| layout.node(id).unwrap().x;
        assert!(x("a") < x("b"));
        assert!(x("b") < x("c"));
        assert_eq!(layout.edges.len(), 2);
        assert!(layout.edges.iter().all(|edge| !edge.sections.is_empty()));
        assert!(layout.width > 0.0);
        assert!(layout.height > 0.0);
    }

    #[test]
    fn open_group_children_and_internal_edges_are_flattened_to_absolute_coordinates() {
        let structure = GraphStructure {
            nodes: vec![GraphNode::group(
                "group",
                "group",
                vec![node("a"), node("b")],
            )],
            edges: vec![GraphEdge::new("a", "b")],
        };
        let layout = compute_layout(
            &structure,
            &LayoutOptions {
                open_group_ids: vec!["group".to_string()],
                ..LayoutOptions::default()
            },
        )
        .unwrap();

        let group = layout.node("group").unwrap();
        let a = layout.node("a").unwrap();
        let b = layout.node("b").unwrap();
        assert!(a.x > group.x);
        assert!(b.x > a.x);
        assert_eq!(a.parent_node.as_deref(), Some("group"));

        let edge = layout.edges.iter().find(|edge| edge.id == "a-b").unwrap();
        let start = edge.sections[0].start_point;
        assert!(
            start.x > group.x,
            "internal edge must include the group offset"
        );
    }

    #[test]
    fn layout_metadata_survives_elk() {
        let mut task = node("a");
        task.operator = Some("bash".to_string());
        task.team = Some("platform".to_string());
        task.ui_color = Some("purple.600".to_string());
        task.ui_fgcolor = Some("#ffffff".to_string());
        task.is_loop = Some(true);
        task.loop_max_iterations = Some(12);
        task.is_mapped = Some(true);
        let group = GraphNode::group("group", "group", vec![node("child")]);
        let structure = GraphStructure {
            nodes: vec![task, group],
            edges: Vec::new(),
        };

        let layout = compute_layout(&structure, &LayoutOptions::default()).unwrap();
        let task = layout.node("a").unwrap();
        assert_eq!(task.node_type, NodeType::Task);
        assert_eq!(task.operator.as_deref(), Some("bash"));
        assert_eq!(task.team.as_deref(), Some("platform"));
        assert_eq!(task.ui_color.as_deref(), Some("purple.600"));
        assert_eq!(task.ui_fgcolor.as_deref(), Some("#ffffff"));
        assert!(task.is_loop);
        assert!(task.is_mapped);
        assert_eq!(task.loop_max_iterations, Some(12));
        assert_eq!(task.label, "a");

        let group = layout.node("group").unwrap();
        assert!(group.is_group);
        assert!(!group.is_open);
        assert_eq!(group.child_count, 1);
        assert_eq!(group.label, "group");
    }

    #[test]
    fn flattened_edges_are_deduplicated() {
        let mut graph = ElkGraph {
            id: "root".to_string(),
            children: vec![ElkNode {
                id: "group".to_string(),
                x: Some(10.0),
                y: Some(20.0),
                children: vec![ElkNode {
                    id: "a".to_string(),
                    x: Some(1.0),
                    y: Some(2.0),
                    ..ElkNode::default()
                }],
                edges: vec![ElkEdge {
                    id: "a-a".to_string(),
                    sources: vec!["a".to_string()],
                    targets: vec!["a".to_string()],
                    ..ElkEdge::default()
                }],
                ..ElkNode::default()
            }],
            edges: vec![ElkEdge {
                id: "a-a".to_string(),
                sources: vec!["a".to_string()],
                targets: vec!["a".to_string()],
                ..ElkEdge::default()
            }],
            ..ElkGraph::default()
        };
        graph.children[0].width = 100.0;
        graph.children[0].height = 100.0;

        let layout = flatten_graph(&graph);
        assert_eq!(layout.edges.len(), 1);
        let node = layout.node("a").unwrap();
        assert_eq!((node.x, node.y), (11.0, 22.0));
    }
}
