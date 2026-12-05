//! Graph input and output types, mirroring the 3.4.0 structure API.
//!
//! Upstream reads `StructureDataResponse` (`NodeResponse` / `EdgeResponse`) from
//! `openapi/requests/types.gen`; the Rust UI contract crate does not expose those
//! DTOs yet, so this module is the local shape of the same JSON.
//! TODO(FND-01 api): replace these stand-ins with the generated structure DTOs
//! and convert at the boundary.
//!
//! Source: `airflow-core/src/airflow/api_fastapi/core_api/datamodels/ui/structure.py`
//! and `.../datamodels/ui/common.py`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// The node kinds rendered by the graph (`BaseNodeResponse.type`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum NodeType {
    /// Task node (`TaskNode.tsx`).
    #[default]
    Task,
    /// Collapsed-loop join dot (`JoinNode.tsx`).
    Join,
    /// AND/OR asset condition gate (`AssetConditionNode.tsx`).
    AssetCondition,
    /// Asset node (`AssetNode.tsx`).
    Asset,
    /// Asset alias node (`AliasNode.tsx`).
    AssetAlias,
    /// Plain asset name reference (`DefaultNode.tsx`).
    AssetNameRef,
    /// Plain asset URI reference (`DefaultNode.tsx`).
    AssetUriRef,
    /// DAG node (`DagNode.tsx`).
    Dag,
    /// Sensor node (`DefaultNode.tsx`).
    Sensor,
    /// Trigger node (`DefaultNode.tsx`).
    Trigger,
    /// Unknown future kind; rendered like `DefaultNode.tsx`.
    #[serde(other)]
    Other,
}

impl NodeType {
    /// Whether the node is drawn as a task card (task vs. a plain/special node).
    pub const fn is_task_card(self) -> bool {
        matches!(self, Self::Task)
    }
}

/// `BaseNodeResponse.asset_condition_type`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AssetConditionType {
    /// `or-gate`.
    OrGate,
    /// `and-gate`.
    AndGate,
}

/// `NodeResponse.setup_teardown_type`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SetupTeardownType {
    /// Setup task.
    Setup,
    /// Teardown task.
    Teardown,
}

/// `EdgeResponse` plus the asset-graph-only `edgeType` marker.
///
/// `edgeType` is produced by the asset dependency graph, not by the structure
/// endpoint; it defaults to `None` for DAG graphs.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct GraphEdge {
    /// Source node id.
    pub source_id: String,
    /// Target node id.
    pub target_id: String,
    /// Setup/teardown edges render dashed (`Edge.tsx`).
    #[serde(default)]
    pub is_setup_teardown: Option<bool>,
    /// Optional edge label; upstream reserves a 200 px label box.
    #[serde(default)]
    pub label: Option<String>,
    /// Asset-graph edge kind (`data` edges are purple when selected).
    #[serde(default, rename = "edgeType", alias = "edge_type")]
    pub edge_type: Option<EdgeType>,
}

impl GraphEdge {
    /// A plain edge between two node ids.
    pub fn new(source_id: impl Into<String>, target_id: impl Into<String>) -> Self {
        Self {
            source_id: source_id.into(),
            target_id: target_id.into(),
            ..Self::default()
        }
    }
}

/// The `data`/`scheduling` marker carried by asset graph edges.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EdgeType {
    /// Asset data edge.
    Data,
    /// Scheduling dependency edge.
    Scheduling,
}

/// A node in the structure response (`NodeResponse`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct GraphNode {
    /// Stable node id (task id, `group.<id>`, `asset:<name>`, ...).
    pub id: String,
    /// Display label before the mapped/group suffixes are applied.
    pub label: String,
    /// Node kind; serialized as `type`.
    #[serde(rename = "type")]
    pub node_type: NodeType,
    /// Owning team, rendered under the label.
    #[serde(default)]
    pub team: Option<String>,
    /// Asset condition gate kind.
    #[serde(default)]
    pub asset_condition_type: Option<AssetConditionType>,
    /// Task-group children. Present for a group, even when collapsed.
    #[serde(default)]
    pub children: Option<Vec<GraphNode>>,
    /// Mapped task marker.
    #[serde(default)]
    pub is_mapped: Option<bool>,
    /// Loop marker.
    #[serde(default)]
    pub is_loop: Option<bool>,
    /// Loop iteration cap.
    #[serde(default)]
    pub loop_max_iterations: Option<i64>,
    /// Loop exit task id (not rendered by the layout).
    #[serde(default)]
    pub loop_exit_task_id: Option<String>,
    /// Loop exit criteria document (tooltip only upstream).
    #[serde(default)]
    pub loop_exit_criteria_doc: Option<String>,
    /// Tooltip shown on group hover upstream.
    #[serde(default)]
    pub tooltip: Option<String>,
    /// Setup/teardown marker, rendered as an arrow next to the label.
    #[serde(default)]
    pub setup_teardown_type: Option<SetupTeardownType>,
    /// Operator name, rendered as the second line.
    #[serde(default)]
    pub operator: Option<String>,
    /// Custom node background token/color (`ui_color`).
    #[serde(default)]
    pub ui_color: Option<String>,
    /// Custom node foreground token/color (`ui_fgcolor`).
    #[serde(default)]
    pub ui_fgcolor: Option<String>,
}

impl GraphNode {
    /// A leaf node with the given id, label and kind.
    pub fn new(id: impl Into<String>, label: impl Into<String>, node_type: NodeType) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            node_type,
            ..Self::default()
        }
    }

    /// A group node with children.
    pub fn group(
        id: impl Into<String>,
        label: impl Into<String>,
        children: Vec<GraphNode>,
    ) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            node_type: NodeType::Task,
            children: Some(children),
            ..Self::default()
        }
    }
}

/// The two lists returned by `GET /ui/structure/structure_data`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct GraphStructure {
    /// Graph edges.
    #[serde(default)]
    pub edges: Vec<GraphEdge>,
    /// Root nodes; task groups own their children.
    #[serde(default)]
    pub nodes: Vec<GraphNode>,
}

/// The `DirectionDropdown.tsx` directions; ELK spells them in upper case.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Direction {
    /// Left to right.
    #[default]
    Right,
    /// Right to left.
    Left,
    /// Bottom to top.
    Up,
    /// Top to bottom.
    Down,
}

impl Direction {
    /// The `elk.direction` option value.
    pub const fn as_elk(self) -> &'static str {
        match self {
            Self::Right => "RIGHT",
            Self::Left => "LEFT",
            Self::Up => "UP",
            Self::Down => "DOWN",
        }
    }
}

/// Layout inputs that affect the result and therefore the cache key.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LayoutOptions {
    /// Layout direction.
    pub direction: Direction,
    /// Expanded task-group ids, in UI order; the key sorts them.
    pub open_group_ids: Vec<String>,
    /// DAG version number; changes invalidate a cached layout.
    pub dag_version: Option<i64>,
}

/// A point in graph coordinates.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Point {
    /// X coordinate.
    pub x: f64,
    /// Y coordinate.
    pub y: f64,
}

/// One ELK edge section (start, optional bends, end).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct EdgeSection {
    /// Section id, when present.
    #[serde(default)]
    pub id: Option<String>,
    /// Start point.
    pub start_point: Point,
    /// Bend points, in order.
    #[serde(default)]
    pub bend_points: Vec<Point>,
    /// End point.
    pub end_point: Point,
}

/// A laid-out edge label box.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct EdgeLabel {
    /// Stable label id (the label text upstream).
    pub id: String,
    /// Label text.
    pub text: String,
    /// Box width; at least 200 px.
    pub width: f64,
    /// Box height; 16 px upstream.
    pub height: f64,
    /// Absolute x after flattening.
    #[serde(default)]
    pub x: Option<f64>,
    /// Absolute y after flattening.
    #[serde(default)]
    pub y: Option<f64>,
}

/// A laid-out edge with absolute coordinates.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LayoutEdge {
    /// Edge id (`source-target`).
    pub id: String,
    /// Source node id.
    pub source: String,
    /// Target node id.
    pub target: String,
    /// Setup/teardown edges render dashed.
    pub is_setup_teardown: bool,
    /// Asset graph edge kind.
    pub edge_type: Option<EdgeType>,
    /// Edge labels.
    pub labels: Vec<EdgeLabel>,
    /// Edge sections.
    pub sections: Vec<EdgeSection>,
    /// Parent node id for edges inside an open group.
    pub parent_node: Option<String>,
}

/// A laid-out node with absolute coordinates.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LayoutNode {
    /// Node id.
    pub id: String,
    /// Display label with the mapped/group suffix applied.
    pub label: String,
    /// Node kind.
    pub node_type: NodeType,
    /// Absolute x.
    pub x: f64,
    /// Absolute y.
    pub y: f64,
    /// Width in graph units.
    pub width: f64,
    /// Height in graph units.
    pub height: f64,
    /// Nesting depth (0 at the root).
    pub depth: usize,
    /// Whether the node owns children.
    pub is_group: bool,
    /// Whether a group is expanded.
    pub is_open: bool,
    /// Loop marker.
    pub is_loop: bool,
    /// Mapped marker.
    pub is_mapped: bool,
    /// Number of non-join children.
    pub child_count: usize,
    /// Loop iteration cap.
    pub loop_max_iterations: Option<i64>,
    /// Operator line.
    pub operator: Option<String>,
    /// Team line.
    pub team: Option<String>,
    /// Tooltip (group hover upstream).
    pub tooltip: Option<String>,
    /// Asset condition kind.
    pub asset_condition_type: Option<AssetConditionType>,
    /// Setup/teardown marker.
    pub setup_teardown_type: Option<SetupTeardownType>,
    /// Parent node id.
    pub parent_node: Option<String>,
    /// Custom background token/color.
    pub ui_color: Option<String>,
    /// Custom foreground token/color.
    pub ui_fgcolor: Option<String>,
}

impl LayoutNode {
    /// Right and bottom edges of the node box.
    pub fn bounds(&self) -> (f64, f64, f64, f64) {
        (self.x, self.y, self.x + self.width, self.y + self.height)
    }
}

/// The flattened graph returned to the renderer.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GraphLayout {
    /// Root width.
    pub width: f64,
    /// Root height.
    pub height: f64,
    /// All nodes, parents before children.
    pub nodes: Vec<LayoutNode>,
    /// All edges, root edges first.
    pub edges: Vec<LayoutEdge>,
}

impl GraphLayout {
    /// The graph bounding box including a fraction of the root size as padding.
    ///
    /// Upstream fits the viewport with `padding: 0.1` (`FitViewOnLayout.tsx`).
    pub fn bounds_with_padding(&self, padding: f64) -> (f64, f64, f64, f64) {
        let pad_x = self.width * padding;
        let pad_y = self.height * padding;
        (
            -pad_x,
            -pad_y,
            self.width + 2.0 * pad_x,
            self.height + 2.0 * pad_y,
        )
    }

    /// Node lookup by id.
    pub fn node(&self, id: &str) -> Option<&LayoutNode> {
        self.nodes.iter().find(|node| node.id == id)
    }

    /// Per-depth node counts, used by the minimap parity colors.
    pub fn depth_counts(&self) -> BTreeMap<usize, usize> {
        let mut counts = BTreeMap::new();
        for node in &self.nodes {
            *counts.entry(node.depth).or_insert(0) += 1;
        }
        counts
    }
}
