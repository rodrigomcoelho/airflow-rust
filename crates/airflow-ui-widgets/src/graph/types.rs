//! Graph input and output types, mirroring the 3.4.0 structure API.
//!
//! The wire types live in [`airflow_ui_api::dto::structure`] so the server BFF and the renderer
//! share one definition; this module re-exports them and owns the layout-only types.
//!
//! Source: `airflow-core/src/airflow/api_fastapi/core_api/datamodels/ui/structure.py`
//! and `.../datamodels/ui/common.py`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

pub use airflow_ui_api::dto::structure::{
    AssetConditionType, EdgeType, GraphEdge, GraphNode, GraphStructure, NodeType, SetupTeardownType,
};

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

    /// Reads the stored layout direction: `direction-<graphId>` over `default_graph_direction`,
    /// then `RIGHT` (`DirectionDropdown.tsx`, `useDefaultGraphDirection`).
    pub fn stored(storage: &impl airflow_ui_api::LocalStorage, graph_id: &str) -> Self {
        airflow_ui_api::storage::read_key(
            storage,
            &airflow_ui_api::storage::direction_key(graph_id),
        )
        .or_else(|| {
            airflow_ui_api::storage::read(
                storage,
                airflow_ui_api::StorageKey::DefaultGraphDirection,
            )
        })
        .unwrap_or_default()
    }

    /// Persists one graph's direction with the `useLocalStorage` JSON encoding.
    pub fn persist(self, storage: &mut impl airflow_ui_api::LocalStorage, graph_id: &str) {
        let _ = airflow_ui_api::storage::write_key(
            storage,
            &airflow_ui_api::storage::direction_key(graph_id),
            &self,
        );
    }
}

/// Layout inputs that affect the result and therefore the cache key.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LayoutOptions {
    /// Layout direction.
    pub direction: Direction,
    /// Expanded task-group ids, in UI order; the key sorts them.
    pub open_group_ids: Vec<String>,
    /// DAG version number; changes invalidate a cached layout.
    pub dag_version: Option<i64>,
    /// Label widths measured by the browser (`elkGraphUtils.ts:75-83`); a label that is missing
    /// here uses the fallback width, so a server layout passes an empty map.
    pub text_widths: BTreeMap<String, f64>,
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

    /// The box around every node as `(x, y, width, height)`; `None` for an empty graph.
    ///
    /// React Flow measures nodes with `offsetWidth`/`offsetHeight`, so the sizes are whole pixels.
    pub fn node_bounds(&self) -> Option<(f64, f64, f64, f64)> {
        self.nodes
            .iter()
            .map(|node| {
                let (x, y) = (node.x, node.y);
                (x, y, x + node.width.round(), y + node.height.round())
            })
            .reduce(|a, b| (a.0.min(b.0), a.1.min(b.1), a.2.max(b.2), a.3.max(b.3)))
            .map(|(left, top, right, bottom)| (left, top, right - left, bottom - top))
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

#[cfg(test)]
mod tests {
    use super::Direction;
    use airflow_ui_api::{LocalStorage, MemoryStorage};

    #[test]
    fn direction_reads_the_per_graph_key_then_the_global_default() {
        let mut storage = MemoryStorage::new();
        assert_eq!(Direction::stored(&storage, "920001"), Direction::Right);
        storage.insert("default_graph_direction", "\"DOWN\"");
        assert_eq!(Direction::stored(&storage, "920001"), Direction::Down);
        storage.insert("direction-920001", "\"LEFT\"");
        assert_eq!(Direction::stored(&storage, "920001"), Direction::Left);
        storage.insert("direction-920001", "not json");
        assert_eq!(Direction::stored(&storage, "920001"), Direction::Down);
    }

    #[test]
    fn direction_persists_json_to_the_per_graph_key() {
        let mut storage = MemoryStorage::new();
        Direction::Up.persist(&mut storage, "920001");
        assert_eq!(storage.get("direction-920001").as_deref(), Some("\"UP\""));
        assert_eq!(storage.get("default_graph_direction"), None);
    }
}
