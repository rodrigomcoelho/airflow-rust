//! `/ui/structure/structure_data` responses: the DAG graph nodes and edges.
//!
//! Sources:
//! - `airflow-core/src/airflow/api_fastapi/core_api/datamodels/ui/structure.py`
//!   (`StructureDataResponse`, `NodeResponse`, `EdgeResponse`).
//! - `airflow-core/src/airflow/api_fastapi/core_api/datamodels/ui/common.py`
//!   (`BaseNodeResponse`, `BaseEdgeResponse`).
//! - `airflow-core/src/airflow/api_fastapi/core_api/routes/ui/structure.py`.
//!
//! Pydantic serializes the model without `exclude_none`, so the optional fields are part of the
//! wire document as `null`s. The graph widget consumes the same types, so the server BFF and the
//! renderer cannot drift.

use serde::{Deserialize, Serialize};

pub use super::grid::SetupTeardownType;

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
    /// Asset-graph edge kind (`data` edges are purple when selected). The structure endpoint
    /// does not emit it, so it stays out of the DAG wire document.
    #[serde(
        default,
        rename = "edgeType",
        alias = "edge_type",
        skip_serializing_if = "Option::is_none"
    )]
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_types_use_the_kebab_wire_names() {
        let node = GraphNode::new("group", "group", NodeType::AssetCondition);
        let json = serde_json::to_value(node).unwrap();
        assert_eq!(json["type"], "asset-condition");
        assert!(json.get("children").is_some());
        assert!(json["children"].is_null());
    }

    #[test]
    fn edges_omit_the_asset_only_marker_but_keep_pydantic_nulls() {
        let edge = GraphEdge::new("a", "b");
        assert_eq!(
            serde_json::to_string(&edge).unwrap(),
            r#"{"source_id":"a","target_id":"b","is_setup_teardown":null,"label":null}"#
        );
    }
}
