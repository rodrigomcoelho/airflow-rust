//! `GET /ui/dependencies` responses: the asset dependency graph.
//!
//! Sources:
//! - `airflow-core/src/airflow/api_fastapi/core_api/datamodels/ui/common.py`
//!   (`BaseGraphResponse`, `BaseNodeResponse`, `BaseEdgeResponse`).
//! - `airflow-core/src/airflow/api_fastapi/core_api/routes/ui/dependencies.py` and
//!   `.../services/ui/dependencies.py` (the scheduling and data graphs).
//!
//! Node kinds reuse [`super::structure::NodeType`] because the graph widget renders both
//! documents with the same node types: the asset graph adds only the `sensor` and `trigger` kinds,
//! which the structure response also declares.

use serde::{Deserialize, Serialize};

pub use super::structure::{AssetConditionType, NodeType};

/// `BaseNodeResponse` (`common.py:29-46`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DependencyNode {
    /// Node id (`asset:<id>`, `dag:<id>`, `task:<dag><separator><task>`, ...).
    pub id: String,
    /// Display label.
    pub label: String,
    /// Node kind.
    #[serde(rename = "type")]
    pub node_type: NodeType,
    /// Owning team, rendered under the label.
    #[serde(default)]
    pub team: Option<String>,
    /// AND/OR asset condition gate kind.
    #[serde(default)]
    pub asset_condition_type: Option<AssetConditionType>,
}

/// `BaseEdgeResponse` (`common.py:23-26`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DependencyEdge {
    /// Source node id.
    pub source_id: String,
    /// Target node id.
    pub target_id: String,
}

/// `BaseGraphResponse` (`common.py:88-92`): edges then nodes, in pydantic declaration order.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DependencyGraph {
    /// Graph edges.
    #[serde(default)]
    pub edges: Vec<DependencyEdge>,
    /// Graph nodes.
    #[serde(default)]
    pub nodes: Vec<DependencyNode>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_carries_its_team_in_the_reference_field_order() {
        let node = DependencyNode {
            id: "dag:d".to_string(),
            label: "d".to_string(),
            node_type: NodeType::Dag,
            team: Some("team_a".to_string()),
            asset_condition_type: None,
        };
        assert_eq!(
            serde_json::to_string(&node).unwrap(),
            r#"{"id":"dag:d","label":"d","type":"dag","team":"team_a","asset_condition_type":null}"#
        );
    }
}
