//! Selection helpers shared by the DAG and asset graphs.
//!
//! Port of `getGatePathEdgeIdsForSelection` from
//! `airflow-core/src/airflow/ui/src/components/Graph/reactflowUtils.ts:165`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use super::types::{LayoutEdge, LayoutNode, NodeType};

/// Edge ids that must be highlighted for the selected node, including the
/// directional walk through `asset-condition` gates.
///
/// Selecting an input of a gate continues through the gate's output only; selecting
/// the gate's output walks back through every input. This avoids highlighting
/// sibling assets that happen to share a gate.
pub fn gate_path_edge_ids(
    nodes: &[LayoutNode],
    edges: &[LayoutEdge],
    selected_node_id: Option<&str>,
) -> BTreeSet<String> {
    let Some(selected_node_id) = selected_node_id else {
        return BTreeSet::new();
    };

    let gate_ids: BTreeSet<&str> = nodes
        .iter()
        .filter(|node| node.node_type == NodeType::AssetCondition)
        .map(|node| node.id.as_str())
        .collect();

    if gate_ids.is_empty() {
        return BTreeSet::new();
    }

    let mut outgoing: BTreeMap<&str, Vec<&LayoutEdge>> = BTreeMap::new();
    let mut incoming: BTreeMap<&str, Vec<&LayoutEdge>> = BTreeMap::new();
    for edge in edges {
        outgoing.entry(edge.source.as_str()).or_default().push(edge);
        incoming.entry(edge.target.as_str()).or_default().push(edge);
    }

    let mut selected = BTreeSet::new();
    let mut forward_visited = BTreeSet::new();
    let mut backward_visited = BTreeSet::new();
    let mut forward_queue = VecDeque::new();
    let mut backward_queue = VecDeque::new();

    let walk_forward =
        |from: &str, queue: &mut VecDeque<String>, visited: &mut BTreeSet<String>| {
            if visited.insert(from.to_string()) {
                queue.push_back(from.to_string());
            }
        };

    for edge in outgoing.get(selected_node_id).into_iter().flatten() {
        selected.insert(edge.id.clone());
        if gate_ids.contains(edge.target.as_str()) {
            walk_forward(&edge.target, &mut forward_queue, &mut forward_visited);
        }
    }
    for edge in incoming.get(selected_node_id).into_iter().flatten() {
        selected.insert(edge.id.clone());
        if gate_ids.contains(edge.source.as_str()) {
            walk_forward(&edge.source, &mut backward_queue, &mut backward_visited);
        }
    }

    while let Some(gate) = forward_queue.pop_front() {
        for edge in outgoing.get(gate.as_str()).into_iter().flatten() {
            selected.insert(edge.id.clone());
            if gate_ids.contains(edge.target.as_str()) {
                walk_forward(&edge.target, &mut forward_queue, &mut forward_visited);
            }
        }
    }

    while let Some(gate) = backward_queue.pop_front() {
        for edge in incoming.get(gate.as_str()).into_iter().flatten() {
            selected.insert(edge.id.clone());
            if gate_ids.contains(edge.source.as_str()) {
                walk_forward(&edge.source, &mut backward_queue, &mut backward_visited);
            }
        }
    }

    selected
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::types::{GraphEdge, GraphNode};

    fn layout(nodes: &[GraphNode], edges: &[GraphEdge]) -> (Vec<LayoutNode>, Vec<LayoutEdge>) {
        let nodes = nodes
            .iter()
            .map(|node| LayoutNode {
                id: node.id.clone(),
                node_type: node.node_type,
                ..LayoutNode::default()
            })
            .collect();
        let edges = edges
            .iter()
            .map(|edge| LayoutEdge {
                id: format!("{}-{}", edge.source_id, edge.target_id),
                source: edge.source_id.clone(),
                target: edge.target_id.clone(),
                ..LayoutEdge::default()
            })
            .collect();
        (nodes, edges)
    }

    #[test]
    fn selecting_an_input_continues_through_the_gate_output_only() {
        let nodes = [
            GraphNode::new("asset-a", "a", NodeType::Asset),
            GraphNode::new("asset-b", "b", NodeType::Asset),
            GraphNode::new("gate", "gate", NodeType::AssetCondition),
            GraphNode::new("dag", "dag", NodeType::Dag),
        ];
        let edges = [
            GraphEdge::new("asset-a", "gate"),
            GraphEdge::new("asset-b", "gate"),
            GraphEdge::new("gate", "dag"),
        ];
        let (nodes, edges) = layout(&nodes, &edges);

        let selected = gate_path_edge_ids(&nodes, &edges, Some("asset-a"));
        assert_eq!(
            selected,
            BTreeSet::from(["asset-a-gate".to_string(), "gate-dag".to_string()])
        );
        assert!(!selected.contains("asset-b-gate"));
    }

    #[test]
    fn selecting_a_dag_walks_back_through_every_input() {
        let nodes = [
            GraphNode::new("asset-a", "a", NodeType::Asset),
            GraphNode::new("asset-b", "b", NodeType::Asset),
            GraphNode::new("gate", "gate", NodeType::AssetCondition),
            GraphNode::new("dag", "dag", NodeType::Dag),
        ];
        let edges = [
            GraphEdge::new("asset-a", "gate"),
            GraphEdge::new("asset-b", "gate"),
            GraphEdge::new("gate", "dag"),
        ];
        let (nodes, edges) = layout(&nodes, &edges);

        let selected = gate_path_edge_ids(&nodes, &edges, Some("dag"));
        assert_eq!(
            selected,
            BTreeSet::from([
                "asset-a-gate".to_string(),
                "asset-b-gate".to_string(),
                "gate-dag".to_string(),
            ])
        );
    }

    #[test]
    fn chains_of_gates_walk_forward_to_the_end() {
        let nodes = [
            GraphNode::new("asset", "a", NodeType::Asset),
            GraphNode::new("gate-1", "g1", NodeType::AssetCondition),
            GraphNode::new("gate-2", "g2", NodeType::AssetCondition),
            GraphNode::new("dag", "dag", NodeType::Dag),
        ];
        let edges = [
            GraphEdge::new("asset", "gate-1"),
            GraphEdge::new("gate-1", "gate-2"),
            GraphEdge::new("gate-2", "dag"),
        ];
        let (nodes, edges) = layout(&nodes, &edges);

        let selected = gate_path_edge_ids(&nodes, &edges, Some("asset"));
        assert_eq!(
            selected,
            BTreeSet::from([
                "asset-gate-1".to_string(),
                "gate-1-gate-2".to_string(),
                "gate-2-dag".to_string(),
            ])
        );
    }
}
