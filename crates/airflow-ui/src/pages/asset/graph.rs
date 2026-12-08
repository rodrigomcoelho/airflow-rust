//! The asset graph panel (`pages/Asset/{AssetGraph,AssetPanelButtons}.tsx`).
//!
//! The graph is the FND-11 widget fed by the native `/ui/dependencies` port: the response is the
//! upstream `BaseGraphResponse`, mapped onto the same [`GraphStructure`] the Dag routes use. The
//! panel buttons switch between the scheduling and data dependency graphs; the settings popover
//! picks the ELK direction.
//!
//! Stand-ins: the direction starts at `Right` instead of the user's stored default
//! (`useDefaultGraphDirection`), and the graph download button is not ported (the widget exposes
//! `export_svg`; wiring the browser download belongs to the widget owner).

use airflow_ui_api::dto::dependencies::DependencyGraph;
use airflow_ui_kit::ErrorAlert;
use airflow_ui_widgets::graph::{
    Direction, GRAPH_CSS, GraphEdge, GraphNode, GraphStructure, GraphView, LayoutOptions,
    layout_cached,
};
use dioxus::prelude::*;

use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns::asset as asset_api;
use crate::shell::use_shell;

/// The dependency kinds the toggle switches between (`AssetGraph.tsx:40-44`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DependencyKind {
    Scheduling,
    Data,
}

impl DependencyKind {
    pub(crate) fn as_query(self) -> &'static str {
        match self {
            Self::Scheduling => "scheduling",
            Self::Data => "data",
        }
    }
}

/// `AssetGraph` plus its `AssetPanelButtons` overlay.
#[component]
pub(crate) fn AssetGraphPanel(asset_id: String) -> Element {
    let shell = use_shell();
    let mut dependency_type = use_signal(|| DependencyKind::Scheduling);
    let mut direction = use_signal(|| Direction::Right);
    let mut options_open = use_signal(|| false);

    let node_id = format!("asset:{asset_id}");
    let active = dependency_type();
    let query = if active == DependencyKind::Data {
        format!("node_id={}&dependency_type=data", encode(&node_id))
    } else {
        format!("node_id={}&dependency_type=scheduling", encode(&node_id))
    };
    let graph_query = use_query(
        asset_api::dependencies_key(&node_id, active.as_query()),
        {
            let query = query.clone();
            move || {
                let query = query.clone();
                async move {
                    asset_api::dependencies(query)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    // The reference keeps an empty canvas when the component does not exist (404) `useDependencyGraph`
    // answers no data; it never renders an error banner.
    let graph = graph_query.data.clone().unwrap_or_default();
    let structure = structure(&graph);
    let layout = layout_cached(&structure, &LayoutOptions {
        direction: direction(),
        open_group_ids: Vec::new(),
        dag_version: None,
    })
    .map(|layout| (*layout).clone())
    .unwrap_or_default();
    let selected = Some(node_id.clone());

    let scheduling_label = shell.t("assets", "scheduling");
    let dependencies_label = shell.t("assets", "taskDependencies");
    let options_label = shell.t("dag", "panel.buttons.options");
    let direction_label = shell.t("dag", "panel.graphDirection.label");
    let directions = [
        (Direction::Right, shell.t("components", "graph.directionRight")),
        (Direction::Left, shell.t("components", "graph.directionLeft")),
        (Direction::Up, shell.t("components", "graph.directionUp")),
        (Direction::Down, shell.t("components", "graph.directionDown")),
    ];
    rsx! {
        style { dangerous_inner_html: GRAPH_CSS }
        div { class: "asset-graph-panel", "data-testid": "asset-graph",
            div { class: "asset-graph-toolbar",
                div { class: "asset-graph-group", role: "group",
                    button {
                        r#type: "button",
                        class: if active == DependencyKind::Scheduling { "asset-graph-group__button asset-graph-group__button--active" } else { "asset-graph-group__button" },
                        onclick: move |_| dependency_type.set(DependencyKind::Scheduling),
                        "{scheduling_label}"
                    }
                    button {
                        r#type: "button",
                        class: if active == DependencyKind::Data { "asset-graph-group__button asset-graph-group__button--active" } else { "asset-graph-group__button" },
                        onclick: move |_| dependency_type.set(DependencyKind::Data),
                        "{dependencies_label}"
                    }
                }
                div { class: "asset-graph-options",
                    button {
                        r#type: "button",
                        class: "asset-graph-options__trigger",
                        title: options_label.clone(),
                        aria_label: options_label.clone(),
                        aria_haspopup: "dialog",
                        aria_expanded: options_open(),
                        onclick: move |_| options_open.toggle(),
                        {settings_icon()}
                    }
                    if options_open() {
                        div { class: "asset-graph-options__popover", role: "dialog",
                            p { class: "asset-graph-options__label", "{direction_label}" }
                            div { class: "asset-graph-directions",
                                for (value, label) in directions.clone() {
                                    button {
                                        r#type: "button",
                                        class: if direction() == value { "asset-graph-direction asset-graph-direction--active" } else { "asset-graph-direction" },
                                        "aria-pressed": direction() == value,
                                        onclick: move |_| {
                                            direction.set(value);
                                            options_open.set(false);
                                        },
                                        "{label}"
                                    }
                                }
                            }
                        }
                    }
                }
            }
            div { class: "asset-graph-canvas",
                GraphView { layout, selected_node_id: selected, show_controls: true, show_minimap: true }
            }
            if let Some(error) = graph_query.error.clone().filter(|error| error.status != Some(404)) {
                div { class: "asset-graph-error",
                    ErrorAlert { error: Some(airflow_ui_kit::ApiError {
                        status: error.status.unwrap_or(0),
                        message: error.message,
                        detail: None,
                    }) }
                }
            }
        }
    }
}

fn structure(graph: &DependencyGraph) -> GraphStructure {
    GraphStructure {
        nodes: graph
            .nodes
            .iter()
            .map(|node| GraphNode {
                id: node.id.clone(),
                label: node.label.clone(),
                node_type: node.node_type,
                team: node.team.clone(),
                asset_condition_type: node.asset_condition_type,
                ..GraphNode::default()
            })
            .collect(),
        edges: graph
            .edges
            .iter()
            .map(|edge| GraphEdge::new(edge.source_id.clone(), edge.target_id.clone()))
            .collect(),
    }
}

fn encode(value: &str) -> String {
    form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

fn settings_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "16",
            height: "16",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            circle { cx: "12", cy: "12", r: "3" }
            path { d: "M19.4 15a1.7 1.7 0 0 0 .3 1.9l.1.1a2 2 0 1 1-2.8 2.8l-.1-.1a1.7 1.7 0 0 0-1.9-.3 1.7 1.7 0 0 0-1 1.5V21a2 2 0 1 1-4 0v-.1a1.7 1.7 0 0 0-1.1-1.6 1.7 1.7 0 0 0-1.9.3l-.1.1a2 2 0 1 1-2.8-2.8l.1-.1a1.7 1.7 0 0 0 .3-1.9 1.7 1.7 0 0 0-1.5-1H3a2 2 0 1 1 0-4h.1a1.7 1.7 0 0 0 1.6-1.1 1.7 1.7 0 0 0-.3-1.9l-.1-.1a2 2 0 1 1 2.8-2.8l.1.1a1.7 1.7 0 0 0 1.9.3H9a1.7 1.7 0 0 0 1-1.5V3a2 2 0 1 1 4 0v.1a1.7 1.7 0 0 0 1 1.5 1.7 1.7 0 0 0 1.9-.3l.1-.1a2 2 0 1 1 2.8 2.8l-.1.1a1.7 1.7 0 0 0-.3 1.9V9a1.7 1.7 0 0 0 1.5 1H21a2 2 0 1 1 0 4h-.1a1.7 1.7 0 0 0-1.5 1z" }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use airflow_ui_api::dto::dependencies::DependencyNode;
    use airflow_ui_api::dto::structure::NodeType;

    #[test]
    fn the_dependency_response_maps_onto_the_graph_structure() {
        let graph = DependencyGraph {
            nodes: vec![
                DependencyNode {
                    id: "asset:1".to_string(),
                    label: "raw".to_string(),
                    node_type: NodeType::Asset,
                    ..DependencyNode::default()
                },
                DependencyNode {
                    id: "dag:d".to_string(),
                    label: "d".to_string(),
                    node_type: NodeType::Dag,
                    ..DependencyNode::default()
                },
            ],
            edges: vec![airflow_ui_api::dto::dependencies::DependencyEdge {
                source_id: "asset:1".to_string(),
                target_id: "dag:d".to_string(),
            }],
        };
        let structure = structure(&graph);
        assert_eq!(structure.nodes.len(), 2);
        assert_eq!(structure.edges.len(), 1);
        assert_eq!(structure.edges[0].source_id, "asset:1");
    }
}
