//! The asset graph panel (`pages/Asset/{AssetGraph,AssetPanelButtons}.tsx`).
//!
//! The graph is the FND-11 widget fed by the native `/ui/dependencies` port: the response is the
//! upstream `BaseGraphResponse`, mapped onto the same [`GraphStructure`] the Dag routes use. The
//! panel buttons switch between the scheduling and data dependency graphs; the settings popover
//! picks the ELK direction.
//!
//! The page draws the asset and Dag nodes (`components/Graph/{AssetNode,DagNode}.tsx`) so they can
//! link inside the app and pause a Dag.
//!
//! The direction follows the per-graph `direction-<assetId>` key, falling back to
//! `default_graph_direction` (`DirectionDropdown.tsx`, `AssetGraph.tsx`). Stand-in: the download is
//! an SVG, not a PNG (ADR-111).

use std::collections::{BTreeMap, BTreeSet};

use airflow_ui_api::dto::dependencies::DependencyGraph;
use airflow_ui_kit::ErrorAlert;
use airflow_ui_widgets::graph::{
    Direction, GRAPH_CSS, GraphEdge, GraphKind, GraphNode, GraphStructure, GraphView, LayoutNode,
    LayoutOptions, NodeType, export_svg, layout_cached,
};
use dioxus::prelude::*;

use crate::data::config::use_config;
use crate::data::detail::{self, DagDetails};
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns::asset as asset_api;
use crate::detail::panel::settings_icon;
use crate::pages::dags::actions::{PAUSE_CSS, PauseSwitch, PauseToggle};
use crate::shell::icons::dag_icon;
use crate::shell::{ColorMode, use_shell};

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
pub(crate) fn AssetGraphPanel(
    asset_id: String,
    #[props(default)] asset_name: Option<String>,
) -> Element {
    let shell = use_shell();
    let mut dependency_type = use_signal(|| DependencyKind::Scheduling);
    let mut direction = use_signal(|| Direction::Right);
    let mut options_open = use_signal(|| false);

    use_effect(use_reactive((&asset_id,), move |(asset_id,)| {
        let mut direction = direction;
        direction.set(crate::data::graph::stored_direction(&asset_id));
    }));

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
    let text_widths = use_text_widths(&structure);
    let layout = layout_cached(&structure, &LayoutOptions {
        direction: direction(),
        text_widths: text_widths(),
        ..LayoutOptions::default()
    })
    .map(|layout| (*layout).clone())
    .unwrap_or_default();
    let selected = Some(node_id.clone());
    let mut pause_requested = use_signal(|| None::<String>);
    let pause_pending = use_signal(BTreeSet::<String>::new);
    let selected_asset = node_id.clone();
    let page_node = use_callback(move |node: LayoutNode| match node.node_type {
        NodeType::Dag => rsx! {
            GraphDagNode {
                dag_id: node.label.clone(),
                team: node.team.clone(),
                on_toggle: move |dag_id| pause_requested.set(Some(dag_id)),
                pending: pause_pending,
            }
        },
        _ => rsx! {
            GraphAssetNode {
                asset_id: node.id.trim_start_matches("asset:").to_string(),
                label: node.label.clone(),
                selected: node.id == selected_asset,
            }
        },
    });
    let dag_ids: BTreeSet<String> = structure
        .nodes
        .iter()
        .filter(|node| node.node_type == NodeType::Dag)
        .map(|node| node.label.clone())
        .collect();
    let file_name = format!("{}-graph.svg", asset_name.unwrap_or_else(|| "asset".to_string()));
    let dark = shell.color_mode() == ColorMode::Dark;
    let export_layout = layout.clone();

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
        style { dangerous_inner_html: "{GRAPH_CSS}\n{PAUSE_CSS}" }
        div { class: "asset-graph-panel",
            div { class: "asset-graph-toolbar",
                div { class: "airflow-button-group",
                    airflow_ui_kit::Button {
                        variant: airflow_ui_kit::ButtonVariant::Outline,
                        class: if active == DependencyKind::Scheduling { "asset-graph-kind asset-graph-kind--active" } else { "asset-graph-kind" },
                        aria_pressed: active == DependencyKind::Scheduling,
                        onclick: move |_| dependency_type.set(DependencyKind::Scheduling),
                        "{scheduling_label}"
                    }
                    airflow_ui_kit::Button {
                        variant: airflow_ui_kit::ButtonVariant::Outline,
                        class: if active == DependencyKind::Data { "asset-graph-kind asset-graph-kind--active" } else { "asset-graph-kind" },
                        aria_pressed: active == DependencyKind::Data,
                        onclick: move |_| dependency_type.set(DependencyKind::Data),
                        "{dependencies_label}"
                    }
                }
                div { class: "asset-graph-options",
                    airflow_ui_kit::Button {
                        variant: airflow_ui_kit::ButtonVariant::Outline,
                        class: "airflow-icon-button",
                        aria_label: options_label.clone(),
                        title: options_label.clone(),
                        "aria-haspopup": "dialog",
                        "aria-expanded": if options_open() { "true" } else { "false" },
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
                                        onclick: {
                                            let asset_id = asset_id.clone();
                                            move |_| {
                                                direction.set(value);
                                                crate::data::graph::persist_direction(&asset_id, value);
                                                options_open.set(false);
                                            }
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
                GraphView {
                    layout,
                    selected_node_id: selected,
                    kind: GraphKind::Asset,
                    page_node,
                    export_label: shell.t("components", "graph.downloadImage"),
                    on_export: move |_| {
                        save_svg(&export_svg(&export_layout, &BTreeMap::new(), dark), &file_name);
                    },
                }
            }
            // Outside the canvas: its transform would scale and clip the dialogs.
            for dag_id in dag_ids {
                GraphDagPause {
                    key: "{dag_id}",
                    dag_id: dag_id.clone(),
                    requested: pause_requested,
                    pending: pause_pending,
                }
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

/// `AssetNode.tsx`. Its asset event rows need a Dag run in the route, so this page has none.
#[component]
fn GraphAssetNode(asset_id: String, label: String, selected: bool) -> Element {
    rsx! {
        div { class: if selected { "asset-node asset-node--selected" } else { "asset-node" },
            div { class: "asset-node__row",
                h2 { class: "asset-node__icon",
                    // `FiDatabase` (react-icons/fi).
                    svg {
                        width: "1em",
                        height: "1em",
                        view_box: "0 0 24 24",
                        fill: "none",
                        stroke: "currentColor",
                        stroke_width: "2",
                        stroke_linecap: "round",
                        stroke_linejoin: "round",
                        "aria-hidden": "true",
                        ellipse { cx: "12", cy: "5", rx: "9", ry: "3" }
                        path { d: "M21 12c0 1.66-4 3-9 3s-9-1.34-9-3" }
                        path { d: "M3 5v14c0 1.66 4 3 9 3s9-1.34 9-3V5" }
                    }
                }
                Link { class: "asset-node__link", to: "/assets/{asset_id}", "{label}" }
            }
        }
    }
}

/// `DagNode.tsx`, including the muted italic team line of multi-team deployments.
#[component]
fn GraphDagNode(
    dag_id: String,
    #[props(default)] team: Option<String>,
    on_toggle: EventHandler<String>,
    pending: Signal<BTreeSet<String>>,
) -> Element {
    let (dag, _) = use_graph_dag(&dag_id)?;
    let is_pending = pending.read().contains(&dag_id);
    let display_name = dag
        .as_ref()
        .map_or_else(|| dag_id.clone(), |dag| dag.dag_display_name.clone());
    rsx! {
        div { class: "asset-node",
            div { class: "asset-node__row asset-node__row--dag",
                {dag_icon(16)}
                PauseSwitch {
                    display_name: display_name.clone(),
                    scheduling_state: dag.as_ref().map(|dag| dag.scheduling_state.clone()).unwrap_or_default(),
                    disabled: dag.is_none() || is_pending,
                    on_toggle: {
                        let dag_id = dag_id.clone();
                        move |_| on_toggle.call(dag_id.clone())
                    },
                }
            }
            Link { class: "asset-node__link", to: "/dags/{dag_id}", "{display_name}" }
            if let Some(team) = team {
                p { class: "asset-node__team", "{team}" }
            }
        }
    }
}

/// The dialogs and the mutation behind one node's pause switch.
#[component]
fn GraphDagPause(
    dag_id: String,
    requested: Signal<Option<String>>,
    pending: Signal<BTreeSet<String>>,
) -> Element {
    let config = use_config()?;
    let (dag, has_unfinished_runs) = use_graph_dag(&dag_id)?;
    let Some(dag) = dag else {
        return rsx! {};
    };
    let mut pending_set = pending;
    let pending_id = dag_id.clone();
    rsx! {
        PauseToggle {
            dag_id,
            display_name: dag.dag_display_name,
            scheduling_state: dag.scheduling_state,
            has_unfinished_runs,
            confirm: config
                .data
                .as_ref()
                .is_some_and(|config| config.require_confirmation_dag_change),
            requested,
            on_pending_change: move |is_pending| {
                if is_pending {
                    pending_set.write().insert(pending_id.clone());
                } else {
                    pending_set.write().remove(&pending_id);
                }
            },
        }
    }
}

/// The two queries of `DagNode.tsx`: the Dag, and whether it has unfinished runs.
fn use_graph_dag(dag_id: &str) -> Result<(Option<DagDetails>, Option<bool>), RenderError> {
    const UNFINISHED: &str = "limit=1&state=queued&state=running";
    let dag = use_query(
        detail::dag_details_key(dag_id),
        {
            let dag_id = dag_id.to_string();
            move || {
                let dag_id = dag_id.clone();
                async move {
                    detail::dag_details(dag_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?
    .data
    .clone();
    let unfinished = use_query(
        detail::dag_run_list_key(dag_id, UNFINISHED),
        {
            let dag_id = dag_id.to_string();
            move || {
                let dag_id = dag_id.clone();
                async move {
                    detail::dag_runs(dag_id, Some(UNFINISHED.to_string()))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions {
            enabled: dag
                .as_ref()
                .is_some_and(|dag| dag.scheduling_state == "active"),
            ..QueryOptions::default()
        },
    )?
    .data
    .as_ref()
    .map(|runs| !runs.dag_runs.is_empty());
    Ok((dag, unfinished))
}

/// The node label widths measured like `elkGraphUtils.ts:75-83`; empty until the browser answers,
/// so the server and the first client render share the fallback layout.
fn use_text_widths(structure: &GraphStructure) -> Signal<BTreeMap<String, f64>> {
    let mut widths = use_signal(BTreeMap::<String, f64>::new);
    let labels: Vec<String> = structure
        .nodes
        .iter()
        .map(|node| node.label.clone())
        .collect();
    use_effect(use_reactive((&labels,), move |(labels,)| {
        if labels.is_empty() {
            return;
        }
        spawn(async move {
            let texts = serde_json::to_string(&labels).unwrap_or_default();
            let measured = dioxus::document::eval(&format!(
                "const context = document.createElement('canvas').getContext('2d');\
                 if (!context) {{ return []; }}\
                 context.font = `bold 18px ${{getComputedStyle(document.body).fontFamily}}`;\
                 return {texts}.map((text) => context.measureText(text).width);"
            ))
            .join::<Vec<f64>>()
            .await;
            if let Ok(measured) = measured {
                // Merge: a slow answer for the other graph must not drop these labels.
                widths.write().extend(labels.into_iter().zip(measured));
            }
        });
    }));
    widths
}

fn save_svg(svg: &str, file_name: &str) {
    let [svg, file_name] =
        [svg, file_name].map(|text| serde_json::to_string(text).unwrap_or_default());
    let _ = dioxus::document::eval(&format!(
        "const url = URL.createObjectURL(new Blob([{svg}], {{type: 'image/svg+xml'}}));\
         const link = document.createElement('a');\
         link.href = url;\
         link.download = {file_name};\
         link.click();\
         URL.revokeObjectURL(url);"
    ));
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
                    team: Some("team_a".to_string()),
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
        assert_eq!(structure.nodes[1].team.as_deref(), Some("team_a"));
    }
}
