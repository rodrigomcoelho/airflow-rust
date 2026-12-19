//! Dioxus SVG rendering for the laid-out graph.
//!
//! The renderer keeps the upstream split: edges are SVG paths in the page
//! coordinate space, nodes are cards at their ELK coordinates
//! (`components/Graph/Edge.tsx`, `TaskNode.tsx`, `DagNode.tsx`, ...). The kit's
//! semantic tokens drive every color, so dark mode is the `.dark` class on the
//! page, not a renderer prop.
//!
//! TODO(FND-03 i18n): the English control labels and `Task Group` / `N Tasks`
//! strings are local stand-ins for `components:graph.*`; switch them to the
//! i18n resolver when the detail shell provides the locale context.
//!
//! Task-instance state is merged after layout, like `Graph.tsx:142-155`: the
//! caller passes [`super::states::NodeState`] by node id, which colors the card
//! border and the minimap and draws the `StateBadge`/`SegmentedStateBar` rows.
//! The upstream task-instance tooltip is not ported (SVG `<title>` carries the
//! group tooltip instead).
//!
//! The canvas geometry, the controls and the minimap follow `@xyflow/react` 12 (MIT), the library
//! behind the upstream graphs, and keep its attribution link and `rf__*` test ids.

use std::collections::{BTreeMap, BTreeSet};

use dioxus::html::input_data::MouseButton;
use dioxus::prelude::*;

use super::colors::{
    card_label, css_color, detail_width, has_state_bar, label_width, minimap_fill, node_fill,
    readable_text_for_fill, subtitle, truncate,
};
use super::selection::gate_path_edge_ids;
use super::states::{NodeState, state_color};
use super::types::{
    AssetConditionType, EdgeLabel, GraphLayout, LayoutEdge, LayoutNode, NodeType, Point,
};
use super::viewport::{ASSET_MIN_ZOOM, MAX_ZOOM, MIN_ZOOM, Viewport};

/// Graph stylesheet; the shell includes it once (it only defines static classes).
pub const GRAPH_CSS: &str = include_str!("../../assets/graph.css");

/// The minimap is hidden above this many nodes, as in `Graph.tsx:221`.
pub const MINIMAP_NODE_LIMIT: usize = 500;

/// The rendered minimap size in CSS pixels (`Graph.tsx:235`).
pub const MINIMAP_WIDTH: f64 = 200.0;
/// The rendered minimap height in CSS pixels (`Graph.tsx:235`).
pub const MINIMAP_HEIGHT: f64 = 150.0;

/// The canvas padding React Flow's `fitView` uses by default.
const FIT_PADDING: f64 = 0.1;

/// Which upstream graph the view reproduces.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum GraphKind {
    /// `layouts/Details/Graph/Graph.tsx`.
    #[default]
    Dag,
    /// `pages/Asset/AssetGraph.tsx`: a higher minimum zoom, plain minimap nodes and no
    /// zoom-to-task control.
    Asset,
}

impl GraphKind {
    const fn min_zoom(self) -> f64 {
        match self {
            Self::Dag => MIN_ZOOM,
            Self::Asset => ASSET_MIN_ZOOM,
        }
    }
}

/// Nodes the page can draw itself as HTML through [`GraphViewProps::page_node`].
fn is_page_node(node: &LayoutNode) -> bool {
    matches!(node.node_type, NodeType::Asset | NodeType::Dag)
}

/// Props for [`GraphView`].
#[derive(Props, Clone, PartialEq)]
pub struct GraphViewProps {
    /// The server-side layout.
    pub layout: GraphLayout,
    /// Currently selected node id.
    #[props(default)]
    pub selected_node_id: Option<String>,
    /// Called with the node id when a node is clicked.
    #[props(default)]
    pub on_select: Option<EventHandler<String>>,
    /// Called with the group id when its expand/collapse button is clicked.
    #[props(default)]
    pub on_toggle_group: Option<EventHandler<String>>,
    /// Called when the download control is clicked; render an `export_svg` response from it.
    #[props(default)]
    pub on_export: Option<EventHandler<()>>,
    /// Title of the download control (`components:graph.downloadImage`).
    #[props(default = "Download graph image".to_string())]
    pub export_label: String,
    /// The upstream graph to reproduce.
    #[props(default)]
    pub kind: GraphKind,
    /// Draws the content of asset and Dag nodes as HTML, for links and live controls. Without it
    /// they are SVG cards. The content sits in a scaled layer: keep dialogs outside of it.
    #[props(default)]
    pub page_node: Option<Callback<LayoutNode, Element>>,
    /// Render the minimap (hidden above 500 nodes either way).
    #[props(default = true)]
    pub show_minimap: bool,
    /// Render the zoom/fit controls.
    #[props(default = true)]
    pub show_controls: bool,
    /// Task-instance state by node id for the selected Dag run; merged after layout.
    #[props(default)]
    pub states: BTreeMap<String, NodeState>,
}

/// The interactive graph surface: SVG canvas, controls and minimap.
///
/// Every color is a kit semantic token, so dark mode is the page's `.dark`
/// class; the shell must include [`GRAPH_CSS`] once. Pan/zoom state is local, and every new
/// layout refits the viewport like `FitViewOnLayout.tsx`.
#[component]
pub fn GraphView(props: GraphViewProps) -> Element {
    let layout = props.layout.clone();
    let kind = props.kind;
    let min_zoom = kind.min_zoom();
    // `AssetGraph.tsx` uses React Flow's initial `fitView` prop, which in 3.4.1 leaves
    // the viewport at its identity transform when the layout arrives asynchronously;
    // the Dag graph's `FitViewOnLayout` refits on every new layout.
    let initial_view = |layout: &GraphLayout| {
        if kind == GraphKind::Asset {
            Viewport {
                x: 0.0,
                y: 0.0,
                width: 1.0,
                height: 1.0,
            }
        } else {
            Viewport::fit(layout, FIT_PADDING)
        }
    };
    let mut viewport = use_signal(|| initial_view(&layout));
    let mut size = use_signal(|| None::<(f64, f64)>);
    let mut origin = use_signal(|| (0.0, 0.0));
    let mut drag = use_signal(|| None::<(f64, f64)>);
    // React Flow measures `offsetWidth`/`offsetHeight`: whole pixels.
    let mut measure = move |width: f64, height: f64| {
        let next = (width.round(), height.round());
        let previous = *size.peek();
        if next.0 <= 0.0 || next.1 <= 0.0 || previous == Some(next) {
            return;
        }
        if let Some(previous) = previous {
            let current = *viewport.peek();
            viewport.set(current.resized(previous, next));
        } else if kind == GraphKind::Asset {
            viewport.set(Viewport {
                x: 0.0,
                y: 0.0,
                width: next.0,
                height: next.1,
            });
        }
        size.set(Some(next));
    };
    let measured = size().is_some();
    use_effect(use_reactive((&layout, &measured), move |(layout, _)| {
        if kind != GraphKind::Asset
            && let Some(size) = *size.peek()
        {
            viewport.set(Viewport::fit_in(&layout, size, FIT_PADDING, min_zoom));
        }
    }));
    let mut zoom_by = move |factor: f64, anchor: Option<(f64, f64)>| {
        if let Some(size) = *size.peek() {
            let current = *viewport.peek();
            viewport.set(current.zoom(factor, anchor, size, min_zoom));
        }
    };

    let selected = props.selected_node_id.clone();
    let gate_edges = gate_path_edge_ids(&layout.nodes, &layout.edges, selected.as_deref());
    let selected_center = selected
        .as_deref()
        .filter(|_| props.kind == GraphKind::Dag)
        .and_then(|id| layout.node(id))
        .map(|node| (node.x + node.width / 2.0, node.y + node.height / 2.0));

    let view = viewport();
    // Before the canvas is measured React Flow draws its identity transform.
    let zoom = size().map_or(1.0, |(width, _)| view.zoom_level(width));
    let (offset_x, offset_y) = if measured {
        (-view.x * zoom, -view.y * zoom)
    } else {
        (0.0, 0.0)
    };
    let svg_size = size().map(|(width, height)| format!("width:{width}px;height:{height}px"));
    let layer_style = format!(
        "transform:translate({offset_x}px,{offset_y}px) scale({zoom});visibility:{}",
        if measured { "visible" } else { "hidden" }
    );

    rsx! {
        div { class: "airflow-graph", "data-testid": "rf__wrapper",
            div {
                class: "airflow-graph__pane",
                onmounted: move |event: Event<MountedData>| {
                    let data = event.data.clone();
                    spawn(async move {
                        if let Ok(rect) = data.get_client_rect().await {
                            origin.set((rect.min_x(), rect.min_y()));
                            measure(rect.width(), rect.height());
                        }
                    });
                },
                onresize: move |event: Event<ResizeData>| {
                    if let Ok(border) = event.data().get_border_box_size() {
                        measure(border.width, border.height);
                    }
                },
                onwheel: move |event: Event<WheelData>| {
                    event.prevent_default();
                    let delta = event.data().delta().strip_units().y;
                    if delta == 0.0 {
                        return;
                    }
                    let factor = if delta < 0.0 { 1.1 } else { 1.0 / 1.1 };
                    let point = event.data().client_coordinates();
                    let (origin_x, origin_y) = *origin.read();
                    zoom_by(factor, Some((point.x - origin_x, point.y - origin_y)));
                },
                onpointerdown: move |event: Event<PointerData>| {
                    if event.data().trigger_button() == Some(MouseButton::Primary) {
                        let point = event.data().client_coordinates();
                        drag.set(Some((point.x, point.y)));
                    }
                },
                onpointermove: move |event: Event<PointerData>| {
                    let start = *drag.read();
                    if let Some((last_x, last_y)) = start {
                        let point = event.data().client_coordinates();
                        let current = *viewport.read();
                        viewport.set(current.pan(point.x - last_x, point.y - last_y, *size.read()));
                        drag.set(Some((point.x, point.y)));
                    }
                },
                onpointerup: move |_| drag.set(None),
                onpointerleave: move |_| drag.set(None),
                GraphBackground { x: offset_x, y: offset_y, zoom }
                if let Some(page_node) = props.page_node {
                    div { class: "airflow-graph__html", style: "{layer_style}",
                        for node in layout.nodes.iter().filter(|node| is_page_node(node)) {
                            div {
                                key: "{node.id}",
                                class: "airflow-graph__html-node",
                                "data-node-id": "{node.id}",
                                "data-testid": "rf__node-{node.id}",
                                style: "transform:translate({node.x}px,{node.y}px);width:{node.width}px;height:{node.height}px",
                                // A press on a link or a switch is not a pan.
                                onpointerdown: move |event| event.stop_propagation(),
                                {page_node.call(node.clone())}
                            }
                        }
                    }
                }
                // Above the HTML nodes: React Flow draws edges at `zIndex: 1`.
                svg {
                    class: "airflow-graph__svg",
                    width: "100%",
                    height: "100%",
                    view_box: "{view.view_box()}",
                    preserve_aspect_ratio: "xMidYMid meet",
                    style: svg_size,
                    GraphContent {
                        layout: layout.clone(),
                        selected_node_id: props.selected_node_id.clone(),
                        gate_edges: gate_edges.clone(),
                        states: props.states.clone(),
                        skip_page_nodes: props.page_node.is_some(),
                        on_select: props.on_select,
                        on_toggle_group: props.on_toggle_group,
                    }
                }
            }
            if props.show_controls {
                GraphControls {
                    on_zoom_in: move |_| zoom_by(1.2, None),
                    on_zoom_out: move |_| zoom_by(1.0 / 1.2, None),
                    on_fit: {
                        let layout = layout.clone();
                        move |_| {
                            if let Some(size) = *size.peek() {
                                viewport.set(Viewport::fit_in(&layout, size, FIT_PADDING, min_zoom));
                            }
                        }
                    },
                    at_max_zoom: measured && zoom >= MAX_ZOOM,
                    at_min_zoom: measured && zoom <= min_zoom,
                    on_zoom_to_selected: selected_center.map(|(x, y)| EventHandler::new(move |_| {
                        let current = *viewport.read();
                        viewport.set(current.centered_on(x, y));
                    })),
                    on_export: props.on_export,
                    export_label: props.export_label.clone(),
                }
            }
            if props.show_minimap && layout.nodes.len() <= MINIMAP_NODE_LIMIT {
                GraphMiniMap {
                    layout: layout.clone(),
                    viewport: view,
                    kind: props.kind,
                    selected_node_id: props.selected_node_id.clone(),
                    states: props.states.clone(),
                    on_center: move |point: Point| {
                        let current = *viewport.read();
                        viewport.set(current.centered_on(point.x, point.y));
                    },
                }
            }
            div { class: "airflow-graph__attribution",
                a {
                    href: "https://reactflow.dev?utm_source=attribution",
                    target: "_blank",
                    rel: "noopener noreferrer",
                    "aria-label": "React Flow attribution",
                    "React Flow"
                }
            }
        }
    }
}

/// The dotted canvas background: React Flow's `<Background />`, a pattern in screen pixels that
/// follows the transform.
#[component]
fn GraphBackground(x: f64, y: f64, zoom: f64) -> Element {
    let gap = 20.0 * zoom;
    let radius = zoom / 2.0;
    rsx! {
        svg {
            class: "airflow-graph__background",
            "data-testid": "rf__background",
            defs {
                pattern {
                    id: "airflow-graph-dots",
                    x: "{x % gap}",
                    y: "{y % gap}",
                    width: "{gap}",
                    height: "{gap}",
                    pattern_units: "userSpaceOnUse",
                    pattern_transform: "translate(-{gap / 2.0},-{gap / 2.0})",
                    circle { cx: "{radius}", cy: "{radius}", r: "{radius}" }
                }
            }
            rect {
                x: "0",
                y: "0",
                width: "100%",
                height: "100%",
                fill: "url(#airflow-graph-dots)",
            }
        }
    }
}

#[derive(Props, Clone, PartialEq)]
pub(crate) struct GraphContentProps {
    pub layout: GraphLayout,
    #[props(default)]
    pub selected_node_id: Option<String>,
    #[props(default)]
    pub gate_edges: BTreeSet<String>,
    #[props(default)]
    pub states: BTreeMap<String, NodeState>,
    /// Leave out the nodes the page draws as HTML.
    #[props(default)]
    pub skip_page_nodes: bool,
    #[props(default)]
    pub on_select: Option<EventHandler<String>>,
    #[props(default)]
    pub on_toggle_group: Option<EventHandler<String>>,
}

/// Edges and nodes without the interactive shell; shared by the live view and the SVG export.
#[component]
pub(crate) fn GraphContent(props: GraphContentProps) -> Element {
    rsx! {
        g { class: "airflow-graph__edges",
            for edge in props.layout.edges.iter() {
                GraphEdgeView {
                    key: "{edge.id}",
                    edge: edge.clone(),
                    selected: props.selected_node_id.as_deref().is_some_and(|selected| {
                        edge.source == selected || edge.target == selected
                    }) || props.gate_edges.contains(&edge.id),
                }
            }
        }
        g { class: "airflow-graph__nodes",
            for node in props.layout.nodes.iter().filter(|node| !(props.skip_page_nodes && is_page_node(node))) {
                GraphNodeView {
                    key: "{node.id}",
                    node: node.clone(),
                    selected: props.selected_node_id.as_deref() == Some(node.id.as_str()),
                    state: props.states.get(&node.id).cloned(),
                    on_select: props.on_select,
                    on_toggle_group: props.on_toggle_group,
                }
            }
        }
    }
}

#[derive(Props, Clone, PartialEq)]
struct GraphEdgeViewProps {
    edge: LayoutEdge,
    #[props(default)]
    selected: bool,
}

/// One edge: ELK sections as paths plus its labels (`Edge.tsx`).
#[component]
fn GraphEdgeView(props: GraphEdgeViewProps) -> Element {
    let edge = props.edge;
    let color = if props.selected {
        match edge.edge_type {
            Some(super::types::EdgeType::Data) => "var(--chakra-colors-purple-500)",
            _ => "var(--chakra-colors-blue-500)",
        }
    } else {
        "var(--chakra-colors-border-inverted)"
    };
    let stroke_width = if props.selected { "3" } else { "1" };
    let dash = edge.is_setup_teardown.then_some("10,5");

    rsx! {
        g {
            class: "airflow-graph__edge",
            "data-edge-id": "{edge.id}",
            "data-testid": "rf__edge-{edge.id}",
            for section in edge.sections.iter() {
                path {
                    d: path_data(section.start_point, &section.bend_points, section.end_point),
                    fill: "none",
                    stroke: "{color}",
                    stroke_width: "{stroke_width}",
                    stroke_linecap: "round",
                    stroke_dasharray: dash,
                }
            }
            for label in edge.labels.iter() {
                if let (Some(x), Some(y)) = (label.x, label.y) {
                    GraphEdgeLabel { label: label.clone(), x, y }
                }
            }
        }
    }
}

#[component]
fn GraphEdgeLabel(label: EdgeLabel, x: f64, y: f64) -> Element {
    rsx! {
        text {
            class: "airflow-graph__edge-label",
            x: "{x}",
            y: "{y + label.height - 3.0}",
            font_size: "14",
            fill: "var(--chakra-colors-fg)",
            "{label.text}"
        }
    }
}

#[derive(Props, Clone, PartialEq)]
struct GraphNodeViewProps {
    node: LayoutNode,
    #[props(default)]
    selected: bool,
    #[props(default)]
    state: Option<NodeState>,
    #[props(default)]
    on_select: Option<EventHandler<String>>,
    #[props(default)]
    on_toggle_group: Option<EventHandler<String>>,
}

/// One node, dispatched by `NodeType` (`graphTypes.ts:23-34`).
#[component]
fn GraphNodeView(props: GraphNodeViewProps) -> Element {
    let node = props.node;
    let id = node.id.clone();
    let on_click = move |_| {
        if let Some(handler) = props.on_select {
            handler.call(id.clone());
        }
    };
    let toggle_id = node.id.clone();
    let tooltip = node.tooltip.clone();
    let body = match node.node_type {
        NodeType::Join => rsx! { JoinNodeView { node: node.clone() } },
        NodeType::AssetCondition => rsx! { AssetConditionNodeView { node: node.clone() } },
        NodeType::Asset => rsx! { AssetNodeView { node: node.clone(), selected: props.selected } },
        NodeType::AssetAlias => {
            rsx! { AssetAliasNodeView { node: node.clone(), selected: props.selected } }
        }
        NodeType::Dag => rsx! { DagNodeView { node: node.clone(), selected: props.selected } },
        _ => rsx! {
            CardNodeView {
                node: node.clone(),
                selected: props.selected,
                state: props.state.clone(),
                on_toggle: props
                    .on_toggle_group
                    .map(|handler| EventHandler::new(move |_| handler.call(toggle_id.clone()))),
            }
        },
    };

    rsx! {
        g {
            class: "airflow-graph__node",
            "data-node-id": "{node.id}",
            transform: "translate({node.x},{node.y})",
            onclick: on_click,
            if let Some(tooltip) = tooltip {
                title { "{tooltip}" }
            }
            {body}
        }
    }
}

#[component]
fn JoinNodeView(node: LayoutNode) -> Element {
    rsx! {
        circle {
            cx: "{node.width / 2.0}",
            cy: "{node.height / 2.0}",
            r: "{node.width / 2.0}",
            fill: "var(--chakra-colors-border-inverted)",
        }
    }
}

#[component]
fn AssetConditionNodeView(node: LayoutNode) -> Element {
    let label = match node.asset_condition_type {
        Some(AssetConditionType::AndGate) => "AND",
        _ => "OR",
    };
    rsx! {
        rect {
            width: "{node.width}",
            height: "{node.height}",
            rx: "4",
            fill: "var(--chakra-colors-bg)",
            stroke: "var(--chakra-colors-border)",
            stroke_width: "1",
        }
        text {
            x: "{node.width / 2.0}",
            y: "{node.height / 2.0 + 4.0}",
            text_anchor: "middle",
            font_size: "10",
            font_weight: "600",
            fill: "var(--chakra-colors-fg)",
            "{label}"
        }
    }
}

#[component]
fn AssetNodeView(node: LayoutNode, #[props(default)] selected: bool) -> Element {
    let label = truncate(&node.label, label_width(&node));
    rsx! {
        rect {
            class: "airflow-graph__card",
            width: "{node.width}",
            height: "{node.height}",
            rx: "5",
            fill: "var(--chakra-colors-bg)",
            stroke: if selected { "var(--chakra-colors-border-inverted)" } else { "var(--chakra-colors-border)" },
            stroke_width: if selected { "4" } else { "2" },
        }
        NodeIcon { node: node.clone(), x: 12.0, y: 16.0 }
        text {
            x: "34",
            y: "{node.height / 2.0 + 5.0}",
            font_size: "16",
            font_weight: "600",
            fill: "var(--chakra-colors-fg)",
            "{label}"
        }
    }
}

#[component]
fn AssetAliasNodeView(node: LayoutNode, #[props(default)] selected: bool) -> Element {
    let label = truncate(&node.label, label_width(&node));
    rsx! {
        rect {
            class: "airflow-graph__card",
            width: "{node.width}",
            height: "{node.height}",
            rx: "5",
            fill: "var(--chakra-colors-bg)",
            stroke: if selected { "var(--chakra-colors-border-inverted)" } else { "var(--chakra-colors-border)" },
            stroke_width: if selected { "4" } else { "2" },
        }
        NodeIcon { node: node.clone(), x: 12.0, y: 16.0 }
        text {
            x: "34",
            y: "{node.height / 2.0 + 5.0}",
            font_size: "16",
            font_weight: "600",
            fill: "var(--chakra-colors-fg)",
            "{label}"
        }
    }
}

#[component]
fn DagNodeView(node: LayoutNode, #[props(default)] selected: bool) -> Element {
    let label = truncate(&node.label, label_width(&node));
    let icon_color = "var(--chakra-colors-fg-muted)";
    rsx! {
        rect {
            class: "airflow-graph__card",
            width: "{node.width}",
            height: "{node.height}",
            rx: "5",
            fill: if node.is_open { "var(--chakra-colors-bg-muted)" } else { "var(--chakra-colors-bg)" },
            stroke: if selected { "var(--chakra-colors-border-inverted)" } else { "var(--chakra-colors-border)" },
            stroke_width: if selected { "4" } else { "2" },
        }
        g { color: "{icon_color}", transform: "translate(12,14)",
            path {
                d: "M1 13 L6 3 L11 13 Z M9 13 L13 7 L17 13 Z",
                fill: "none",
                stroke: "currentColor",
                stroke_width: "1.4",
                stroke_linejoin: "round",
            }
        }
        text {
            x: "34",
            y: "28",
            font_size: "16",
            font_weight: "600",
            fill: "var(--chakra-colors-fg)",
            "{label}"
        }
        if let Some(team) = node.team.as_deref() {
            text {
                x: "12",
                y: "58",
                font_size: "12",
                font_style: "italic",
                fill: "var(--chakra-colors-fg-muted)",
                "{team}"
            }
        }
    }
}

#[derive(Props, Clone, PartialEq)]
struct CardNodeViewProps {
    node: LayoutNode,
    #[props(default)]
    selected: bool,
    #[props(default)]
    state: Option<NodeState>,
    #[props(default)]
    on_toggle: Option<EventHandler<()>>,
}

/// The task/group card (`TaskNode.tsx`), also used for the plain node types.
#[component]
fn CardNodeView(props: CardNodeViewProps) -> Element {
    let node = props.node;
    let label = card_label(&node);
    let full_label = node.label.clone();
    let show_label_title = node.tooltip.is_none();
    let subtitle = subtitle(&node);
    let fill = node_fill(&node);
    let foreground = node
        .ui_fgcolor
        .as_deref()
        .map(css_color)
        .or_else(|| readable_text_for_fill(node.ui_color.as_deref()).map(str::to_string))
        .unwrap_or_else(|| "var(--chakra-colors-fg)".to_string());
    let state = props.state.clone();
    let border = if props.selected {
        "var(--chakra-colors-blue-500)".to_string()
    } else {
        state
            .as_ref()
            .and_then(NodeState::color)
            .unwrap_or_else(|| "var(--chakra-colors-border)".to_string())
    };
    let border_width = if props.selected { "4" } else { "2" };
    let group_button = node.is_group.then(|| {
        let count = node.child_count;
        let noun = if count == 1 { "Task" } else { "Tasks" };
        let sign = if node.is_open { "-" } else { "+" };
        format!("{sign} {count} {noun}")
    });
    let operator = subtitle.map(|text| truncate(&text, detail_width(&node)));
    let badge = state
        .as_ref()
        .and_then(|state| state.state.as_deref())
        .map(str::to_string);
    // A mapped task or collapsed group keeps the segmented bar at the very bottom, so its badge
    // sits one row higher.
    let badge_y = if has_state_bar(&node) {
        node.height - 34.0
    } else {
        node.height - 26.0
    };
    // The badge occupies the row upstream gives the team line, so a state wins
    // over the team (DAG structure nodes never carry a team).
    let team = if state.is_none() {
        node.team
            .as_deref()
            .map(|text| truncate(text, detail_width(&node)))
    } else {
        None
    };

    rsx! {
        rect {
            class: "airflow-graph__card",
            width: "{node.width}",
            height: "{node.height}",
            rx: "5",
            fill: "{fill}",
            stroke: "{border}",
            stroke_width: "{border_width}",
        }
        NodeIcon { node: node.clone(), x: 12.0, y: 14.0 }
        text {
            x: "34",
            y: "27",
            font_size: "16",
            font_weight: "600",
            fill: "{foreground}",
            if show_label_title {
                title { "{full_label}" }
            }
            "{label}"
        }
        if let Some(operator) = operator {
            text {
                x: "12",
                y: "49",
                font_size: "14",
                fill: "{foreground}",
                "{operator}"
            }
        }
        if let Some(team) = team {
            text {
                x: "12",
                y: "66",
                font_size: "12",
                font_style: "italic",
                fill: "var(--chakra-colors-fg-muted)",
                "{team}"
            }
        }
        if let Some(button) = group_button {
            g {
                class: "airflow-graph__group-toggle",
                role: "button",
                tabindex: "0",
                onclick: move |event: Event<MouseData>| {
                    event.stop_propagation();
                    event.prevent_default();
                    if let Some(handler) = props.on_toggle {
                        handler.call(());
                    }
                },
                text {
                    x: "{node.width - 8.0}",
                    y: "24",
                    text_anchor: "end",
                    font_size: "12",
                    fill: "var(--chakra-colors-fg-muted)",
                    "{button}"
                }
            }
        }
        if let Some(badge) = badge {
            StateBadgeView { state: badge, y: badge_y }
        }
        if has_state_bar(&node)
            && let Some(state) = &state
        {
            SegmentedStateBarView {
                state: state.clone(),
                x: 10.0,
                y: node.height - 9.0,
                width: (node.width - 20.0).max(1.0),
            }
        }
    }
}

/// A solid state pill (`StateBadge.tsx`) drawn in SVG instead of a Chakra badge.
#[component]
fn StateBadgeView(state: String, y: f64) -> Element {
    let fill = state_color(&state);
    let contrast = format!("var(--chakra-colors-{state}-contrast)");
    let width = (state.chars().count() as f64 * 7.0 + 16.0).max(34.0);
    rsx! {
        g { class: "airflow-graph__state-badge", "data-state": "{state}",
            rect {
                x: "12",
                y: "{y}",
                width: "{width}",
                height: "19",
                rx: "9.5",
                fill: "{fill}",
            }
            text {
                x: "{12.0 + width / 2.0}",
                y: "{y + 13.5}",
                text_anchor: "middle",
                font_size: "11",
                font_weight: "600",
                fill: "{contrast}",
                "{state}"
            }
        }
    }
}

/// Proportional child-state bar (`SegmentedStateBar.tsx`): priority order, 2 px minimum.
#[component]
fn SegmentedStateBarView(state: NodeState, x: f64, y: f64, width: f64) -> Element {
    let entries = state.sorted_child_states();
    if entries.is_empty() {
        return match state.state {
            Some(single) => rsx! {
                rect {
                    class: "airflow-graph__state-segment",
                    "data-state": "{single}",
                    x: "{x}",
                    y: "{y}",
                    width: "{width}",
                    height: "6",
                    rx: "2",
                    fill: "{state_color(&single)}",
                }
            },
            None => rsx! {},
        };
    }
    let total: i64 = entries.iter().map(|(_, count)| *count).sum();
    let mut offset = x;
    let mut segments = Vec::with_capacity(entries.len());
    for (segment, count) in entries {
        let segment_width = (width * count as f64 / total as f64).max(2.0);
        segments.push((segment.to_string(), offset, segment_width));
        offset += segment_width;
    }
    rsx! {
        g { class: "airflow-graph__state-bar",
            for (segment, segment_x, segment_width) in segments {
                rect {
                    class: "airflow-graph__state-segment",
                    "data-state": "{segment}",
                    x: "{segment_x}",
                    y: "{y}",
                    width: "{segment_width}",
                    height: "6",
                    fill: "{state_color(&segment)}",
                }
            }
        }
    }
}

/// Small glyph per node type; upstream draws these with react-icons.
#[component]
fn NodeIcon(node: LayoutNode, x: f64, y: f64) -> Element {
    let color = node
        .ui_fgcolor
        .as_deref()
        .map(css_color)
        .or_else(|| readable_text_for_fill(node.ui_color.as_deref()).map(str::to_string))
        .unwrap_or_else(|| "var(--chakra-colors-fg-muted)".to_string());
    rsx! {
        g { color: "{color}", transform: "translate({x},{y})",
            match node.node_type {
                NodeType::Asset => rsx! {
                    path {
                        d: "M1 3 C1 1 15 1 15 3 L15 13 C15 15 1 15 1 13 Z M1 3 C1 5 15 5 15 3 M1 8 C1 10 15 10 15 8",
                        fill: "none",
                        stroke: "currentColor",
                        stroke_width: "1.3",
                    }
                },
                NodeType::AssetAlias => rsx! {
                    rect {
                        x: "1",
                        y: "3",
                        width: "14",
                        height: "10",
                        rx: "2",
                        fill: "none",
                        stroke: "currentColor",
                        stroke_width: "1.3",
                        stroke_dasharray: "3,2",
                    }
                },
                NodeType::Dag => rsx! {
                    path {
                        d: "M1 13 L6 3 L11 13 Z",
                        fill: "none",
                        stroke: "currentColor",
                        stroke_width: "1.3",
                    }
                },
                NodeType::Sensor => rsx! {
                    circle {
                        cx: "8",
                        cy: "8",
                        r: "6",
                        fill: "none",
                        stroke: "currentColor",
                        stroke_width: "1.3",
                    }
                    path {
                        d: "M8 4 L8 8 L11 10",
                        fill: "none",
                        stroke: "currentColor",
                        stroke_width: "1.3",
                    }
                },
                NodeType::Trigger => rsx! {
                    path {
                        d: "M8 1 L2 9 L7 9 L6 15 L14 6 L9 6 Z",
                        fill: "currentColor",
                    }
                },
                _ if node.is_group => rsx! {
                    rect {
                        x: "1",
                        y: "1",
                        width: "9",
                        height: "9",
                        rx: "2",
                        fill: "none",
                        stroke: "currentColor",
                        stroke_width: "1.3",
                    }
                    rect {
                        x: "6",
                        y: "6",
                        width: "9",
                        height: "9",
                        rx: "2",
                        fill: "none",
                        stroke: "currentColor",
                        stroke_width: "1.3",
                    }
                },
                _ => rsx! {
                    rect {
                        x: "1",
                        y: "3",
                        width: "14",
                        height: "10",
                        rx: "2",
                        fill: "none",
                        stroke: "currentColor",
                        stroke_width: "1.3",
                    }
                    path {
                        d: "M4 8 L7 11 L12 5",
                        fill: "none",
                        stroke: "currentColor",
                        stroke_width: "1.3",
                    }
                },
            }
        }
    }
}

#[derive(Props, Clone, PartialEq)]
struct GraphMiniMapProps {
    layout: GraphLayout,
    viewport: Viewport,
    kind: GraphKind,
    #[props(default)]
    selected_node_id: Option<String>,
    #[props(default)]
    states: BTreeMap<String, NodeState>,
    on_center: EventHandler<Point>,
}

/// React Flow's `<MiniMap />`: every node, with everything outside the viewport masked.
#[component]
fn GraphMiniMap(props: GraphMiniMapProps) -> Element {
    let view = props.viewport;
    let map = minimap_box(&props.layout, view);
    let selected = props.selected_node_id.clone();
    let on_click = move |event: Event<MouseData>| {
        let point = event.data().element_coordinates();
        // `xMidYMid meet`: the box is narrower than the element, so it is centred horizontally.
        let scale = map.height / MINIMAP_HEIGHT;
        props.on_center.call(Point {
            x: map.x + map.width / 2.0 + (point.x - MINIMAP_WIDTH / 2.0) * scale,
            y: map.y + point.y * scale,
        });
    };
    // The outer rectangle overshoots the box so the mask has no visible edge.
    let mask = format!(
        "M{},{}h{}v{}h-{}z M{},{}h{}v{}h-{}z",
        map.x - map.width,
        map.y - map.height,
        map.width * 3.0,
        map.height * 3.0,
        map.width * 3.0,
        view.x,
        view.y,
        view.width,
        view.height,
        view.width,
    );

    rsx! {
        div { class: "airflow-graph__minimap", "data-testid": "rf__minimap",
            svg {
                width: "{MINIMAP_WIDTH}",
                height: "{MINIMAP_HEIGHT}",
                view_box: "{map.view_box()}",
                role: "img",
                "aria-label": "Mini Map",
                onclick: on_click,
                for node in props.layout.nodes.iter() {
                    if let Some(fill) = minimap_fill(node, props.states.get(&node.id)) {
                        rect {
                            key: "{node.id}",
                            class: "airflow-graph__minimap-node",
                            class: if selected.as_deref() == Some(node.id.as_str()) { "airflow-graph__minimap-node--selected" },
                            x: "{node.x}",
                            y: "{node.y}",
                            width: "{node.width}",
                            height: "{node.height}",
                            rx: "5",
                            fill: if props.kind == GraphKind::Dag { fill },
                            pointer_events: "none",
                        }
                    }
                }
                path {
                    class: "airflow-graph__minimap-mask",
                    d: "{mask}",
                    fill_rule: "evenodd",
                    pointer_events: "none",
                }
            }
        }
    }
}

/// The minimap `viewBox`: the nodes and the viewport, centred, plus `offsetScale` 5 px a side.
fn minimap_box(layout: &GraphLayout, view: Viewport) -> Viewport {
    let (mut left, mut top) = (view.x, view.y);
    let (mut right, mut bottom) = (view.x + view.width, view.y + view.height);
    if let Some((x, y, width, height)) = layout.node_bounds() {
        left = left.min(x);
        top = top.min(y);
        right = right.max(x + width);
        bottom = bottom.max(y + height);
    }
    let scale = ((right - left) / MINIMAP_WIDTH).max((bottom - top) / MINIMAP_HEIGHT);
    Viewport {
        x: 0.0,
        y: 0.0,
        width: scale * (MINIMAP_WIDTH + 10.0),
        height: scale * (MINIMAP_HEIGHT + 10.0),
    }
    .centered_on((left + right) / 2.0, (top + bottom) / 2.0)
}

#[derive(Props, Clone, PartialEq)]
struct GraphControlsProps {
    on_zoom_in: EventHandler<MouseEvent>,
    on_zoom_out: EventHandler<MouseEvent>,
    on_fit: EventHandler<MouseEvent>,
    at_max_zoom: bool,
    at_min_zoom: bool,
    #[props(default)]
    on_zoom_to_selected: Option<EventHandler<MouseEvent>>,
    #[props(default)]
    on_export: Option<EventHandler<()>>,
    export_label: String,
}

/// React Flow's `<Controls />` plus the zoom-to-task and download buttons
/// (`GraphControls.tsx`, `DownloadButton.tsx`).
#[component]
fn GraphControls(props: GraphControlsProps) -> Element {
    rsx! {
        div { class: "airflow-graph__controls", "data-testid": "rf__controls", "aria-label": "Control Panel",
            button {
                r#type: "button",
                class: "airflow-graph__control",
                title: "Zoom In",
                "aria-label": "Zoom In",
                disabled: props.at_max_zoom,
                onclick: move |event| props.on_zoom_in.call(event),
                svg { view_box: "0 0 32 32",
                    path { d: "M32 18.133H18.133V32h-4.266V18.133H0v-4.266h13.867V0h4.266v13.867H32z" }
                }
            }
            button {
                r#type: "button",
                class: "airflow-graph__control",
                title: "Zoom Out",
                "aria-label": "Zoom Out",
                disabled: props.at_min_zoom,
                onclick: move |event| props.on_zoom_out.call(event),
                svg { view_box: "0 0 32 5",
                    path { d: "M0 0h32v4.2H0z" }
                }
            }
            button {
                r#type: "button",
                class: "airflow-graph__control",
                title: "Fit View",
                "aria-label": "Fit View",
                onclick: move |event| props.on_fit.call(event),
                svg { view_box: "0 0 32 30",
                    path { d: "M3.692 4.63c0-.53.4-.938.939-.938h5.215V0H4.708C2.13 0 0 2.054 0 4.63v5.216h3.692V4.631zM27.354 0h-5.2v3.692h5.17c.53 0 .984.4.984.939v5.215H32V4.631A4.624 4.624 0 0027.354 0zm.954 24.83c0 .532-.4.94-.939.94h-5.215v3.768h5.215c2.577 0 4.631-2.13 4.631-4.707v-5.139h-3.692v5.139zm-23.677.94c-.531 0-.939-.4-.939-.94v-5.138H0v5.139c0 2.577 2.13 4.707 4.708 4.707h5.138V25.77H4.631z" }
                }
            }
            if let Some(on_zoom_to_selected) = props.on_zoom_to_selected {
                button {
                    r#type: "button",
                    class: "airflow-graph__control",
                    title: "Zoom to selected task",
                    onclick: move |event| on_zoom_to_selected.call(event),
                    "\u{2316}"
                }
            }
            if let Some(on_export) = props.on_export {
                button {
                    r#type: "button",
                    class: "airflow-graph__control",
                    title: "{props.export_label}",
                    onclick: move |_| on_export.call(()),
                    // `FiDownload` (react-icons/fi).
                    svg {
                        width: "1em",
                        height: "1em",
                        view_box: "0 0 24 24",
                        stroke: "currentColor",
                        stroke_width: "2",
                        stroke_linecap: "round",
                        stroke_linejoin: "round",
                        path { d: "M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4" }
                        polyline { points: "7 10 12 15 17 10" }
                        line { x1: "12", y1: "15", x2: "12", y2: "3" }
                    }
                }
            }
        }
    }
}

/// Renders a standalone SVG document for download (ADR-111 keeps SVG, not PNG).
///
/// The document embeds the kit token sheet, so semantic-variable colors resolve
/// outside the app. `states` merges the same task-instance colors as the live
/// view; `dark` applies the kit's `.dark` token scope.
pub fn export_svg(
    layout: &GraphLayout,
    states: &BTreeMap<String, NodeState>,
    dark: bool,
) -> String {
    let viewport = Viewport::fit(layout, FIT_PADDING);
    let content = dioxus_ssr::render_element(rsx! {
        GraphContent { layout: layout.clone(), states: states.clone() }
    });
    let background = dioxus_ssr::render_element(rsx! {
        GraphBackground { x: -viewport.x, y: -viewport.y, zoom: 1.0 }
    });
    // `chakra-theme` carries the base tokens: a standalone file has no `html` element.
    let class = if dark {
        "airflow-graph-export chakra-theme dark"
    } else {
        "airflow-graph-export chakra-theme"
    };
    let style = format!(
        "{tokens}\n{GRAPH_CSS}\n.airflow-graph-export {{ background: var(--graph-bg); font-family: var(--chakra-fonts-body); }}",
        tokens = airflow_ui_kit::TOKENS_CSS,
    );

    format!(
        "<svg xmlns=\"http://www.w3.org/2000/svg\" class=\"{class}\" width=\"{width}\" height=\"{height}\" viewBox=\"{view_box}\"><style>{style}</style><svg x=\"{x}\" y=\"{y}\" width=\"{width}\" height=\"{height}\">{background}</svg>{content}</svg>",
        x = viewport.x,
        y = viewport.y,
        width = viewport.width,
        height = viewport.height,
        view_box = viewport.view_box(),
    )
}

fn path_data(start: Point, bends: &[Point], end: Point) -> String {
    let mut path = format!("M {} {}", start.x, start.y);
    for point in bends {
        path.push_str(&format!(" L {} {}", point.x, point.y));
    }
    path.push_str(&format!(" L {} {}", end.x, end.y));
    path
}

#[cfg(test)]
mod tests {
    use super::*;

    fn layout() -> GraphLayout {
        GraphLayout {
            width: 1000.0,
            height: 500.0,
            nodes: vec![LayoutNode {
                id: "a".to_string(),
                label: "a".to_string(),
                width: 216.0,
                height: 80.0,
                ..LayoutNode::default()
            }],
            edges: Vec::new(),
        }
    }

    #[test]
    fn path_data_walks_start_bends_end() {
        let path = path_data(
            Point { x: 1.0, y: 2.0 },
            &[Point { x: 3.0, y: 4.0 }],
            Point { x: 5.0, y: 6.0 },
        );
        assert_eq!(path, "M 1 2 L 3 4 L 5 6");
    }

    #[test]
    fn the_minimap_box_matches_the_reference() {
        // Recorded from the 3.4.0 asset page: the 940x807 canvas at `scale(1.5)`.
        let view = Viewport {
            x: -98.75 / 1.5,
            y: -167.0,
            width: 940.0 / 1.5,
            height: 538.0,
        };
        let map = minimap_box(&layout(), view);
        let expected = [-129.1, -184.933_333, 753.2, 573.866_667];
        for (actual, expected) in [map.x, map.y, map.width, map.height]
            .into_iter()
            .zip(expected)
        {
            assert!((actual - expected).abs() < 1e-3, "{actual} != {expected}");
        }
    }
}
