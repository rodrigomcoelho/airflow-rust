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

use std::collections::{BTreeMap, BTreeSet};

use dioxus::html::input_data::MouseButton;
use dioxus::prelude::*;

use super::colors::{
    css_color, detail_width, display_label, has_state_bar, label_width, minimap_fill, node_fill,
    readable_text_for_fill, subtitle, truncate,
};
use super::selection::gate_path_edge_ids;
use super::states::{NodeState, state_color};
use super::types::{
    AssetConditionType, EdgeLabel, GraphLayout, LayoutEdge, LayoutNode, NodeType, Point,
};
use super::viewport::Viewport;

/// Graph stylesheet; the shell includes it once (it only defines static classes).
pub const GRAPH_CSS: &str = include_str!("../../assets/graph.css");

/// The minimap is hidden above this many nodes, as in `Graph.tsx:221`.
pub const MINIMAP_NODE_LIMIT: usize = 500;

/// The rendered minimap size in CSS pixels (`Graph.tsx:235`).
pub const MINIMAP_WIDTH: f64 = 200.0;
/// The rendered minimap height in CSS pixels (`Graph.tsx:235`).
pub const MINIMAP_HEIGHT: f64 = 150.0;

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
/// class; the shell must include [`GRAPH_CSS`] once. Pan/zoom state is local.
/// When a new layout is committed, mount the component with a new `key` so the
/// viewport refits, mirroring `FitViewOnLayout.tsx`.
#[component]
pub fn GraphView(props: GraphViewProps) -> Element {
    let layout = props.layout.clone();
    let mut viewport = use_signal(|| Viewport::fit(&layout, 0.1));
    let mut size = use_signal(|| None::<(f64, f64)>);
    let mut origin = use_signal(|| (0.0, 0.0));
    let mut drag = use_signal(|| None::<(f64, f64)>);

    let selected = props.selected_node_id.clone();
    let gate_edges = gate_path_edge_ids(&layout.nodes, &layout.edges, selected.as_deref());

    let can_zoom_to_selected = props
        .selected_node_id
        .as_deref()
        .is_some_and(|id| layout.node(id).is_some());
    let zoom_to_selected_layout = layout.clone();
    let zoom_to_selected_id = props.selected_node_id.clone();

    let view_box = viewport.read().view_box();
    let graph_width = layout.width.max(1.0);
    let graph_height = layout.height.max(1.0);

    rsx! {
        div { class: "airflow-graph",
            svg {
                class: "airflow-graph__svg",
                width: "100%",
                height: "100%",
                view_box: "{view_box}",
                preserve_aspect_ratio: "xMidYMid meet",
                onmounted: move |event: Event<MountedData>| {
                    let data = event.data.clone();
                    spawn(async move {
                        if let Ok(rect) = data.get_client_rect().await {
                            size.set(Some((rect.width(), rect.height())));
                            origin.set((rect.min_x(), rect.min_y()));
                        }
                    });
                },
                onresize: move |event: Event<ResizeData>| {
                    if let Ok(border) = event.data().get_border_box_size() {
                        size.set(Some((border.width, border.height)));
                    }
                },
                onwheel: {
                    let layout = layout.clone();
                    move |event: Event<WheelData>| {
                        event.prevent_default();
                        let delta = event.data().delta().strip_units().y;
                        if delta == 0.0 {
                            return;
                        }
                        let factor = if delta < 0.0 { 1.1 } else { 1.0 / 1.1 };
                        let point = event.data().client_coordinates();
                        let (origin_x, origin_y) = *origin.read();
                        let measured = *size.read();
                        let anchor = measured.map(|_| (point.x - origin_x, point.y - origin_y));
                        let current = *viewport.read();
                        viewport.set(current.zoom(&layout, factor, anchor, measured));
                    }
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
                GraphBackground { width: graph_width, height: graph_height }
                GraphContent {
                    layout: layout.clone(),
                    selected_node_id: props.selected_node_id.clone(),
                    gate_edges: gate_edges.clone(),
                    states: props.states.clone(),
                    on_select: props.on_select,
                    on_toggle_group: props.on_toggle_group,
                }
            }
            if props.show_controls {
                GraphControls {
                    on_zoom_in: {
                        let layout = layout.clone();
                        move |_| {
                            let current = *viewport.read();
                            viewport.set(current.zoom(&layout, 1.2, None, *size.read()));
                        }
                    },
                    on_zoom_out: {
                        let layout = layout.clone();
                        move |_| {
                            let current = *viewport.read();
                            viewport.set(current.zoom(&layout, 1.0 / 1.2, None, *size.read()));
                        }
                    },
                    on_fit: {
                        let layout = layout.clone();
                        move |_| viewport.set(Viewport::fit(&layout, 0.1))
                    },
                    on_zoom_to_selected: if can_zoom_to_selected {
                        Some(EventHandler::new(move |_| {
                            if let Some(node) = zoom_to_selected_id
                                .as_deref()
                                .and_then(|id| zoom_to_selected_layout.node(id))
                            {
                                let current = *viewport.read();
                                viewport.set(current.centered_on(
                                    node.x + node.width / 2.0,
                                    node.y + node.height / 2.0,
                                ));
                            }
                        }))
                    } else {
                        None
                    },
                    on_export: props.on_export,
                }
            }
            if props.show_minimap && layout.nodes.len() <= MINIMAP_NODE_LIMIT {
                GraphMiniMap {
                    layout: layout.clone(),
                    viewport: *viewport.read(),
                    selected_node_id: props.selected_node_id.clone(),
                    states: props.states.clone(),
                    on_center: move |point: Point| {
                        let current = *viewport.read();
                        viewport.set(current.centered_on(point.x, point.y));
                    },
                }
            }
        }
    }
}

/// The dotted canvas background (`<Background />` in `Graph.tsx:212`).
#[component]
fn GraphBackground(width: f64, height: f64) -> Element {
    rsx! {
        defs {
            pattern {
                id: "airflow-graph-dots",
                width: "20",
                height: "20",
                pattern_units: "userSpaceOnUse",
                circle {
                    cx: "1",
                    cy: "1",
                    r: "1",
                    fill: "var(--chakra-colors-gray-800)",
                }
            }
        }
        rect {
            class: "airflow-graph__background",
            x: "0",
            y: "0",
            width: "{width}",
            height: "{height}",
            fill: "url(#airflow-graph-dots)",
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
            for node in props.layout.nodes.iter() {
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
        g { class: "airflow-graph__edge", "data-edge-id": "{edge.id}",
            for section in edge.sections.iter() {
                path {
                    d: path_data(section.start_point, &section.bend_points, section.end_point),
                    fill: "none",
                    stroke: "{color}",
                    stroke_width: "{stroke_width}",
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
    let label = truncate(&display_label(&node), label_width(&node));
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
    #[props(default)]
    selected_node_id: Option<String>,
    #[props(default)]
    states: BTreeMap<String, NodeState>,
    on_center: EventHandler<Point>,
}

/// Pannable minimap (`Graph.tsx:218-238`): node fill by depth parity and a viewport box.
#[component]
fn GraphMiniMap(props: GraphMiniMapProps) -> Element {
    let layout = props.layout.clone();
    let view_box = format!("0 0 {} {}", layout.width.max(1.0), layout.height.max(1.0));
    let selected = props.selected_node_id.clone();
    let on_click = {
        let layout = layout.clone();
        move |event: Event<MouseData>| {
            let point = event.data().element_coordinates();
            if let Some(graph_point) = minimap_point(&layout, point.x, point.y) {
                props.on_center.call(graph_point);
            }
        }
    };

    rsx! {
        svg {
            class: "airflow-graph__minimap",
            width: "{MINIMAP_WIDTH}",
            height: "{MINIMAP_HEIGHT}",
            view_box: "{view_box}",
            preserve_aspect_ratio: "xMidYMid meet",
            onclick: on_click,
            rect {
                x: "0",
                y: "0",
                width: "{layout.width.max(1.0)}",
                height: "{layout.height.max(1.0)}",
                fill: "var(--chakra-colors-bg)",
                pointer_events: "none",
            }
            for node in layout.nodes.iter() {
                if let Some(fill) = minimap_fill(node, props.states.get(&node.id)) {
                    rect {
                        key: "{node.id}",
                        x: "{node.x}",
                        y: "{node.y}",
                        width: "{node.width}",
                        height: "{node.height}",
                        fill: "{fill}",
                        stroke: if selected.as_deref() == Some(node.id.as_str()) { "var(--chakra-colors-blue-500)" } else { "none" },
                        stroke_width: "15",
                        vector_effect: "non-scaling-stroke",
                        pointer_events: "none",
                    }
                }
            }
            rect {
                class: "airflow-graph__minimap-viewport",
                x: "{props.viewport.x}",
                y: "{props.viewport.y}",
                width: "{props.viewport.width}",
                height: "{props.viewport.height}",
                fill: "none",
                stroke: "var(--chakra-colors-fg-muted)",
                stroke_width: "2",
                vector_effect: "non-scaling-stroke",
                pointer_events: "none",
            }
        }
    }
}

#[derive(Props, Clone, PartialEq)]
struct GraphControlsProps {
    on_zoom_in: EventHandler<MouseEvent>,
    on_zoom_out: EventHandler<MouseEvent>,
    on_fit: EventHandler<MouseEvent>,
    #[props(default)]
    on_zoom_to_selected: Option<EventHandler<MouseEvent>>,
    #[props(default)]
    on_export: Option<EventHandler<()>>,
}

/// Zoom/fit controls plus optional zoom-to-task and export buttons (`GraphControls.tsx`).
#[component]
fn GraphControls(props: GraphControlsProps) -> Element {
    rsx! {
        div { class: "airflow-graph__controls",
            button {
                r#type: "button",
                class: "airflow-graph__control",
                title: "Zoom in",
                onclick: move |event| props.on_zoom_in.call(event),
                "+"
            }
            button {
                r#type: "button",
                class: "airflow-graph__control",
                title: "Zoom out",
                onclick: move |event| props.on_zoom_out.call(event),
                "\u{2212}"
            }
            button {
                r#type: "button",
                class: "airflow-graph__control",
                title: "Fit view",
                onclick: move |event| props.on_fit.call(event),
                "\u{26f6}"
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
                    title: "Download graph SVG",
                    onclick: move |_| on_export.call(()),
                    "\u{2b07}"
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
    let viewport = Viewport::fit(layout, 0.1);
    let content = dioxus_ssr::render_element(rsx! {
        GraphContent { layout: layout.clone(), states: states.clone() }
    });
    let background = dioxus_ssr::render_element(rsx! {
        GraphBackground {
            width: layout.width.max(1.0),
            height: layout.height.max(1.0),
        }
    });
    let class = if dark {
        "airflow-graph-export dark"
    } else {
        "airflow-graph-export"
    };
    let style = format!(
        "{tokens}\n{GRAPH_CSS}\n.airflow-graph-export {{ background: var(--chakra-colors-brand-50); }}\n.airflow-graph-export.dark {{ background: var(--chakra-colors-brand-950); }}",
        tokens = airflow_ui_kit::TOKENS_CSS,
    );

    format!(
        "<svg xmlns=\"http://www.w3.org/2000/svg\" class=\"{class}\" width=\"{width}\" height=\"{height}\" viewBox=\"{view_box}\"><style>{style}</style>{background}{content}</svg>",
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

/// Maps an element-relative minimap click to graph coordinates.
fn minimap_point(layout: &GraphLayout, x: f64, y: f64) -> Option<Point> {
    let graph_width = layout.width.max(1.0);
    let graph_height = layout.height.max(1.0);
    let scale = (MINIMAP_WIDTH / graph_width).min(MINIMAP_HEIGHT / graph_height);
    if scale <= 0.0 {
        return None;
    }
    let content_width = graph_width * scale;
    let content_height = graph_height * scale;
    let offset_x = (MINIMAP_WIDTH - content_width) / 2.0;
    let offset_y = (MINIMAP_HEIGHT - content_height) / 2.0;
    Some(Point {
        x: ((x - offset_x) / scale).clamp(0.0, graph_width),
        y: ((y - offset_y) / scale).clamp(0.0, graph_height),
    })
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
    fn minimap_clicks_map_into_graph_coordinates() {
        // 200x150 minimap for a 1000x500 graph: scale 0.2, centered vertically.
        let point = minimap_point(&layout(), 100.0, 75.0).unwrap();
        assert!((point.x - 500.0).abs() < f64::EPSILON);
        assert!((point.y - 250.0).abs() < f64::EPSILON);
    }

    #[test]
    fn minimap_clicks_clamp_to_the_graph() {
        let point = minimap_point(&layout(), -50.0, 1000.0).unwrap();
        assert_eq!(point.x, 0.0);
        assert_eq!(point.y, 500.0);
    }
}
