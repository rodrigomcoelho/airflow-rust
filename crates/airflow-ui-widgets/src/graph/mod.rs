//! FND-11 graphics: ELK layout and the Dioxus SVG graph renderer.
//!
//! The pipeline is [`types::GraphStructure`] → [`elk::compute_layout`] (or
//! [`cache::layout_cached`]) → [`types::GraphLayout`] → [`render::GraphView`] /
//! [`render::export_svg`]. See `docs/MAP.md` FND-11 and
//! `docs/research/ui-heavy-widgets.md` §1.

pub mod cache;
pub mod colors;
pub mod elk;
pub mod render;
pub mod selection;
pub mod states;
pub mod types;
pub mod viewport;

pub use cache::{LAYOUT_CACHE, LayoutCache, layout_cached};
pub use elk::{LayoutError, compute_layout, text_width};
pub use render::{GRAPH_CSS, GraphKind, GraphView, GraphViewProps, export_svg};
pub use selection::gate_path_edge_ids;
pub use states::{NodeState, state_color};
pub use types::{
    AssetConditionType, Direction, EdgeLabel, EdgeSection, EdgeType, GraphEdge, GraphLayout,
    GraphNode, GraphStructure, LayoutEdge, LayoutNode, LayoutOptions, NodeType, Point,
    SetupTeardownType,
};
pub use viewport::Viewport;
