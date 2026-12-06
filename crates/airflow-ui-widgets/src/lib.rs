//! Airflow 3.4.0 UI widgets.
//!
//! `graph` is FND-11: a server-side ELK layout engine plus a Dioxus SVG renderer
//! for the DAG and asset graphs. It ports
//! `airflow-core/src/airflow/ui/src/components/Graph` and the graph half of
//! `.../layouts/Details/Graph` from Apache Airflow 3.4.0.
//!
//! `grid` is FND-10: the run × task grid of the detail pages, ported from
//! `.../layouts/Details/Grid` (virtualized rows, task groups, run bars, version
//! flags, NDJSON `ti_summaries` consumption and Shift+Arrow navigation).
//!
//! ```
//! use airflow_ui_widgets::graph::{
//!     Direction, GraphEdge, GraphNode, GraphStructure, LayoutOptions, NodeType,
//!     compute_layout,
//! };
//!
//! let structure = GraphStructure {
//!     nodes: vec![
//!         GraphNode::new("extract", "extract", NodeType::Task),
//!         GraphNode::new("load", "load", NodeType::Task),
//!     ],
//!     edges: vec![GraphEdge::new("extract", "load")],
//! };
//! let layout = compute_layout(
//!     &structure,
//!     &LayoutOptions {
//!         direction: Direction::Right,
//!         ..LayoutOptions::default()
//!     },
//! )
//! .unwrap();
//! assert_eq!(layout.nodes.len(), 2);
//! ```
//!
//! The renderer is [`graph::GraphView`]; a standalone SVG for download is
//! [`graph::export_svg`] (ADR-111 keeps SVG instead of the upstream PNG).
//! Server functions should use [`graph::layout_cached`], keyed by structure,
//! open groups, direction and DAG version.

pub mod graph;
pub mod grid;
