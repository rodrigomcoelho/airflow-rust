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
//!
//! `gantt` is FND-12: the run timeline from `layouts/Details/Gantt`, with the
//! row geometry and scroll contract shared with the Grid. `charts` is FND-15:
//! SVG ports of the four Chart.js surfaces plus the pool usage bar.
//!
//! `logs` is FND-13: the task-instance log viewer: ANSI parsing, structured
//! JSON logs, `::group::` folding, level/source filters, search, wrap, and the
//! header/content widgets. It ports
//! `airflow-core/src/airflow/ui/src/pages/TaskInstance/Logs` from Apache
//! Airflow 3.4.0.
//!
//! `code` is FND-14: [`code::CodeView`] is the read-only Monaco replacement
//! (syntect highlighting, line numbers, wrap, copy) and [`code::CodeDiffView`]
//! is the side-by-side DAG version diff. `markdown` is FND-16:
//! [`markdown::Markdown`] renders GFM through comrak, code fences through the
//! same highlighter, and `math`/`mermaid` fences through `katex-rs`/`merman`.
//! Both export their stylesheet (`code::CODE_CSS`, `markdown::MARKDOWN_CSS`);
//! the shell includes each once.

mod i18n;

pub mod charts;
pub mod code;
pub mod gantt;
pub mod graph;
pub mod grid;
pub mod logs;
pub mod markdown;
