//! FND-16: GFM markdown for DAG, task and group docs and notes.
//!
//! [`Markdown`] ports `components/ReactMarkdown.tsx`: GFM tables, task lists,
//! autolinks and strikethrough, sanitized links, no raw HTML. Fenced `math`
//! and `mermaid` blocks are rendered by [`render_math`] and [`render_mermaid`];
//! every other fence goes through the same server-side highlighter as
//! [`crate::code::CodeView`]. The shell includes [`MARKDOWN_CSS`] once.
//!
//! ```
//! use airflow_ui_widgets::markdown::Markdown;
//! use dioxus::prelude::*;
//!
//! let view = rsx! {
//!     Markdown { source: "| a | b |\n|---|---|\n| 1 | 2 |".to_string() }
//! };
//! let html = dioxus_ssr::render_element(view);
//! assert!(html.contains("airflow-markdown__table"));
//! assert!(html.contains("<th"));
//! ```

mod math;
mod mermaid;
mod render;

pub use math::render_math;
pub use mermaid::render_mermaid;
pub use render::render_markdown;

use dioxus::prelude::*;

/// Markdown stylesheet; the shell includes it once.
///
/// It bundles the upstream KaTeX 0.19.1 stylesheet because `katex-rs` emits
/// KaTeX HTML+MathML but ships no CSS. TODO(FND-20 assets): serve the upstream
/// `katex@0.19.1/dist/fonts/*` files at `/static/rust-ui/katex/fonts/`; without
/// them the math still lays out, with the browser's serif fallback faces.
pub const MARKDOWN_CSS: &str = concat!(
    include_str!("../../assets/markdown.css"),
    "\n",
    include_str!("../../assets/katex.css")
);

/// Props for [`Markdown`].
#[derive(Props, Clone, PartialEq)]
pub struct MarkdownProps {
    /// Markdown source (`doc_md`, notes, flexible-form descriptions).
    pub source: String,
    /// Render Mermaid with the dark theme; pass the page's color mode.
    #[props(default)]
    pub dark: bool,
    /// Accessible label for the copy controls.
    #[props(default = "Copy".to_string())]
    pub copy_label: String,
}

/// Renders GitHub-flavored Markdown.
///
/// TODO(FND-03 i18n): `copy_label` defaults to the English
/// `components:clipboard.copy` value; the page supplies the translated string.
#[component]
pub fn Markdown(props: MarkdownProps) -> Element {
    let children = render_markdown(&props.source, props.dark, &props.copy_label);
    rsx! {
        div { class: "airflow-markdown", {children.into_iter()} }
    }
}
