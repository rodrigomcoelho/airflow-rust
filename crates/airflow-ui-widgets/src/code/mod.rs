//! FND-14: the read-only code viewer and the side-by-side diff.
//!
//! [`CodeView`] is the Monaco replacement for `pages/Dag/Code/Code.tsx`;
//! [`CodeDiffView`] is the `DiffEditor` replacement for
//! `pages/Dag/Code/CodeDiffViewer.tsx`. Both highlight on the server through
//! [`highlight`], keep line numbers on, and expose the wrap/copy controls of
//! the upstream page. The shell includes [`CODE_CSS`] once.
//!
//! ```
//! use airflow_ui_widgets::code::{CodeView, Language, highlight};
//!
//! let lines = highlight("print('hi')\n", Language::Python);
//! assert_eq!(lines.len(), 1);
//!
//! # use dioxus::prelude::*;
//! let view = rsx! {
//!     CodeView { code: "print('hi')".to_string(), language: "python".to_string() }
//! };
//! assert!(dioxus_ssr::render_element(view).contains("airflow-code__line"));
//! ```

mod diff;
mod highlight;
mod language;
mod view;

pub use diff::{DiffKind, DiffLine, DiffRow, side_by_side};
pub use highlight::{CodeToken, highlight, highlight_line};
pub use language::Language;
pub(crate) use view::copy_to_clipboard;
pub use view::{CODE_CSS, CodeDiffView, CodeDiffViewProps, CodeView, CodeViewProps};
