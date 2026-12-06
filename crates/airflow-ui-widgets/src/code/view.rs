//! Dioxus code and diff viewers.
//!
//! The viewer replaces Monaco for the read-only DAG code page
//! (`pages/Dag/Code/Code.tsx`): line numbers are always on, wrapping starts
//! from the `default_wrap` config, and the copy control mirrors
//! `LazyClipboard`. Folding, the Monaco find widget and intraline diff detail
//! are intentionally absent (ADR-111).
//!
//! TODO(FND-03 i18n): the control labels are English stand-ins for
//! `components:clipboard.copy` and `common:*`; switch them to the i18n
//! resolver when the page provides the locale context.

use dioxus::prelude::*;

use super::diff::{DiffKind, DiffRow, side_by_side};
use super::highlight::{CodeToken, highlight};
use super::language::Language;

/// Code viewer stylesheet; the shell includes it once.
pub const CODE_CSS: &str = include_str!("../../assets/code.css");

/// Props for [`CodeView`].
#[derive(Props, Clone, PartialEq)]
pub struct CodeViewProps {
    /// The source text.
    pub code: String,
    /// API language or fence info string; unknown values render as plain text.
    #[props(default)]
    pub language: String,
    /// Render the line-number gutter.
    #[props(default = true)]
    pub line_numbers: bool,
    /// Initial wrap state, from `default_wrap` upstream.
    #[props(default)]
    pub wrap: bool,
    /// Render the language label, wrap and copy controls.
    #[props(default = true)]
    pub show_toolbar: bool,
    /// Accessible label for the copy control.
    #[props(default = "Copy".to_string())]
    pub copy_label: String,
    /// Accessible label for the wrap control in its unwrapped state.
    #[props(default = "Wrap".to_string())]
    pub wrap_label: String,
    /// Accessible label for the wrap control in its wrapped state.
    #[props(default = "Unwrap".to_string())]
    pub unwrap_label: String,
}

/// A read-only, server-highlighted code viewer.
#[component]
pub fn CodeView(props: CodeViewProps) -> Element {
    let language = Language::from_token(&props.language);
    let lines = highlight(&props.code, language);
    let mut wrap = use_signal(|| props.wrap);
    let wrapped = *wrap.read();
    let code = props.code.clone();

    rsx! {
        div {
            class: if wrapped { "airflow-code airflow-code--wrap" } else { "airflow-code" },
            "data-language": language.label(),
            if props.show_toolbar {
                div { class: "airflow-code__toolbar",
                    span { class: "airflow-code__language", "{language.label()}" }
                    div { class: "airflow-code__actions",
                        button {
                            r#type: "button",
                            class: if wrapped { "airflow-code__button airflow-code__button--active" } else { "airflow-code__button" },
                            "aria-label": if wrapped { props.unwrap_label.clone() } else { props.wrap_label.clone() },
                            "aria-pressed": wrapped,
                            title: if wrapped { props.unwrap_label.clone() } else { props.wrap_label.clone() },
                            onclick: move |_| wrap.toggle(),
                            WrapIcon {}
                        }
                        button {
                            r#type: "button",
                            class: "airflow-code__button",
                            "aria-label": "{props.copy_label}",
                            title: "{props.copy_label}",
                            onclick: {
                                let code = code.clone();
                                move |_| copy_to_clipboard(&code)
                            },
                            CopyIcon {}
                        }
                    }
                }
            }
            div { class: "airflow-code__scroll", tabindex: "0",
                pre { class: "airflow-code__pre",
                    code { class: "airflow-code__code",
                        for (index, tokens) in lines.iter().enumerate() {
                            span {
                                key: "{index}",
                                class: "airflow-code__line",
                                "data-line": "{index + 1}",
                                if props.line_numbers {
                                    span { class: "airflow-code__number", "aria-hidden": "true", "{index + 1}" }
                                }
                                span { class: "airflow-code__text",
                                    TokenSpans { tokens: tokens.clone() }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Props for [`CodeDiffView`].
#[derive(Props, Clone, PartialEq)]
pub struct CodeDiffViewProps {
    /// The base version's source.
    pub original: String,
    /// The selected version's source.
    pub modified: String,
    /// API language or fence info string.
    #[props(default = "python".to_string())]
    pub language: String,
    /// Accessible label for the copy control.
    #[props(default = "Copy".to_string())]
    pub copy_label: String,
    /// Render the label and copy control; the DAG code page keeps these in its
    /// own header, as `Code.tsx` does.
    #[props(default)]
    pub show_toolbar: bool,
}

/// A read-only side-by-side diff, the layout of `CodeDiffViewer.tsx`.
#[component]
pub fn CodeDiffView(props: CodeDiffViewProps) -> Element {
    let language = Language::from_token(&props.language);
    let rows = side_by_side(&props.original, &props.modified, language);
    let modified = props.modified.clone();

    rsx! {
        div { class: "airflow-code airflow-code--diff", "data-language": language.label(),
            if props.show_toolbar {
                div { class: "airflow-code__toolbar",
                    span { class: "airflow-code__language", "diff" }
                    div { class: "airflow-code__actions",
                        button {
                            r#type: "button",
                            class: "airflow-code__button",
                            "aria-label": "{props.copy_label}",
                            title: "{props.copy_label}",
                            onclick: move |_| copy_to_clipboard(&modified),
                            CopyIcon {}
                        }
                    }
                }
            }
            div { class: "airflow-code__diff-scroll", tabindex: "0",
                div { class: "airflow-code__diff", role: "table",
                    for (index, row) in rows.iter().enumerate() {
                        DiffRowView { key: "{index}", row: row.clone() }
                    }
                }
            }
        }
    }
}

#[component]
fn DiffRowView(row: DiffRow) -> Element {
    let kind = match row.kind {
        DiffKind::Equal => "equal",
        DiffKind::Delete => "delete",
        DiffKind::Insert => "insert",
        DiffKind::Replace => "replace",
    };

    rsx! {
        div {
            class: "airflow-code__diff-row airflow-code__diff-row--{kind}",
            role: "row",
            DiffCell { side: "old", line: row.old }
            DiffCell { side: "new", line: row.new }
        }
    }
}

#[component]
fn DiffCell(side: &'static str, line: Option<super::diff::DiffLine>) -> Element {
    rsx! {
        div {
            class: "airflow-code__diff-cell airflow-code__diff-cell--{side}",
            role: "cell",
            match line {
                Some(line) => rsx! {
                    span { class: "airflow-code__number", "aria-hidden": "true", "{line.number}" }
                    span { class: "airflow-code__text",
                        TokenSpans { tokens: line.tokens }
                    }
                },
                None => rsx! {
                    span { class: "airflow-code__number airflow-code__number--empty", "aria-hidden": "true" }
                    span { class: "airflow-code__text" }
                },
            }
        }
    }
}

#[component]
fn TokenSpans(tokens: Vec<CodeToken>) -> Element {
    rsx! {
        for (index, token) in tokens.into_iter().enumerate() {
            span { key: "{index}", class: "{token.class}", "{token.text}" }
        }
    }
}

/// Copies `value` through the browser clipboard when hydrated.
///
/// The value is JSON-encoded before it enters the evaluated script, so source
/// text cannot break out of the string literal.
pub(crate) fn copy_to_clipboard(value: &str) {
    #[cfg(target_arch = "wasm32")]
    {
        let value = serde_json::to_string(value).unwrap_or_else(|_| "\"\"".to_string());
        let _ = dioxus::document::eval(&format!(
            "if (navigator.clipboard) {{ navigator.clipboard.writeText({value}); }}"
        ));
    }
    #[cfg(not(target_arch = "wasm32"))]
    let _ = value;
}

#[component]
fn CopyIcon() -> Element {
    rsx! {
        svg {
            class: "airflow-code__icon",
            view_box: "0 0 24 24",
            fill: "currentColor",
            "aria-hidden": "true",
            path { d: "M16 1H4a2 2 0 0 0-2 2v14h2V3h12V1Zm3 4H8a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h11a2 2 0 0 0 2-2V7a2 2 0 0 0-2-2Zm0 16H8V7h11v14Z" }
        }
    }
}

#[component]
fn WrapIcon() -> Element {
    rsx! {
        svg {
            class: "airflow-code__icon",
            view_box: "0 0 24 24",
            fill: "currentColor",
            "aria-hidden": "true",
            path { d: "M4 19h6v-2H4v2ZM20 5H4v2h16V5Zm-3 6H4v2h13.25c1.1 0 2 .9 2 2s-.9 2-2 2H15v-2l-3 3 3 3v-2h2.25a4 4 0 0 0 0-8Z" }
        }
    }
}
