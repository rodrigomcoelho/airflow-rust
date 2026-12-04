//! `TruncatedText`: two-line clamped text with the full value in `title`.

use dioxus::prelude::*;

/// Clamps text to two lines and exposes the full value as the native tooltip.
///
/// Mirrors `TruncatedText.tsx`: `-webkit-box`, `-webkit-line-clamp: 2`,
/// `min-width: 200px`, `word-break: break-word`, and
/// `data-testid="truncated-text"`.
///
/// Source: `airflow-core/src/airflow/ui/src/components/TruncatedText.tsx`.
#[component]
pub fn TruncatedText(
    text: String,
    #[props(extends = GlobalAttributes)] attributes: Vec<Attribute>,
) -> Element {
    rsx! {
        p {
            "data-testid": "truncated-text",
            class: "airflow-truncated-text",
            title: text.clone(),
            ..attributes,
            "{text}"
        }
    }
}
