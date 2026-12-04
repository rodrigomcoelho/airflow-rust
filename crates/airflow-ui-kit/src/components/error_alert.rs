//! `ErrorAlert`: the API error block shown above failed lists and forms.

use dioxus::prelude::*;

use crate::icons_gen::chakra_warning;

/// The error shape `ErrorAlert` needs.
///
/// Upstream consumes the generated `ApiError` plus the response body's
/// `detail`. The UI API crate will convert its error into this shape; the
/// library keeps a local stand-in so FND-08 does not depend on FND-01.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApiError {
    /// HTTP status code.
    pub status: u16,
    /// Human-readable error message.
    pub message: String,
    /// Flattened `body.detail` (already joined for validation arrays/objects).
    pub detail: Option<String>,
}

/// A subtle red alert with the status, message and optional detail.
///
/// Mirrors `ErrorAlert.tsx`: `Alert status="error"`, a status icon, the
/// `{status} {message}` line, and the detail only when it differs from the
/// message. The detail preserves whitespace and breaks long tokens.
///
/// Source: `airflow-core/src/airflow/ui/src/components/ErrorAlert.tsx`.
#[component]
pub fn ErrorAlert(#[props(default)] error: Option<ApiError>) -> Element {
    let Some(error) = error else {
        return rsx! {};
    };
    let detail = error
        .detail
        .filter(|detail| detail != &error.message)
        .map(|detail| rsx! { div { class: "airflow-alert-detail", "{detail}" } });
    rsx! {
        div {
            "data-testid": "error-alert",
            class: "airflow-alert airflow-alert--error",
            role: "alert",
            span { class: "airflow-alert-indicator", {chakra_warning(None)} }
            div { class: "airflow-alert-content",
                "{error.status} {error.message}"
                {detail}
            }
        }
    }
}
