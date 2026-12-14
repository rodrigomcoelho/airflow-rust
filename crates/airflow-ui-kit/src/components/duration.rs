//! `DurationCell`: rounded duration for scanning, exact duration on hover.

use dioxus::prelude::*;

use crate::datetime::{render_duration, render_exact_duration};

/// A duration in a list column.
///
/// The visible text is rounded (`1h 2m`); the `title` carries the unrounded
/// value (`1h 2m 5.412s`), because the rounded form covers a minute-wide band
/// and cannot separate two similar runs. Missing or invalid values render
/// nothing, matching upstream.
///
/// Source: `airflow-core/src/airflow/ui/src/components/DurationCell.tsx`.
#[component]
pub fn DurationCell(
    #[props(default)] duration: Option<f64>,
    #[props(default = "en".to_string())] locale: String,
    #[props(extends = GlobalAttributes)] attributes: Vec<Attribute>,
) -> Element {
    let Some(rendered) = render_duration(duration, &locale) else {
        return rsx! {};
    };
    rsx! {
        span { title: render_exact_duration(duration, &locale), ..attributes, "{rendered}" }
    }
}
