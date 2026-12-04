//! `Time`: timezone-aware timestamp rendering.

use dioxus::prelude::*;

use crate::datetime::{DEFAULT_DATETIME_FORMAT, format_datetime};

/// Renders a timestamp in the selected IANA timezone.
///
/// Mirrors `Time.tsx`: a `<time>` with `data-testid="time-display"`, `dir="ltr"`,
/// the original timestamp in `datetime`, and a UTC tooltip when the selected
/// zone is not UTC. Missing or unparseable values render nothing.
///
/// The shell passes the timezone selected in the UI; `UTC` is the safe default
/// until the timezone context (FND-05) exists.
///
/// Source: `airflow-core/src/airflow/ui/src/components/Time.tsx`.
#[component]
pub fn Time(
    #[props(default)] datetime: Option<String>,
    #[props(default = "UTC".to_string())] timezone: String,
    #[props(default = DEFAULT_DATETIME_FORMAT.to_string())] format: String,
    #[props(default = true)] show_tooltip: bool,
    #[props(extends = GlobalAttributes)] attributes: Vec<Attribute>,
) -> Element {
    let Some(value) = datetime else {
        return rsx! {};
    };
    let Some((text, title)) = format_datetime(&value, &timezone, &format) else {
        return rsx! {};
    };
    let title = title.filter(|_| show_tooltip);
    rsx! {
        span { dir: "ltr", ..attributes,
            time {
                "data-testid": "time-display",
                datetime: value,
                title,
                "{text}"
            }
        }
    }
}
