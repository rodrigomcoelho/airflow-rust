//! The collapsed filter chip.
//!
//! Source: `airflow-core/src/airflow/ui/src/components/FilterBar/FilterPill.tsx`.
//! The chip body is a button and the remove control is its sibling, not a child:
//! nesting buttons is invalid HTML. Boolean pills activate when added and are
//! turned off by clicking the body, so their body click removes the pill.

use dioxus::prelude::*;

use super::icons;
use super::types::FilterConfig;

/// A collapsed pill: icon, label, optional `: value`, and a remove button.
#[component]
pub fn FilterPill(
    config: FilterConfig,
    #[props(default)] display_value: String,
    has_value: bool,
    on_activate: EventHandler<MouseEvent>,
    on_remove: EventHandler<MouseEvent>,
    #[props(default = "Remove Filter".to_string())] remove_label: String,
    /// The match-anywhere indicator (`LuRegex`) shown on an advanced pill.
    #[props(default)]
    advanced: bool,
) -> Element {
    let key = config.key.as_str();
    let remove_aria = format!("Remove {} filter", config.label);
    let icon = icons::icon(config.icon(), Some(16));
    let label = config.label.clone();
    let value = display_value;

    rsx! {
        div {
            class: if has_value {
                "airflow-filter-pill airflow-filter-pill--active"
            } else {
                "airflow-filter-pill"
            },
            button {
                r#type: "button",
                class: "airflow-filter-pill-body",
                "data-testid": "{key}-pill",
                onclick: move |event| on_activate.call(event),
                {icon}
                if advanced {
                    span {
                        class: "airflow-filter-pill-advanced",
                        "aria-label": "match anywhere",
                        {icons::regex(Some(14))}
                    }
                }
                span { class: "airflow-filter-pill-text",
                    "{label}"
                    if !value.is_empty() {
                        strong { ": {value}" }
                    }
                }
            }
            button {
                r#type: "button",
                class: "airflow-filter-pill-remove",
                "aria-label": remove_aria,
                "data-testid": "{key}-pill-remove",
                title: remove_label,
                onclick: move |event| {
                    event.stop_propagation();
                    on_remove.call(event);
                },
                {icons::close(Some(16))}
            }
        }
    }
}
