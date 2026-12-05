//! Single-select pill editor.
//!
//! Source: `airflow-core/src/airflow/ui/src/components/FilterBar/filters/SelectFilter.tsx`.
//! The editor is a native select inside the pill chrome. Choosing an option
//! commits and collapses; Escape collapses without changing the value.

use dioxus::prelude::*;

use crate::filters::pill::FilterPill;
use crate::filters::types::{FilterConfig, FilterValue};

#[component]
pub fn SelectEditor(
    config: FilterConfig,
    #[props(default)] value: FilterValue,
    on_change: EventHandler<Option<String>>,
    on_remove: EventHandler<()>,
    #[props(default = "Remove Filter".to_string())] remove_label: String,
) -> Element {
    let selected = value.as_text().unwrap_or_default().to_string();
    let has_value = !selected.is_empty();
    let mut editing = use_signal(|| !has_value);
    let label = config.label.clone();
    let placeholder = config.placeholder.clone().unwrap_or_default();
    let options = config.options.clone();
    let display = options
        .iter()
        .find(|option| option.value == selected)
        .map(|option| option.label.clone())
        .unwrap_or_else(|| selected.clone());
    let key = config.key.as_str().to_string();

    if !editing() {
        return rsx! {
            FilterPill {
                config,
                display_value: display,
                has_value,
                on_activate: move |_| editing.set(true),
                on_remove: move |_| on_remove.call(()),
                remove_label,
            }
        };
    }

    let selected_for_close = selected.clone();
    let close_on_key = move |event: KeyboardEvent| {
        if event.key() == Key::Escape {
            if selected_for_close.is_empty() {
                on_remove.call(());
            } else {
                editing.set(false);
            }
        }
    };

    rsx! {
        div {
            class: "airflow-filter-editor airflow-filter-editor--select",
            onkeydown: close_on_key,
            span { class: "airflow-filter-editor-label", "{label}:" }
            select {
                "data-testid": "{key}-filter",
                "aria-label": "{label}",
                value: "{selected}",
                autofocus: true,
                onchange: move |event| {
                    let next = event.value();
                    if next.is_empty() {
                        on_change.call(None);
                    } else {
                        on_change.call(Some(next));
                    }
                    editing.set(false);
                },
                option { value: "", disabled: true, selected: !has_value, "{placeholder}" }
                for option in options {
                    option {
                        value: "{option.value}",
                        selected: option.value == selected,
                        "data-testid": "{key}-filter-{option.value}",
                        "{option.label}"
                    }
                }
            }
        }
    }
}
