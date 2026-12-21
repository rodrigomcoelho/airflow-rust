//! Filter editors. `Auto` dispatches on the config's type; the two bespoke
//! editors from upstream are the creatable multiselect (tags) and Run state.

mod date;
mod date_range;
mod multiselect;
mod number;
mod run_state;
mod select;
mod text;

pub use date::DateEditor;
pub use date_range::DateRangeEditor;
pub use multiselect::MultiSelectEditor;
pub use number::NumberEditor;
pub use run_state::RunStateEditor;
pub use select::SelectEditor;
pub use text::TextEditor;

use dioxus::prelude::*;

use crate::filters::labels::FilterBarLabels;
use crate::filters::types::{FilterConfig, FilterEditor as EditorKind, FilterType, FilterValue};
use crate::filters::url::MatchMode;

/// One entry rendered by the bar: the live config and the pill's value.
#[derive(Clone, Debug, PartialEq)]
pub struct FilterEntry {
    pub config: FilterConfig,
    pub value: FilterValue,
}

/// Dispatch props, collapsing the per-kind callbacks into one enum-shaped set.
#[component]
pub fn EditorDispatch(
    entry: FilterEntry,
    #[props(default = "UTC".to_string())] timezone: String,
    #[props(default)] advanced_search: bool,
    #[props(default)] match_mode: MatchMode,
    #[props(default)] labels: FilterBarLabels,
    #[props(default = "Remove Filter".to_string())] remove_label: String,
    on_change: EventHandler<FilterValue>,
    on_remove: EventHandler<()>,
    #[props(default)] on_advanced_search_change: Option<
        EventHandler<(airflow_ui_api::QueryKey, bool)>,
    >,
    #[props(default)] on_match_mode_change: Option<
        EventHandler<(airflow_ui_api::QueryKey, MatchMode)>,
    >,
    #[props(default)] on_option_search: Option<EventHandler<(airflow_ui_api::QueryKey, String)>>,
) -> Element {
    let config = entry.config;
    let value = entry.value;
    let kind = config.editor;

    match (kind, config.filter_type) {
        (EditorKind::RunState, _) => rsx! {
            RunStateEditor {
                config,
                value,
                on_change: move |next: Option<crate::filters::run_state::RunStateValue>| {
                    if let Some(next) = next {
                        on_change.call(next.into());
                    }
                },
                on_remove,
                remove_label,
            }
        },
        (EditorKind::Tags, _) | (EditorKind::Auto, FilterType::MultiSelect) => rsx! {
            MultiSelectEditor {
                config,
                value,
                on_change: move |next: Option<Vec<String>>| {
                    on_change.call(match next {
                        Some(values) => FilterValue::MultiSelect(values),
                        None => FilterValue::Text(String::new()),
                    });
                },
                on_remove,
                match_mode,
                on_match_mode_change,
                advanced_search,
                on_toggle_advanced: on_advanced_search_change,
                on_option_search,
                labels,
                remove_label,
            }
        },
        (EditorKind::Auto, FilterType::Text) => rsx! {
            TextEditor {
                config,
                value,
                on_change: move |next: Option<String>| {
                    on_change.call(next.map_or_else(
                        || FilterValue::Text(String::new()),
                        FilterValue::Text,
                    ));
                },
                on_remove,
                advanced_search,
                on_toggle_advanced: on_advanced_search_change,
                remove_label,
            }
        },
        (EditorKind::Auto, FilterType::Number) => rsx! {
            NumberEditor {
                config,
                value,
                on_change: move |next: Option<f64>| {
                    on_change.call(next.map_or_else(
                        || FilterValue::Text(String::new()),
                        FilterValue::Number,
                    ));
                },
                on_remove,
                remove_label,
            }
        },
        (EditorKind::Auto, FilterType::Select) => rsx! {
            SelectEditor {
                config,
                value,
                on_change: move |next: Option<String>| {
                    on_change.call(next.map_or_else(
                        || FilterValue::Text(String::new()),
                        FilterValue::Text,
                    ));
                },
                on_remove,
                remove_label,
            }
        },
        (EditorKind::Auto, FilterType::Date) => rsx! {
            DateEditor {
                config,
                value,
                timezone,
                on_change: move |next: Option<String>| {
                    on_change.call(next.map_or_else(
                        || FilterValue::Text(String::new()),
                        FilterValue::Text,
                    ));
                },
                on_remove,
                remove_label,
            }
        },
        (EditorKind::Auto, FilterType::DateRange) => rsx! {
            DateRangeEditor {
                config,
                value,
                timezone,
                on_change: move |next: Option<crate::filters::types::DateRangeValue>| {
                    on_change.call(next.map_or_else(
                        || FilterValue::DateRange(Default::default()),
                        FilterValue::DateRange,
                    ));
                },
                on_remove,
                labels,
                remove_label,
            }
        },
        (EditorKind::Auto, FilterType::Boolean) => rsx! {
            BooleanPill { config, on_remove, remove_label }
        },
    }
}

#[component]
fn BooleanPill(
    config: FilterConfig,
    on_remove: EventHandler<()>,
    #[props(default = "Remove Filter".to_string())] remove_label: String,
) -> Element {
    rsx! {
        crate::filters::pill::FilterPill {
            config,
            has_value: true,
            on_activate: move |_| on_remove.call(()),
            on_remove: move |_| on_remove.call(()),
            remove_label,
        }
    }
}
