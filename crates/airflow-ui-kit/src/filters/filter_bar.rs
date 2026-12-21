//! The filter bar: add menu, pills, reset and the preset-filters slot.
//!
//! Source: `airflow-core/src/airflow/ui/src/components/FilterBar/FilterBar.tsx`.
//! Behavior kept from upstream:
//!
//! - initial values that are valid for their config become pills in config
//!   order; invalid ones (an empty array, `paused=false` on a boolean) do not;
//! - picking a filter seeds the upstream default and opens its editor when it
//!   has no value yet;
//! - only valid values are reported, so an emptied pill never writes a param;
//! - external URL changes update existing pills, add newly present ones and
//!   drop pills whose value disappeared, while a pill that is still being
//!   filled in (no value yet) is left alone.
//!
//! The 100 ms debounce around `onFiltersChange` lives in the page: the callback
//! fires immediately with the same payload.

use dioxus::prelude::*;

use airflow_ui_api::QueryKey;

use super::editors::{EditorDispatch, FilterEntry};
use super::labels::FilterBarLabels;
use super::types::{
    FilterConfig, FilterValue, FilterValues, default_filter_value, is_valid_filter_value,
};
use super::url::MatchMode;

/// Initial state from a page's URL: valid values in config order.
pub fn initial_entries(
    configs: &[FilterConfig],
    initial_values: &FilterValues,
) -> Vec<FilterEntry> {
    let mut entries = Vec::new();
    for config in configs {
        let Some(value) = initial_values.get(config.key) else {
            continue;
        };
        if is_valid_filter_value(config, value) {
            entries.push(FilterEntry {
                config: config.clone(),
                value: value.clone(),
            });
        }
    }
    entries
}

/// `FilterBar`'s external-sync effect. Existing pills keep their place; values
/// change to the URL's, invalid pills are dropped, and missing valid pills are
/// appended. A pill with no value is retained: it is being edited.
pub fn sync_filter_entries(
    current: Vec<FilterEntry>,
    configs: &[FilterConfig],
    initial_values: &FilterValues,
) -> Vec<FilterEntry> {
    let mut synchronized = Vec::with_capacity(current.len());
    for mut entry in current {
        let config = configs
            .iter()
            .find(|config| config.key == entry.config.key)
            .unwrap_or(&entry.config);
        let pill_had_value = is_valid_filter_value(config, &entry.value);
        let url_value = initial_values.get(config.key);
        let url_has_value = url_value.is_some_and(|value| is_valid_filter_value(config, value));

        if pill_had_value && !url_has_value {
            continue;
        }
        if let Some(url_value) = url_value.filter(|value| is_valid_filter_value(config, value))
            && &entry.value != url_value
        {
            entry.value = url_value.clone();
        }
        entry.config = config.clone();
        synchronized.push(entry);
    }

    let existing: Vec<QueryKey> = synchronized.iter().map(|entry| entry.config.key).collect();
    for entry in initial_entries(configs, initial_values) {
        if !existing.contains(&entry.config.key) {
            synchronized.push(entry);
        }
    }
    synchronized
}

/// The payload of a bar: valid entries only, in render order.
pub fn payload_from_entries(entries: &[FilterEntry]) -> FilterValues {
    entries
        .iter()
        .filter(|entry| is_valid_filter_value(&entry.config, &entry.value))
        .map(|entry| (entry.config.key, entry.value.clone()))
        .collect()
}

fn emit(entries: &[FilterEntry], handler: Option<EventHandler<FilterValues>>) {
    if let Some(handler) = handler {
        handler.call(payload_from_entries(entries));
    }
}

/// The upstream FilterBar.
#[component]
pub fn FilterBar(
    configs: Vec<FilterConfig>,
    #[props(default)] initial_values: FilterValues,
    #[props(default = 10)] max_visible_filters: usize,
    #[props(default = true)] show_preset_filters: bool,
    #[props(default)] on_filters_change: Option<EventHandler<FilterValues>>,
    /// Shows Reset while a filter kept outside the bar (e.g. the Dag list's folder) is active.
    #[props(default)]
    has_external_filters: bool,
    /// Replaces the bar's empty-values emit on Reset so external filters clear in the same update.
    #[props(default)]
    on_reset: Option<EventHandler<()>>,
    /// Notifies a page that an editor opened or its search text changed (async tag options).
    #[props(default)]
    on_option_search: Option<EventHandler<(QueryKey, String)>>,
    /// Explicit `advanced_search` state per searchbar key. Keys absent here use
    /// `default_advanced_search`.
    #[props(default)]
    advanced_search: Vec<(QueryKey, bool)>,
    #[props(default)] default_advanced_search: bool,
    #[props(default)] on_advanced_search_change: Option<EventHandler<(QueryKey, bool)>>,
    /// Match modes for multiselect match-mode keys; absent means `any`.
    #[props(default)]
    match_modes: Vec<(QueryKey, MatchMode)>,
    #[props(default)] on_match_mode_change: Option<EventHandler<(QueryKey, MatchMode)>>,
    #[props(default = "UTC".to_string())] timezone: String,
    #[props(default)] labels: FilterBarLabels,
    /// The page's `PresetFiltersMenu`. Rendered after Reset when
    /// `show_preset_filters` is true.
    #[props(default)]
    preset_filters: Option<Element>,
) -> Element {
    let mut filters = use_signal(|| initial_entries(&configs, &initial_values));
    let mut menu_open = use_signal(|| false);

    use_effect(use_reactive(
        (&initial_values, &configs),
        move |(initial_values, configs)| {
            let next = sync_filter_entries(filters.peek().clone(), &configs, &initial_values);
            if next != *filters.peek() {
                filters.set(next);
            }
        },
    ));

    let current = filters();
    let available: Vec<FilterConfig> = configs
        .iter()
        .filter(|config| !current.iter().any(|entry| entry.config.key == config.key))
        .cloned()
        .collect();
    let visible: Vec<FilterEntry> = current
        .iter()
        .take(max_visible_filters)
        .map(|entry| {
            let config = configs
                .iter()
                .find(|config| config.key == entry.config.key)
                .cloned()
                .unwrap_or_else(|| entry.config.clone());
            FilterEntry {
                config,
                value: entry.value.clone(),
            }
        })
        .collect();

    let advanced_for = |key: QueryKey| {
        advanced_search
            .iter()
            .find(|(candidate, _)| *candidate == key)
            .map(|(_, enabled)| *enabled)
            .unwrap_or(default_advanced_search)
    };
    let match_for = |key: Option<QueryKey>| {
        key.and_then(|key| {
            match_modes
                .iter()
                .find(|(candidate, _)| *candidate == key)
                .map(|(_, mode)| *mode)
        })
        .unwrap_or_default()
    };

    let mut add_filter = move |config: FilterConfig| {
        let mut next = filters();
        if !next.iter().any(|entry| entry.config.key == config.key) {
            next.push(FilterEntry {
                value: default_filter_value(&config),
                config,
            });
            filters.set(next.clone());
            emit(&next, on_filters_change);
        }
    };
    let mut update_entry = move |key: QueryKey, value: FilterValue| {
        let mut next = filters();
        if let Some(entry) = next.iter_mut().find(|entry| entry.config.key == key) {
            entry.value = value;
        }
        filters.set(next.clone());
        emit(&next, on_filters_change);
    };
    let mut remove_entry = move |key: QueryKey| {
        let mut next = filters();
        next.retain(|entry| entry.config.key != key);
        filters.set(next.clone());
        emit(&next, on_filters_change);
    };
    let reset = move |_| {
        filters.set(Vec::new());
        if let Some(handler) = on_reset {
            handler.call(());
        } else if let Some(handler) = on_filters_change {
            handler.call(FilterValues::new());
        }
    };

    rsx! {
        div { class: "airflow-filter-bar",
            if !available.is_empty() {
                details {
                    class: "airflow-filter-add",
                    open: menu_open(),
                    summary {
                        "data-testid": "add-filter-button",
                        onclick: move |event| {
                            event.prevent_default();
                            menu_open.set(!menu_open());
                        },
                        {super::icons::icon(super::types::FilterIcon::Filter, Some(16))}
                        "{labels.add_filter}"
                    }
                    if menu_open() {
                    div { class: "airflow-filter-menu", role: "menu",
                        for config in available {
                            {
                                let config_for_click = config.clone();
                                let label = config.label.clone();
                                let key = config.key.as_str().to_string();
                                let icon = super::icons::icon(config.icon(), Some(16));
                                rsx! {
                                    button {
                                        r#type: "button",
                                        class: "airflow-filter-menu-item",
                                        role: "menuitem",
                                        "data-testid": "add-filter-{key}",
                                        onclick: move |_| {
                                            menu_open.set(false);
                                            add_filter(config_for_click.clone());
                                        },
                                        {icon}
                                        "{label}"
                                    }
                                }
                            }
                        }
                    }
                    }
                }
            }

            for entry in visible {
                {
                    let key = entry.config.key;
                    let entry_match_key = entry.config.match_mode_key;
                    rsx! {
                        EditorDispatch {
                            entry: entry.clone(),
                            timezone: timezone.clone(),
                            advanced_search: advanced_for(key),
                            match_mode: match_for(entry_match_key),
                            labels: labels.clone(),
                            remove_label: labels.remove_filter.clone(),
                            on_change: move |value| update_entry(key, value),
                            on_remove: move |_| remove_entry(key),
                            on_advanced_search_change,
                            on_match_mode_change,
                            on_option_search,
                        }
                    }
                }
            }

            if !current.is_empty() || has_external_filters {
                button {
                    r#type: "button",
                    class: "airflow-filter-reset",
                    onclick: reset,
                    {super::icons::close(Some(16))}
                    "{labels.reset}"
                }
            }

            if show_preset_filters {
                if let Some(preset_filters) = preset_filters {
                    {preset_filters}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filters::types::{DateRangeValue, FilterOption};

    fn configs() -> Vec<FilterConfig> {
        vec![
            FilterConfig::text(QueryKey::DagId, "Dag ID"),
            FilterConfig::multi_select(QueryKey::Owners, "Owners", vec![]),
            FilterConfig::boolean(QueryKey::NeedsReview, "Needs Review"),
            FilterConfig::date_range(
                QueryKey::LogicalDateRange,
                "Logical Date",
                QueryKey::LogicalDateGte,
                QueryKey::LogicalDateLte,
            ),
            FilterConfig::select(
                QueryKey::Favorite,
                "Favorite",
                vec![FilterOption::new("Favorite", "true")],
            ),
        ]
    }

    fn entry(config: &FilterConfig, value: FilterValue) -> FilterEntry {
        FilterEntry {
            config: config.clone(),
            value,
        }
    }

    #[test]
    fn initial_entries_keep_config_order_and_drop_invalid_values() {
        let configs = configs();
        let values = FilterValues::from_entries([
            (QueryKey::NeedsReview, FilterValue::Boolean(false)),
            (QueryKey::Owners, FilterValue::list(Vec::<String>::new())),
            (QueryKey::DagId, FilterValue::text("canary")),
            (
                QueryKey::LogicalDateRange,
                FilterValue::DateRange(DateRangeValue::default()),
            ),
        ]);
        let entries = initial_entries(&configs, &values);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].config.key, QueryKey::DagId);
        assert_eq!(entries[0].value, FilterValue::text("canary"));
    }

    #[test]
    fn sync_updates_existing_values_and_adds_missing_ones() {
        let configs = configs();
        let current = vec![entry(&configs[0], FilterValue::text("old"))];
        let initial = FilterValues::from_entries([
            (QueryKey::DagId, FilterValue::text("new")),
            (QueryKey::Favorite, FilterValue::text("true")),
        ]);
        let synced = sync_filter_entries(current, &configs, &initial);
        assert_eq!(synced.len(), 2);
        assert_eq!(synced[0].value, FilterValue::text("new"));
        assert_eq!(synced[1].config.key, QueryKey::Favorite);
    }

    #[test]
    fn sync_drops_a_settled_pill_when_the_url_drops_it() {
        let configs = configs();
        let current = vec![entry(&configs[0], FilterValue::text("old"))];
        let synced = sync_filter_entries(current, &configs, &FilterValues::new());
        assert!(synced.is_empty());
    }

    #[test]
    fn sync_keeps_an_empty_pill_that_is_being_edited() {
        let configs = configs();
        let current = vec![entry(&configs[0], FilterValue::text(""))];
        let synced = sync_filter_entries(current, &configs, &FilterValues::new());
        assert_eq!(synced.len(), 1);
    }

    fn render(element: Element) -> String {
        dioxus_ssr::render_element(element)
    }

    #[component]
    fn EditorHarness(entry: FilterEntry, #[props(default)] advanced: bool) -> Element {
        rsx! {
            EditorDispatch {
                entry,
                advanced_search: advanced,
                on_change: move |_| {},
                on_remove: move |_| {},
            }
        }
    }

    #[component]
    fn BarHarness(has_external_filters: bool) -> Element {
        rsx! {
            FilterBar {
                configs: configs(),
                has_external_filters,
                on_filters_change: move |_| {},
            }
        }
    }

    fn render_editor(config: FilterConfig, value: FilterValue) -> String {
        render(rsx! { EditorHarness { entry: FilterEntry { config, value } } })
    }

    #[test]
    fn empty_text_editor_exposes_the_stable_input_and_advanced_toggle() {
        let html = render_editor(
            FilterConfig::advanced_text(QueryKey::DagId, "Dag ID"),
            FilterValue::text(""),
        );
        assert!(html.contains(r#"data-testid="filter-pill-input""#));
        assert!(html.contains(r#"data-testid="advanced-search-toggle""#));
        assert!(html.contains(r#"aria-pressed="false""#));
        assert!(html.contains("airflow-filter-editor--text"));
    }

    #[test]
    fn empty_select_editor_opens_on_its_options() {
        let config = FilterConfig::select(
            QueryKey::Favorite,
            "Favorite",
            vec![FilterOption::new("Favorite", "true")],
        );
        let html = render_editor(config, FilterValue::text(""));
        assert!(html.contains(r#"data-testid="favorite-filter""#));
        assert!(html.contains(r#"data-testid="favorite-filter-true""#));
        assert!(html.contains("airflow-filter-editor--select"));
    }

    #[test]
    fn empty_multiselect_and_tags_editors_render_checkboxes() {
        let owners = render_editor(
            FilterConfig::multi_select(
                QueryKey::Owners,
                "Owners",
                vec![FilterOption::new("alice", "alice")],
            ),
            FilterValue::MultiSelect(Vec::new()),
        );
        assert!(owners.contains("airflow-filter-editor--multiselect"));
        assert!(owners.contains(r#"type="checkbox""#));
        assert!(owners.contains(r#"data-testid="owners-filter-alice""#));

        // Tags are creatable and get their options from the page; with none yet
        // the editor shows the upstream no-tags message but stays usable.
        let tags = render_editor(
            FilterConfig::tags(QueryKey::Tags, "Tags"),
            FilterValue::MultiSelect(Vec::new()),
        );
        assert!(tags.contains("airflow-filter-editor--multiselect"));
        assert!(tags.contains("No tags found"));
    }

    #[test]
    fn tags_editor_exposes_match_anywhere_and_the_pill_indicates_it() {
        let config = FilterConfig::tags(QueryKey::Tags, "Tags");
        let expanded = render(rsx! {
            EditorHarness {
                entry: FilterEntry { config: config.clone(), value: FilterValue::MultiSelect(Vec::new()) },
                advanced: true,
            }
        });
        assert!(
            expanded.contains(r#"data-testid="advanced-search-toggle""#),
            "{expanded}"
        );
        assert!(expanded.contains(r#"aria-pressed="true""#), "{expanded}");

        let collapsed = render(rsx! {
            EditorHarness {
                entry: FilterEntry {
                    config,
                    value: FilterValue::MultiSelect(vec!["weekly".to_string()]),
                },
                advanced: true,
            }
        });
        assert!(
            collapsed.contains("airflow-filter-pill-advanced"),
            "{collapsed}"
        );
        assert!(
            collapsed.contains(r#"aria-label="match anywhere""#),
            "{collapsed}"
        );
    }

    #[test]
    fn reset_is_shown_for_an_external_filter() {
        let with_external = render(rsx! { BarHarness { has_external_filters: true } });
        assert!(
            with_external.contains("airflow-filter-reset"),
            "{with_external}"
        );
        let without = render(rsx! { BarHarness { has_external_filters: false } });
        assert!(!without.contains("airflow-filter-reset"), "{without}");
    }

    #[test]
    fn empty_number_and_date_editors_render_their_inputs() {
        let number = render_editor(
            FilterConfig::number(QueryKey::TryNumber, "Try Number"),
            FilterValue::text(""),
        );
        assert!(number.contains(r#"data-testid="filter-number-input""#));
        assert!(number.contains(r#"type="number""#));

        let date = render_editor(
            FilterConfig::date(QueryKey::RunAfterGte, "Run After"),
            FilterValue::text(""),
        );
        assert!(date.contains("airflow-filter-editor--date"));
        assert!(date.contains(r#"aria-label="Date""#));
        assert!(date.contains(r#"aria-label="Time""#));
    }

    #[test]
    fn empty_date_range_editor_renders_the_calendar() {
        let html = render_editor(
            FilterConfig::date_range(
                QueryKey::LogicalDateRange,
                "Logical Date",
                QueryKey::LogicalDateGte,
                QueryKey::LogicalDateLte,
            ),
            FilterValue::DateRange(DateRangeValue::default()),
        );
        assert!(html.contains("airflow-filter-popover"));
        assert!(html.contains("airflow-filter-calendar-grid"));
        assert!(html.contains("airflow-filter-calendar-day"));
        assert!(html.contains("UTC"));
        assert_eq!(html.matches("airflow-filter-calendar-weekday").count(), 7);
    }

    #[test]
    fn empty_run_state_editor_renders_state_and_lookback_selects() {
        let config = FilterConfig::run_state(
            QueryKey::RunState,
            "Run State",
            vec![FilterOption::new("Failed", "failed")],
        );
        let html = render_editor(config, FilterValue::Composite(Default::default()));
        assert!(html.contains(r#"data-testid="run_state-filter""#));
        assert!(html.contains(r#"data-testid="run_state-filter-failed""#));
        assert!(html.contains(r#"data-testid="run_state-lookback""#));
        assert!(html.contains(r#"data-testid="run_state-lookback-latest""#));
        assert!(html.contains(r#"data-testid="run_state-lookback-720""#));
    }

    #[test]
    fn payload_contains_only_valid_entries() {
        let configs = configs();
        let entries = vec![
            entry(&configs[0], FilterValue::text("canary")),
            entry(&configs[1], FilterValue::MultiSelect(Vec::new())),
            entry(&configs[2], FilterValue::Boolean(true)),
        ];
        let payload = payload_from_entries(&entries);
        assert_eq!(payload.len(), 2);
        assert_eq!(
            payload.get(QueryKey::DagId),
            Some(&FilterValue::text("canary"))
        );
        assert_eq!(
            payload.get(QueryKey::NeedsReview),
            Some(&FilterValue::Boolean(true))
        );
        assert!(!payload.contains_key(QueryKey::Owners));
    }
}
