//! SSR tests for the FND-07 filters: pills for every kind, the add/reset
//! controls, the preset menu and the search bar wiring.

use airflow_ui_api::{QueryKey, QueryParams};
use airflow_ui_kit::{
    FilterBar, FilterBarLabels, FilterConfig, FilterOption, FilterValue, FilterValues,
    PresetFilter, PresetFiltersMenu, PresetLabels, SearchBar,
};
use dioxus::prelude::*;

fn render(element: Element) -> String {
    dioxus_ssr::render_element(element)
}

fn configs() -> Vec<FilterConfig> {
    vec![
        FilterConfig::text(QueryKey::DagId, "Dag ID"),
        FilterConfig::select(
            QueryKey::Favorite,
            "Favorite",
            vec![
                FilterOption::new("Favorite", "true"),
                FilterOption::new("Unfavorite", "false"),
            ],
        ),
        FilterConfig::multi_select(
            QueryKey::Owners,
            "Owners",
            vec![FilterOption::new("alice", "alice")],
        ),
        FilterConfig::tags(QueryKey::Tags, "Tags"),
        FilterConfig::number(QueryKey::TryNumber, "Try Number").with_min(1.0),
        FilterConfig::boolean(QueryKey::NeedsReview, "Needs Review"),
        FilterConfig::date(QueryKey::RunAfterGte, "Run After"),
        FilterConfig::date_range(
            QueryKey::LogicalDateRange,
            "Logical Date",
            QueryKey::LogicalDateGte,
            QueryKey::LogicalDateLte,
        ),
        FilterConfig::run_state(
            QueryKey::RunState,
            "Run State",
            vec![FilterOption::new("Failed", "failed")],
        ),
    ]
}

fn initial_values() -> FilterValues {
    FilterValues::from_entries([
        (QueryKey::DagId, FilterValue::text("canary")),
        (QueryKey::Favorite, FilterValue::text("true")),
        (QueryKey::Owners, FilterValue::list(["alice"])),
        (QueryKey::Tags, FilterValue::list(["team-a", "team-b"])),
        (QueryKey::TryNumber, FilterValue::number(3.0)),
        (QueryKey::NeedsReview, FilterValue::Boolean(true)),
        (
            QueryKey::RunAfterGte,
            FilterValue::text("2026-12-01T09:30:00.000Z"),
        ),
        (
            QueryKey::LogicalDateRange,
            FilterValue::DateRange(airflow_ui_kit::DateRangeValue::new(
                Some("2026-12-01T00:00:00.000Z".into()),
                Some("2026-12-02T00:00:00.000Z".into()),
            )),
        ),
        (
            QueryKey::RunState,
            airflow_ui_kit::RunStateValue::new("failed", airflow_ui_kit::RunStateLookback::Latest)
                .into(),
        ),
    ])
}

#[test]
fn filter_bar_renders_a_pill_for_every_kind() {
    let html = render(rsx! {
        FilterBar {
            configs: configs(),
            initial_values: initial_values(),
            timezone: "UTC".to_string(),
            labels: FilterBarLabels::default(),
        }
    });

    for testid in [
        "dag_id-pill",
        "favorite-pill",
        "owners-pill",
        "tags-pill",
        "try_number-pill",
        "needs_review-pill",
        "run_after_gte-pill",
        "logical_date_range-pill",
        "run_state-pill",
    ] {
        assert!(
            html.contains(&format!(r#"data-testid="{testid}""#)),
            "{testid}: {html}"
        );
    }

    assert!(html.contains("Dag ID"));
    assert!(html.contains(": canary"));
    assert!(html.contains(": alice"));
    assert!(html.contains(": team-a, team-b"));
    assert!(html.contains(": 3"));
    assert!(html.contains(": Failed (Latest run)"));
    assert!(html.contains("Dec 01, 2026 00:00 - Dec 02, 2026 00:00"));
    assert!(
        !html.contains("Needs Review:"),
        "a boolean pill is label-only"
    );
    assert!(html.contains("airflow-filter-pill--active"));
    assert!(html.contains(r#"data-testid="dag_id-pill-remove""#));
    assert!(html.contains("airflow-filter-reset"));
}

#[test]
fn filter_bar_shows_the_add_menu_only_for_unused_configs() {
    let used = render(rsx! {
        FilterBar {
            configs: configs(),
            initial_values: initial_values(),
        }
    });
    assert!(!used.contains(r#"data-testid="add-filter-button""#));
    assert!(used.contains("airflow-filter-reset"));

    let empty = render(rsx! { FilterBar { configs: configs() } });
    assert!(empty.contains(r#"data-testid="add-filter-button""#));
    assert!(empty.contains(r#"data-testid="add-filter-dag_id""#));
    assert!(empty.contains(r#"data-testid="add-filter-run_state""#));
    assert!(!empty.contains("airflow-filter-reset"));
}

#[test]
fn filter_bar_respects_max_visible_filters() {
    let html = render(rsx! {
        FilterBar {
            configs: configs(),
            initial_values: initial_values(),
            max_visible_filters: 2,
        }
    });
    assert!(html.contains(r#"data-testid="dag_id-pill""#));
    assert!(html.contains(r#"data-testid="favorite-pill""#));
    assert!(!html.contains(r#"data-testid="owners-pill""#));
}

#[test]
fn filter_bar_renders_the_preset_slot_only_when_asked() {
    let html = render(rsx! {
        FilterBar {
            configs: configs(),
            preset_filters: rsx! {
                PresetFiltersMenu {
                    presets: vec![PresetFilter::new("Mine", "dag_id=canary")],
                    current: QueryParams::parse("dag_id=canary"),
                }
            },
        }
    });
    assert!(html.contains(r#"data-testid="preset-filters-button""#));

    let hidden = render(rsx! {
        FilterBar {
            configs: configs(),
            show_preset_filters: false,
            preset_filters: rsx! { PresetFiltersMenu {} },
        }
    });
    assert!(!hidden.contains(r#"data-testid="preset-filters-button""#));
}

#[test]
fn preset_menu_renders_saved_presets_pins_and_save_state() {
    let html = render(rsx! {
        PresetFiltersMenu {
            presets: vec![
                PresetFilter::new("Mine", "dag_id=canary"),
                PresetFilter::new("Other", "tags=a"),
            ],
            default_preset: Some("Mine".to_string()),
            current: QueryParams::parse("dag_id=canary"),
            labels: PresetLabels::default(),
        }
    });
    assert!(html.contains(r#"data-testid="preset-filters-button""#));
    assert!(html.contains(r#"data-testid="preset-filter-name""#));
    assert!(html.contains(r#"data-testid="preset-filter-save""#));
    assert!(html.contains("Mine"));
    assert!(html.contains("Other"));
    assert!(
        html.contains(r#"aria-pressed="true""#),
        "default preset is pinned"
    );
    assert!(html.contains("Delete preset filter"));
    assert!(
        html.contains("Already saved as Mine"),
        "the duplicate hint replaces the save action"
    );
    assert!(!html.contains("No preset filters"));

    let empty = render(rsx! {
        PresetFiltersMenu { current: QueryParams::new(), labels: PresetLabels::default() }
    });
    assert!(empty.contains("No preset filters"));
    assert!(empty.contains("Apply a filter first"));
    assert!(empty.contains("disabled"));
}

#[test]
fn search_bar_ssr_carries_the_advanced_state() {
    let html = render(rsx! {
        SearchBar {
            default_value: "canary".to_string(),
            placeholder: "Search Dags".to_string(),
            hotkey: Some("Ctrl+K".to_string()),
            advanced_search: Some(true),
        }
    });
    assert!(html.contains(r#"data-testid="search-dags""#));
    assert!(html.contains(r#"placeholder="Search Dags (Ctrl+K)""#));
    assert!(html.contains(r#"data-testid="clear-search""#));
    assert!(html.contains(r#"data-testid="advanced-search-toggle""#));
    assert!(html.contains(r#"aria-pressed="true""#));
}

#[test]
fn labels_default_to_the_upstream_english_strings() {
    let labels = FilterBarLabels::default();
    assert_eq!(labels.add_filter, "Add Filter");
    assert_eq!(labels.reset, "Reset");
    assert_eq!(labels.remove_filter, "Remove Filter");
    assert_eq!(PresetLabels::default().title, "Preset Filters");
}

#[test]
fn stylesheet_contains_the_filter_recipes() {
    let css = airflow_ui_kit::stylesheet(&Default::default());
    assert!(css.contains(".airflow-filter-bar"));
    assert!(css.contains(".airflow-filter-pill--active"));
    assert!(css.contains(".airflow-filter-calendar-grid"));
    assert!(css.contains(".airflow-search-bar"));
    assert!(css.contains(".airflow-filter-preset-menu"));
}
