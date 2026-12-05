//! FND-07: filter bar, search bar, advanced search, presets and URL sync.
//!
//! Ported from the Airflow 3.4.0 React UI:
//! `src/components/FilterBar/**`, `src/components/SearchBar.tsx`,
//! `src/components/AdvancedSearchToggle.tsx`,
//! `src/components/PresetFiltersMenu.tsx`, `src/hooks/useAdvancedSearch.ts`,
//! `src/hooks/useMatchMode.ts`, `src/hooks/useDateRangeFilter.ts` and
//! `src/utils/useFiltersHandler.ts`.
//!
//! The components render with the kit's token/recipe layer; URL reads and
//! writes are pure functions over [`airflow_ui_api::QueryParams`] so pages and
//! SSR tests use the same contract.
//!
//! Stand-ins for sibling units, named so they can be replaced without touching
//! call sites:
//! - FND-03 i18n: labels come from [`FilterConfig`] and [`FilterBarLabels`];
//!   the defaults are the upstream English strings.
//! - FND-04 data: the tags editor renders the options the page passes; the
//!   paginated tag query stays page-owned.
//! - FND-06 table: [`url::apply_filter_values`] deletes `offset`/`cursor` like
//!   `useFiltersHandler`; the sort storage is table-owned.

pub mod advanced;
pub mod date_range;
mod editors;
pub mod filter_bar;
pub mod icons;
pub mod labels;
pub mod pill;
pub mod preset_menu;
pub mod presets;
pub mod run_state;
pub mod search_bar;
pub mod types;
pub mod url;

/// Plain-CSS recipes for the filter and search components.
pub const FILTERS_CSS: &str = include_str!("filters.css");

pub use advanced::{AdvancedSearchToggle, AdvancedSearchVariant};
pub use date_range::{
    DATE_INPUT_FORMAT, DateRangeValidation, DateSelection, RangeInputs, TIME_INPUT_FORMAT,
    ValidationField, calendar_days, combine_date_and_time, commit_range_inputs,
    format_range_display, range_inputs, same_minute, validate_date_input, validate_range_inputs,
    validate_time_input,
};
pub use editors::FilterEntry;
pub use filter_bar::{FilterBar, initial_entries, payload_from_entries, sync_filter_entries};
pub use labels::{FilterBarLabels, PresetLabels};
pub use pill::FilterPill;
pub use preset_menu::PresetFiltersMenu;
pub use presets::{
    PresetFilter, PresetSave, default_preset_on_landing, delete_preset, duplicate_preset,
    has_preset_to_save, load_default_preset, load_presets, normalize_search, preset_search,
    save_preset, store_default_preset, store_presets, toggle_default,
};
pub use run_state::{
    RunStateLookback, RunStateValue, run_state_from_search_params, run_state_to_search_params,
};
pub use search_bar::SearchBar;
pub use types::{
    CompositeValue, DateRangeValue, FilterConfig, FilterEditor, FilterIcon, FilterOption,
    FilterType, FilterValue, FilterValues, SearchParamsReader, SearchParamsWriter,
    default_filter_value, is_valid_filter_value,
};
pub use url::{
    MatchMode, advanced_search_argument, advanced_search_enabled, advanced_search_entries,
    apply_filter_values, filter_payload, format_number, match_mode, read_filter_values,
    set_advanced_search, set_match_mode,
};
