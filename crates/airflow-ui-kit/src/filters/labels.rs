//! Fixed strings the filter components render.
//!
//! Labels that name a filter or an option arrive on [`FilterConfig`], already
//! translated by the page. These are the controls around them; the defaults are
//! the upstream English strings, and the app shell passes the FND-03 i18n
//! values through the same fields.

/// FilterBar and editor labels.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FilterBarLabels {
    pub add_filter: String,
    pub reset: String,
    pub remove_filter: String,
    pub match_any: String,
    pub match_all: String,
    pub select_date_range: String,
    pub from: String,
    pub to: String,
    pub date: String,
    pub time: String,
    pub start_time: String,
    pub end_time: String,
    pub no_results: String,
    pub no_tags: String,
}

impl Default for FilterBarLabels {
    fn default() -> Self {
        Self {
            add_filter: "Add Filter".to_string(),
            reset: "Reset".to_string(),
            remove_filter: "Remove Filter".to_string(),
            match_any: "Any".to_string(),
            match_all: "All".to_string(),
            select_date_range: "Select Date Range".to_string(),
            from: "From".to_string(),
            to: "To".to_string(),
            date: "Date".to_string(),
            time: "Time".to_string(),
            start_time: "Start Time".to_string(),
            end_time: "End Time".to_string(),
            no_results: "No results found".to_string(),
            no_tags: "No tags found".to_string(),
        }
    }
}

impl FilterBarLabels {
    pub fn new() -> Self {
        Self::default()
    }
}

/// Preset filters menu labels (`presetFilters.*` in the upstream bundles).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PresetLabels {
    pub title: String,
    pub name_placeholder: String,
    pub save: String,
    pub empty: String,
    pub nothing_to_save: String,
    pub duplicate: String,
    pub save_info: String,
    pub default_info: String,
    pub storage_info: String,
    pub set_default: String,
    pub unset_default: String,
    pub delete_title: String,
    pub delete_warning: String,
    pub delete: String,
    pub cancel: String,
}

impl Default for PresetLabels {
    fn default() -> Self {
        Self {
            title: "Preset Filters".to_string(),
            name_placeholder: "Filter name".to_string(),
            save: "Save".to_string(),
            empty: "No preset filters".to_string(),
            nothing_to_save: "Apply a filter first".to_string(),
            duplicate: "Already saved as {{name}}".to_string(),
            save_info: "Save the current filters for this page.".to_string(),
            default_info: "Pin a preset to apply it when the page opens without filters."
                .to_string(),
            storage_info: "Presets are stored in this browser.".to_string(),
            set_default: "Set as default".to_string(),
            unset_default: "Unset default".to_string(),
            delete_title: "Delete preset filter".to_string(),
            delete_warning: "The saved filters will be removed from this browser.".to_string(),
            delete: "Delete".to_string(),
            cancel: "Cancel".to_string(),
        }
    }
}

impl PresetLabels {
    pub fn new() -> Self {
        Self::default()
    }

    /// The upstream `presetFilters.duplicate` interpolation.
    pub fn duplicate_for(&self, name: &str) -> String {
        self.duplicate.replace("{{name}}", name)
    }
}
