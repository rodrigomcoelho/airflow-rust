//! Filter values, configs and the rules that decide whether a pill carries a value.
//!
//! Ported from `airflow-core/src/airflow/ui/src/components/FilterBar/types.ts`
//! and `utils.ts`. A config names one URL key (or a date range's two keys) and
//! the editor the bar renders for it; values are typed so the URL writers do not
//! have to guess a TypeScript union at runtime.

use std::collections::BTreeMap;

use airflow_ui_api::QueryKey;

/// The seven filter kinds upstream switches on, plus the bespoke `tags` and
/// `run_state` editors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilterType {
    Boolean,
    Date,
    DateRange,
    MultiSelect,
    Number,
    Select,
    Text,
}

impl FilterType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Boolean => "boolean",
            Self::Date => "date",
            Self::DateRange => "daterange",
            Self::MultiSelect => "multiselect",
            Self::Number => "number",
            Self::Select => "select",
            Self::Text => "text",
        }
    }
}

/// A composite filter value: several URL params that one pill owns, such as the
/// Run state pill's `state` plus `lookback` (`FilterBar/types.ts`
/// `CompositeFilterValue`).
pub type CompositeValue = BTreeMap<String, String>;

/// A start/end pair as ISO-8601 strings.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DateRangeValue {
    pub start_date: Option<String>,
    pub end_date: Option<String>,
}

impl DateRangeValue {
    pub fn new(start_date: Option<String>, end_date: Option<String>) -> Self {
        Self {
            start_date,
            end_date,
        }
    }

    /// True when either bound is a non-empty string (`utils.ts`
    /// `isValidFilterValue` for `daterange`).
    pub fn is_set(&self) -> bool {
        is_non_empty(self.start_date.as_deref()) || is_non_empty(self.end_date.as_deref())
    }
}

/// A typed filter value. Text and select values share [`FilterValue::Text`]
/// because the URL stores both as one string; the config's type decides how it
/// is displayed and whether it is valid.
#[derive(Clone, Debug, PartialEq)]
pub enum FilterValue {
    Text(String),
    Number(f64),
    Boolean(bool),
    MultiSelect(Vec<String>),
    DateRange(DateRangeValue),
    Composite(CompositeValue),
}

impl Default for FilterValue {
    /// The value of an empty scalar editor. The config's type decides whether
    /// this means "no filter"; [`is_valid_filter_value`] rejects it for text,
    /// select, date and number, and the bar drops it from the payload.
    fn default() -> Self {
        Self::Text(String::new())
    }
}

impl FilterValue {
    pub fn text(value: impl Into<String>) -> Self {
        Self::Text(value.into())
    }

    pub fn number(value: f64) -> Self {
        Self::Number(value)
    }

    pub fn list(values: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self::MultiSelect(values.into_iter().map(Into::into).collect())
    }

    pub fn as_text(&self) -> Option<&str> {
        match self {
            Self::Text(value) => Some(value),
            _ => None,
        }
    }

    pub fn as_number(&self) -> Option<f64> {
        match self {
            Self::Number(value) => Some(*value),
            _ => None,
        }
    }

    pub fn as_list(&self) -> Option<&[String]> {
        match self {
            Self::MultiSelect(values) => Some(values),
            _ => None,
        }
    }

    pub fn as_date_range(&self) -> Option<&DateRangeValue> {
        match self {
            Self::DateRange(value) => Some(value),
            _ => None,
        }
    }

    pub fn as_composite(&self) -> Option<&CompositeValue> {
        match self {
            Self::Composite(value) => Some(value),
            _ => None,
        }
    }
}

/// One option of a select or multiselect. Labels arrive already translated;
/// the i18n unit owns the strings (ADR-112).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FilterOption {
    pub label: String,
    pub value: String,
}

impl FilterOption {
    pub fn new(label: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            value: value.into(),
        }
    }
}

/// The icons the filter bar draws. Unknown deployment icons fall back to the
/// per-type default, like `defaultIcons.tsx`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FilterIcon {
    /// Default icon for the filter's type.
    #[default]
    Auto,
    Toggle,
    CalendarToday,
    DateRange,
    Checklist,
    Numbers,
    ChevronDown,
    TextFields,
    Filter,
    Tag,
    User,
    Users,
    Search,
    Clock,
    CheckCircle,
    Pause,
    PlayArrow,
    Star,
    ErrorOutline,
    BarChart,
    Brackets,
}

impl FilterIcon {
    pub const fn for_type(filter_type: FilterType) -> Self {
        match filter_type {
            FilterType::Boolean => Self::Toggle,
            FilterType::Date => Self::CalendarToday,
            FilterType::DateRange => Self::DateRange,
            FilterType::MultiSelect => Self::Checklist,
            FilterType::Number => Self::Numbers,
            FilterType::Select => Self::ChevronDown,
            FilterType::Text => Self::TextFields,
        }
    }
}

/// Bespoke editors a static option list cannot express. `Auto` dispatches on
/// [`FilterType`]; the two variants mirror upstream `EditorComponent`:
/// `TagsFilter` (paginated tag query) and `RunStateFilter` (state + lookback).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FilterEditor {
    #[default]
    Auto,
    Tags,
    RunState,
}

pub type SearchParamsReader = fn(&airflow_ui_api::QueryParams) -> Option<FilterValue>;

/// Writes the params a composite filter owns; `None` must clear every one of
/// them (`FilterBar/types.ts` `toSearchParams`).
pub type SearchParamsWriter = fn(Option<&FilterValue>) -> Vec<(QueryKey, Option<String>)>;

/// Everything the bar needs to render and persist one filter.
///
/// `key` is the URL param for scalar filters and the *range* param for a
/// daterange (upstream deletes it but writes `start_key`/`end_key`).
#[derive(Clone)]
pub struct FilterConfig {
    pub key: QueryKey,
    pub label: String,
    pub filter_type: FilterType,
    pub icon: FilterIcon,
    pub default_value: Option<FilterValue>,
    pub placeholder: Option<String>,
    pub options: Vec<FilterOption>,
    /// Lookback choices for [`FilterEditor::RunState`], already translated.
    pub lookbacks: Vec<FilterOption>,
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub start_key: Option<QueryKey>,
    pub end_key: Option<QueryKey>,
    pub match_mode_key: Option<QueryKey>,
    /// Shows the substring/prefix toggle on a text editor.
    pub supports_advanced_search: bool,
    /// Suppresses the global focus-search hotkey registration upstream.
    pub hotkey_disabled: bool,
    /// Multiselect only: accept values that are not in `options`.
    pub is_creatable: bool,
    pub editor: FilterEditor,
    pub from_search_params: Option<SearchParamsReader>,
    pub to_search_params: Option<SearchParamsWriter>,
}

impl PartialEq for FilterConfig {
    /// Structural equality for Dioxus memoization. The projection function
    /// pointers are compared by presence only: comparing their addresses is not
    /// meaningful, and a config's type determines whether it has projections.
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
            && self.label == other.label
            && self.filter_type == other.filter_type
            && self.icon == other.icon
            && self.default_value == other.default_value
            && self.placeholder == other.placeholder
            && self.options == other.options
            && self.lookbacks == other.lookbacks
            && self.min == other.min
            && self.max == other.max
            && self.start_key == other.start_key
            && self.end_key == other.end_key
            && self.match_mode_key == other.match_mode_key
            && self.supports_advanced_search == other.supports_advanced_search
            && self.hotkey_disabled == other.hotkey_disabled
            && self.is_creatable == other.is_creatable
            && self.editor == other.editor
            && self.from_search_params.is_some() == other.from_search_params.is_some()
            && self.to_search_params.is_some() == other.to_search_params.is_some()
    }
}

impl std::fmt::Debug for FilterConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("FilterConfig")
            .field("key", &self.key)
            .field("label", &self.label)
            .field("filter_type", &self.filter_type)
            .field("options", &self.options)
            .field("start_key", &self.start_key)
            .field("end_key", &self.end_key)
            .finish_non_exhaustive()
    }
}

impl FilterConfig {
    pub fn new(key: QueryKey, label: impl Into<String>, filter_type: FilterType) -> Self {
        Self {
            key,
            label: label.into(),
            filter_type,
            icon: FilterIcon::Auto,
            default_value: None,
            placeholder: None,
            options: Vec::new(),
            lookbacks: Vec::new(),
            min: None,
            max: None,
            start_key: None,
            end_key: None,
            match_mode_key: None,
            supports_advanced_search: false,
            hotkey_disabled: false,
            is_creatable: false,
            editor: FilterEditor::Auto,
            from_search_params: None,
            to_search_params: None,
        }
    }

    pub fn text(key: QueryKey, label: impl Into<String>) -> Self {
        Self::new(key, label, FilterType::Text)
    }

    /// A text filter whose API has `*_pattern` and `*_prefix_pattern` variants.
    pub fn advanced_text(key: QueryKey, label: impl Into<String>) -> Self {
        Self::text(key, label).with_advanced_search()
    }

    pub fn select(key: QueryKey, label: impl Into<String>, options: Vec<FilterOption>) -> Self {
        Self::new(key, label, FilterType::Select).with_options(options)
    }

    pub fn multi_select(
        key: QueryKey,
        label: impl Into<String>,
        options: Vec<FilterOption>,
    ) -> Self {
        Self::new(key, label, FilterType::MultiSelect).with_options(options)
    }

    /// The tags multiselect: creatable, with the any/all match mode stored in
    /// `tags_match_mode`.
    pub fn tags(key: QueryKey, label: impl Into<String>) -> Self {
        Self::new(key, label, FilterType::MultiSelect)
            .with_editor(FilterEditor::Tags)
            .creatable()
            .with_match_mode_key(QueryKey::TagsMatchMode)
            .with_advanced_search()
    }

    pub fn date(key: QueryKey, label: impl Into<String>) -> Self {
        Self::new(key, label, FilterType::Date)
    }

    pub fn date_range(
        key: QueryKey,
        label: impl Into<String>,
        start_key: QueryKey,
        end_key: QueryKey,
    ) -> Self {
        Self::new(key, label, FilterType::DateRange).with_range_keys(start_key, end_key)
    }

    pub fn number(key: QueryKey, label: impl Into<String>) -> Self {
        Self::new(key, label, FilterType::Number)
    }

    pub fn boolean(key: QueryKey, label: impl Into<String>) -> Self {
        Self::new(key, label, FilterType::Boolean)
    }

    /// The unified Run state pill. `states` are the run-state options; the
    /// lookback labels default to [`crate::filters::RunStateLookback`]'s
    /// English labels and can be replaced with [`Self::with_lookbacks`].
    pub fn run_state(key: QueryKey, label: impl Into<String>, states: Vec<FilterOption>) -> Self {
        use crate::filters::RunStateLookback;
        use crate::filters::run_state::{run_state_from_search_params, run_state_to_search_params};

        Self::new(key, label, FilterType::Select)
            .with_editor(FilterEditor::RunState)
            .with_options(states)
            .with_icon(FilterIcon::CheckCircle)
            .with_lookbacks(RunStateLookback::all_options())
            .with_search_params(run_state_from_search_params, run_state_to_search_params)
    }

    pub fn with_icon(mut self, icon: FilterIcon) -> Self {
        self.icon = icon;
        self
    }

    pub fn with_default(mut self, value: FilterValue) -> Self {
        self.default_value = Some(value);
        self
    }

    pub fn with_placeholder(mut self, placeholder: impl Into<String>) -> Self {
        self.placeholder = Some(placeholder.into());
        self
    }

    pub fn with_options(mut self, options: Vec<FilterOption>) -> Self {
        self.options = options;
        self
    }

    pub fn with_lookbacks(mut self, lookbacks: Vec<FilterOption>) -> Self {
        self.lookbacks = lookbacks;
        self
    }

    pub fn with_range_keys(mut self, start_key: QueryKey, end_key: QueryKey) -> Self {
        self.start_key = Some(start_key);
        self.end_key = Some(end_key);
        self
    }

    pub fn with_match_mode_key(mut self, key: QueryKey) -> Self {
        self.match_mode_key = Some(key);
        self
    }

    pub fn with_advanced_search(mut self) -> Self {
        self.supports_advanced_search = true;
        self
    }

    pub fn without_hotkey(mut self) -> Self {
        self.hotkey_disabled = true;
        self
    }

    pub fn creatable(mut self) -> Self {
        self.is_creatable = true;
        self
    }

    pub fn with_editor(mut self, editor: FilterEditor) -> Self {
        self.editor = editor;
        self
    }

    pub fn with_search_params(
        mut self,
        from_search_params: SearchParamsReader,
        to_search_params: SearchParamsWriter,
    ) -> Self {
        self.from_search_params = Some(from_search_params);
        self.to_search_params = Some(to_search_params);
        self
    }

    pub fn with_min(mut self, min: f64) -> Self {
        self.min = Some(min);
        self
    }

    pub fn with_max(mut self, max: f64) -> Self {
        self.max = Some(max);
        self
    }

    pub fn icon(&self) -> FilterIcon {
        if self.icon == FilterIcon::Auto {
            FilterIcon::for_type(self.filter_type)
        } else {
            self.icon
        }
    }
}

/// An ordered key/value map of the filters currently on a bar. Filter order is
/// the order the bar renders pills; `get` is linear but pages own at most a
/// dozen filters. Equality ignores order, like comparing the upstream object.
#[derive(Clone, Debug, Default)]
pub struct FilterValues(Vec<(QueryKey, FilterValue)>);

impl PartialEq for FilterValues {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len()
            && self
                .iter()
                .all(|(key, value)| other.get(key) == Some(value))
    }
}

impl FilterValues {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_entries(entries: impl IntoIterator<Item = (QueryKey, FilterValue)>) -> Self {
        let mut values = Self::new();
        for (key, value) in entries {
            values.insert(key, value);
        }
        values
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn get(&self, key: QueryKey) -> Option<&FilterValue> {
        self.0
            .iter()
            .find(|(candidate, _)| *candidate == key)
            .map(|(_, value)| value)
    }

    pub fn contains_key(&self, key: QueryKey) -> bool {
        self.get(key).is_some()
    }

    /// Replace the value in place or append a new key, like the upstream object.
    pub fn insert(&mut self, key: QueryKey, value: FilterValue) {
        match self.0.iter_mut().find(|(candidate, _)| *candidate == key) {
            Some((_, current)) => *current = value,
            None => self.0.push((key, value)),
        }
    }

    pub fn remove(&mut self, key: QueryKey) {
        self.0.retain(|(candidate, _)| *candidate != key);
    }

    pub fn iter(&self) -> impl Iterator<Item = (QueryKey, &FilterValue)> {
        self.0.iter().map(|(key, value)| (*key, value))
    }
}

impl FromIterator<(QueryKey, FilterValue)> for FilterValues {
    fn from_iter<I: IntoIterator<Item = (QueryKey, FilterValue)>>(iter: I) -> Self {
        Self::from_entries(iter)
    }
}

fn is_non_empty(value: Option<&str>) -> bool {
    value.is_some_and(|value| !value.trim().is_empty())
}

/// `utils.ts` `isValidFilterValue`: an empty value never keeps a pill alive, a
/// boolean is only on when `"true"`, a multiselect needs one entry and a
/// daterange needs one bound.
pub fn is_valid_filter_value(config: &FilterConfig, value: &FilterValue) -> bool {
    match value {
        FilterValue::Boolean(enabled) => config.filter_type == FilterType::Boolean && *enabled,
        FilterValue::MultiSelect(values) => {
            config.filter_type == FilterType::MultiSelect && !values.is_empty()
        }
        FilterValue::DateRange(range) => {
            config.filter_type == FilterType::DateRange && range.is_set()
        }
        // A number filter seeded from a non-numeric URL keeps the raw string,
        // exactly like `readFilters`'s `Number.isNaN` fallback.
        FilterValue::Text(text) => {
            matches!(
                config.filter_type,
                FilterType::Text | FilterType::Select | FilterType::Date | FilterType::Number
            ) && !text.trim().is_empty()
        }
        FilterValue::Number(_) => config.filter_type == FilterType::Number,
        FilterValue::Composite(values) => !values.is_empty(),
    }
}

/// The value a filter gets when it is picked from the Add Filter menu
/// (`utils.ts` `getDefaultFilterValue`). Boolean activates immediately;
/// everything else starts empty so its editor opens and can be dropped when
/// abandoned.
pub fn default_filter_value(config: &FilterConfig) -> FilterValue {
    if let Some(default) = &config.default_value {
        return default.clone();
    }
    match config.filter_type {
        FilterType::Boolean => FilterValue::Boolean(true),
        FilterType::DateRange => FilterValue::DateRange(DateRangeValue::default()),
        FilterType::MultiSelect => FilterValue::MultiSelect(Vec::new()),
        FilterType::Number => FilterValue::Text(String::new()),
        FilterType::Text | FilterType::Select | FilterType::Date => {
            FilterValue::Text(String::new())
        }
    }
}
