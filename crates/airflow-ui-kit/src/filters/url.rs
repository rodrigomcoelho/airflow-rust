//! URL synchronization for filters, advanced search and any/all match mode.
//!
//! Ported from `src/utils/useFiltersHandler.ts`, `src/hooks/useAdvancedSearch.ts`
//! and `src/hooks/useMatchMode.ts`. The functions are pure so the app shell can
//! call them from an event handler and from SSR tests without a router.

use airflow_ui_api::{QueryKey, QueryParams};

use super::types::{
    CompositeValue, DateRangeValue, FilterConfig, FilterType, FilterValue, FilterValues,
    is_valid_filter_value,
};

/// Read the pill values a page's URL currently describes.
///
/// Mirrors `useFiltersHandler`'s `initialValues`: composite readers first, then
/// date ranges from their two keys, repeated values for multiselects, and the
/// scalar key for everything else. Values that are structurally present but not
/// valid for their config (an empty string, `paused=false` on a boolean) are
/// still returned; [`FilterBar`](super::FilterBar) drops them like upstream.
pub fn read_filter_values(configs: &[FilterConfig], params: &QueryParams) -> FilterValues {
    let mut values = FilterValues::new();

    for config in configs {
        if let Some(reader) = config.from_search_params {
            if let Some(value) = reader(params) {
                values.insert(config.key, value);
            }
            continue;
        }

        match config.filter_type {
            FilterType::DateRange => {
                let start = config
                    .start_key
                    .and_then(|key| params.get(key))
                    .filter(|value| !value.is_empty());
                let end = config
                    .end_key
                    .and_then(|key| params.get(key))
                    .filter(|value| !value.is_empty());
                if start.is_some() || end.is_some() {
                    values.insert(
                        config.key,
                        FilterValue::DateRange(DateRangeValue::new(
                            start.map(str::to_string),
                            end.map(str::to_string),
                        )),
                    );
                }
            }
            FilterType::MultiSelect => {
                let entries: Vec<String> = params
                    .get_all(config.key)
                    .into_iter()
                    .filter(|value| !value.is_empty())
                    .map(str::to_string)
                    .collect();
                if !entries.is_empty() {
                    values.insert(config.key, FilterValue::MultiSelect(entries));
                }
            }
            _ => {
                let Some(raw) = params.get(config.key).filter(|value| !value.is_empty()) else {
                    continue;
                };
                let value = match config.filter_type {
                    FilterType::Number => raw
                        .parse::<f64>()
                        .map_or_else(|_| FilterValue::Text(raw.to_string()), FilterValue::Number),
                    FilterType::Boolean if raw == "true" => FilterValue::Boolean(true),
                    // `false` and anything else stay raw strings; the boolean
                    // validity rule drops them from the bar.
                    _ => FilterValue::Text(raw.to_string()),
                };
                values.insert(config.key, value);
            }
        }
    }

    values
}

/// Apply a bar's values to a URL: clear every managed param, then write the ones
/// the current pills carry. Pagination is reset by deleting `offset`/`cursor`,
/// like `useFiltersHandler.handleFiltersChange`.
pub fn apply_filter_values(
    params: &mut QueryParams,
    configs: &[FilterConfig],
    values: &FilterValues,
) {
    for config in configs {
        params.remove(config.key);

        let value = values.get(config.key);

        if let Some(writer) = config.to_search_params {
            for (key, raw) in writer(value) {
                match raw.filter(|raw| !raw.is_empty()) {
                    Some(raw) => params.set(key, raw),
                    None => params.remove(key),
                }
            }
            continue;
        }

        match config.filter_type {
            FilterType::DateRange => {
                let (Some(start_key), Some(end_key)) = (config.start_key, config.end_key) else {
                    continue;
                };
                let range = value.and_then(FilterValue::as_date_range);
                write_optional(
                    params,
                    start_key,
                    range.and_then(|range| range.start_date.as_deref()),
                );
                write_optional(
                    params,
                    end_key,
                    range.and_then(|range| range.end_date.as_deref()),
                );
            }
            FilterType::MultiSelect => {
                let entries: Vec<&str> = value
                    .and_then(FilterValue::as_list)
                    .map(|values| {
                        values
                            .iter()
                            .map(String::as_str)
                            .filter(|value| !value.is_empty())
                            .collect()
                    })
                    .unwrap_or_default();
                for entry in &entries {
                    params.append(config.key, *entry);
                }
                if entries.is_empty()
                    && let Some(match_mode_key) = config.match_mode_key
                {
                    params.remove(match_mode_key);
                }
            }
            _ => match value {
                None => {}
                Some(FilterValue::Text(text)) if text.is_empty() => {}
                Some(FilterValue::Text(text)) => params.set(config.key, text.clone()),
                Some(FilterValue::Number(number)) => {
                    params.set(config.key, format_number(*number));
                }
                Some(FilterValue::Boolean(enabled)) => {
                    if *enabled {
                        params.set(config.key, "true");
                    }
                }
                Some(FilterValue::Composite(composite)) => {
                    // The JS handler JSON-encodes object values without a
                    // bespoke projection; keep that fallback.
                    params.set(config.key, composite_json(composite));
                }
                Some(FilterValue::MultiSelect(_) | FilterValue::DateRange(_)) => {}
            },
        }
    }

    params.remove(QueryKey::Offset);
    params.remove(QueryKey::Cursor);
}

/// Build the payload the bar hands to `on_filters_change`: valid values only,
/// keyed like the upstream object.
pub fn filter_payload(configs: &[FilterConfig], values: &FilterValues) -> FilterValues {
    let mut payload = FilterValues::new();
    for config in configs {
        if let Some(value) = values.get(config.key)
            && is_valid_filter_value(config, value)
        {
            payload.insert(config.key, value.clone());
        }
    }
    payload
}

fn write_optional(params: &mut QueryParams, key: QueryKey, value: Option<&str>) {
    match value.filter(|value| !value.is_empty()) {
        Some(value) => params.set(key, value),
        None => params.remove(key),
    }
}

/// JavaScript `String(number)`: integral values have no decimal part.
pub fn format_number(number: f64) -> String {
    if number.fract() == 0.0 && number.is_finite() {
        format!("{number:.0}")
    } else {
        number.to_string()
    }
}

fn composite_json(composite: &CompositeValue) -> String {
    serde_json::to_string(composite).unwrap_or_else(|_| "{}".to_string())
}

/// Any/all match mode for a multiselect (`useMatchMode.ts`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MatchMode {
    #[default]
    Any,
    All,
}

impl MatchMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Any => "any",
            Self::All => "all",
        }
    }
}

/// The match mode stored in `key`; `all` is the only non-default spelling.
pub fn match_mode(params: &QueryParams, key: Option<QueryKey>) -> MatchMode {
    match key.and_then(|key| params.get(key)) {
        Some("all") => MatchMode::All,
        _ => MatchMode::Any,
    }
}

/// Write the match mode, dropping the param for `any`, and reset pagination.
pub fn set_match_mode(params: &mut QueryParams, key: Option<QueryKey>, mode: MatchMode) {
    let Some(key) = key else {
        return;
    };
    match mode {
        MatchMode::Any => params.remove(key),
        MatchMode::All => params.set(key, "all"),
    }
    params.remove(QueryKey::Offset);
    params.remove(QueryKey::Cursor);
}

/// The explicit `advanced_search` entries: a bare key means on, `-key` means off.
pub fn advanced_search_entries(params: &QueryParams) -> Vec<String> {
    params
        .get_all(QueryKey::AdvancedSearch)
        .into_iter()
        .map(str::to_string)
        .collect()
}

/// Resolve a searchbar's substring/prefix choice. An explicit URL entry wins
/// so a shared link reproduces the sender's choice; otherwise the user's stored
/// choice, otherwise the deployment default (`default_match_anywhere`, off).
pub fn advanced_search_enabled(
    params: &QueryParams,
    key: &str,
    stored: Option<bool>,
    default_enabled: bool,
) -> bool {
    let entries = advanced_search_entries(params);
    if entries.iter().any(|entry| entry == key) {
        return true;
    }
    let disabled = format!("-{key}");
    if entries.contains(&disabled) {
        return false;
    }
    stored.unwrap_or(default_enabled)
}

/// Write an explicit on/off entry and keep every other searchbar's entry
/// (`useAdvancedSearch.writeParams`).
pub fn set_advanced_search(params: &mut QueryParams, key: &str, enabled: bool) {
    params.set_advanced_search(key, enabled);
}

/// The API argument a pattern-capable search field should send.
///
/// Upstream `useAdvancedSearchArg`: match-anywhere on sends the substring
/// `*_pattern` key; off sends the index-friendly `*_prefix_pattern` key. The
/// function returns `None` for an absent value so callers add no parameter.
pub fn advanced_search_argument<'a>(
    params: &QueryParams,
    search_key: &str,
    pattern_api_key: &'a str,
    prefix_api_key: &'a str,
    stored: Option<bool>,
    default_enabled: bool,
    value: Option<&'a str>,
) -> Option<(&'a str, &'a str)> {
    let value = value.filter(|value| !value.is_empty())?;
    let api_key = if advanced_search_enabled(params, search_key, stored, default_enabled) {
        pattern_api_key
    } else {
        prefix_api_key
    };
    Some((api_key, value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filters::{FilterOption, RunStateLookback, RunStateValue};

    fn configs() -> Vec<FilterConfig> {
        vec![
            FilterConfig::text(QueryKey::DagId, "Dag ID"),
            FilterConfig::advanced_text(QueryKey::RunIdPattern, "Run ID"),
            FilterConfig::select(
                QueryKey::Favorite,
                "Favorite",
                vec![
                    FilterOption::new("Favorite", "true"),
                    FilterOption::new("Unfavorite", "false"),
                ],
            ),
            FilterConfig::multi_select(QueryKey::Owners, "Owners", vec![]).creatable(),
            FilterConfig::tags(QueryKey::Tags, "Tags"),
            FilterConfig::number(QueryKey::TryNumber, "Try Number"),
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

    fn config(configs: &[FilterConfig], key: QueryKey) -> &FilterConfig {
        configs.iter().find(|config| config.key == key).unwrap()
    }

    #[test]
    fn reads_every_filter_shape_from_the_url() {
        let params = QueryParams::parse(
            "dag_id=canary&favorite=true&owners=a&owners=b&tags=x&try_number=3\
             &needs_review=true&run_after_gte=2026-12-01T00%3A00%3A00.000Z\
             &logical_date_gte=2026-12-01T00%3A00%3A00.000Z\
             &last_dag_run_state=failed",
        );
        let values = read_filter_values(&configs(), &params);

        assert_eq!(
            values.get(QueryKey::DagId),
            Some(&FilterValue::text("canary"))
        );
        assert_eq!(
            values.get(QueryKey::Favorite),
            Some(&FilterValue::text("true"))
        );
        assert_eq!(
            values.get(QueryKey::Owners),
            Some(&FilterValue::list(["a", "b"]))
        );
        assert_eq!(values.get(QueryKey::Tags), Some(&FilterValue::list(["x"])));
        assert_eq!(
            values.get(QueryKey::TryNumber),
            Some(&FilterValue::number(3.0))
        );
        assert_eq!(
            values.get(QueryKey::NeedsReview),
            Some(&FilterValue::Boolean(true))
        );
        assert_eq!(
            values.get(QueryKey::LogicalDateRange),
            Some(&FilterValue::DateRange(DateRangeValue::new(
                Some("2026-12-01T00:00:00.000Z".to_string()),
                None
            )))
        );
        assert_eq!(
            values.get(QueryKey::RunState),
            Some(&RunStateValue::new("failed", RunStateLookback::Latest).into())
        );
    }

    #[test]
    fn boolean_false_is_read_raw_and_then_rejected_by_validity() {
        let configs = configs();
        let params = QueryParams::parse("needs_review=false");
        let values = read_filter_values(&configs, &params);
        let value = values.get(QueryKey::NeedsReview).unwrap();
        assert_eq!(value, &FilterValue::text("false"));
        assert!(!is_valid_filter_value(
            config(&configs, QueryKey::NeedsReview),
            value
        ));
    }

    #[test]
    fn a_non_numeric_number_keeps_the_raw_string() {
        let configs = configs();
        let values = read_filter_values(&configs, &QueryParams::parse("try_number=abc"));
        let value = values.get(QueryKey::TryNumber).unwrap();
        assert_eq!(value, &FilterValue::text("abc"));
        assert!(is_valid_filter_value(
            config(&configs, QueryKey::TryNumber),
            value
        ));
    }

    #[test]
    fn empty_arrays_and_missing_ranges_produce_no_value() {
        let configs = configs();
        let values = read_filter_values(
            &configs,
            &QueryParams::parse("owners=&tags=&logical_date_gte=&logical_date_lte="),
        );
        assert!(!values.contains_key(QueryKey::Owners));
        assert!(!values.contains_key(QueryKey::Tags));
        assert!(!values.contains_key(QueryKey::LogicalDateRange));
    }

    #[test]
    fn apply_round_trips_every_filter_shape() {
        let configs = configs();
        let values = FilterValues::from_entries([
            (QueryKey::DagId, FilterValue::text("canary")),
            (QueryKey::Favorite, FilterValue::text("true")),
            (QueryKey::Owners, FilterValue::list(["a", "b"])),
            (QueryKey::TryNumber, FilterValue::number(3.0)),
            (QueryKey::NeedsReview, FilterValue::Boolean(true)),
            (
                QueryKey::LogicalDateRange,
                FilterValue::DateRange(DateRangeValue::new(
                    Some("2026-12-01T00:00:00.000Z".to_string()),
                    Some("2026-12-02T00:00:00.000Z".to_string()),
                )),
            ),
            (
                QueryKey::RunState,
                RunStateValue::new("failed", RunStateLookback::AnyTime).into(),
            ),
        ]);
        let mut params = QueryParams::new();
        apply_filter_values(&mut params, &configs, &values);

        assert_eq!(params.get(QueryKey::DagId), Some("canary"));
        assert_eq!(params.get(QueryKey::Favorite), Some("true"));
        assert_eq!(params.get_all(QueryKey::Owners), ["a", "b"]);
        assert_eq!(params.get(QueryKey::TryNumber), Some("3"));
        assert_eq!(params.get(QueryKey::NeedsReview), Some("true"));
        assert_eq!(
            params.get(QueryKey::LogicalDateGte),
            Some("2026-12-01T00:00:00.000Z")
        );
        assert_eq!(
            params.get(QueryKey::LogicalDateLte),
            Some("2026-12-02T00:00:00.000Z")
        );
        assert_eq!(params.get(QueryKey::DagRunState), Some("failed"));
        assert_eq!(params.get(QueryKey::LastDagRunState), None);

        let read_back = read_filter_values(&configs, &params);
        assert_eq!(read_back, values);
    }

    #[test]
    fn applying_an_empty_bar_clears_managed_params_but_keeps_the_rest() {
        let configs = configs();
        let mut params = QueryParams::parse(
            "dag_id=canary&tags=a&owners=x&offset=2&cursor=c&limit=25&view=grid\
             &dag_run_state=failed&last_dag_run_state=success&tags_match_mode=all",
        );
        apply_filter_values(&mut params, &configs, &FilterValues::new());

        assert_eq!(
            params.to_query_string(),
            "limit=25&view=grid",
            "offset/cursor and every filter param are cleared"
        );
    }

    #[test]
    fn removing_a_multiselect_clears_its_match_mode() {
        let configs = configs();
        let mut params = QueryParams::parse("tags=a&tags=b&tags_match_mode=all");
        apply_filter_values(&mut params, &configs, &FilterValues::new());
        assert_eq!(params.get(QueryKey::Tags), None);
        assert_eq!(params.get(QueryKey::TagsMatchMode), None);
    }

    #[test]
    fn filter_payload_drops_invalid_values_only() {
        let configs = configs();
        let values = FilterValues::from_entries([
            (QueryKey::DagId, FilterValue::text("")),
            (QueryKey::NeedsReview, FilterValue::Boolean(true)),
            (QueryKey::Owners, FilterValue::list(Vec::<String>::new())),
            (QueryKey::TryNumber, FilterValue::number(0.0)),
        ]);
        let payload = filter_payload(&configs, &values);
        assert!(!payload.contains_key(QueryKey::DagId));
        assert!(!payload.contains_key(QueryKey::Owners));
        assert!(payload.contains_key(QueryKey::NeedsReview));
        assert_eq!(
            payload.get(QueryKey::TryNumber),
            Some(&FilterValue::number(0.0))
        );
    }

    #[test]
    fn advanced_search_resolution_prefers_url_then_storage_then_default() {
        let params = QueryParams::parse("advanced_search=dag_id&advanced_search=-run_id");
        assert!(advanced_search_enabled(
            &params,
            "dag_id",
            Some(false),
            false
        ));
        assert!(!advanced_search_enabled(
            &params,
            "run_id",
            Some(true),
            true
        ));
        assert!(!advanced_search_enabled(&params, "task_id", None, false));
        assert!(advanced_search_enabled(
            &params,
            "task_id",
            Some(true),
            false
        ));
        assert!(advanced_search_enabled(&params, "task_id", None, true));
    }

    #[test]
    fn advanced_search_writes_explicit_on_and_off_entries_independently() {
        let mut params = QueryParams::parse("advanced_search=dag_id&advanced_search=-run_id");
        set_advanced_search(&mut params, "run_id", true);
        assert_eq!(
            params.get_all(QueryKey::AdvancedSearch),
            ["dag_id", "run_id"]
        );
        set_advanced_search(&mut params, "dag_id", false);
        assert_eq!(
            params.get_all(QueryKey::AdvancedSearch),
            ["run_id", "-dag_id"]
        );
    }

    #[test]
    fn advanced_search_arg_selects_pattern_or_prefix() {
        let on = QueryParams::parse("advanced_search=dag_id");
        assert_eq!(
            advanced_search_argument(
                &on,
                "dag_id",
                "dagIdPattern",
                "dagIdPrefixPattern",
                None,
                false,
                Some("cons")
            ),
            Some(("dagIdPattern", "cons"))
        );

        let off = QueryParams::parse("advanced_search=-dag_id");
        assert_eq!(
            advanced_search_argument(
                &off,
                "dag_id",
                "dagIdPattern",
                "dagIdPrefixPattern",
                None,
                true,
                Some("cons")
            ),
            Some(("dagIdPrefixPattern", "cons"))
        );

        assert_eq!(
            advanced_search_argument(
                &off,
                "dag_id",
                "dagIdPattern",
                "dagIdPrefixPattern",
                None,
                false,
                Some("")
            ),
            None
        );
    }

    #[test]
    fn match_mode_defaults_to_any_and_all_resets_pagination() {
        let mut params = QueryParams::parse("tags=a&tags=b&offset=3&cursor=c");
        assert_eq!(
            match_mode(&params, Some(QueryKey::TagsMatchMode)),
            MatchMode::Any
        );
        set_match_mode(&mut params, Some(QueryKey::TagsMatchMode), MatchMode::All);
        assert_eq!(params.get(QueryKey::TagsMatchMode), Some("all"));
        assert_eq!(params.get(QueryKey::Offset), None);
        assert_eq!(params.get(QueryKey::Cursor), None);
        set_match_mode(&mut params, Some(QueryKey::TagsMatchMode), MatchMode::Any);
        assert_eq!(params.get(QueryKey::TagsMatchMode), None);
    }
}
