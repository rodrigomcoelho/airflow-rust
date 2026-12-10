//! The global XCom list's URL contract: filters, API query and sort mapping.
//!
//! `XComFilters.tsx` keeps the filter order below; `XCom.tsx:190-260` sends the table state plus
//! the filters to `GET /api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries`. The page talks to
//! `/ui/api/xcoms` (native `airflow-api-core::ui::xcoms`) with the same keys, so a bookmark, preset
//! or shared link keeps working.

use airflow_ui_api::{QueryKey, QueryParams, Sort, TableState};
use airflow_ui_kit::filters::{FilterValue, FilterValues};
use airflow_ui_kit::{FilterConfig, FilterIcon};

/// The search bars with an `advanced_search` toggle (`useAdvancedSearch` keys).
pub(crate) const ADVANCED_KEYS: [QueryKey; 4] = [
    QueryKey::KeyPattern,
    QueryKey::DagDisplayNamePattern,
    QueryKey::RunIdPattern,
    QueryKey::TaskIdPattern,
];

/// `XComFilters.tsx:30-60` in order: the task-instance filters, then the global Dag/run/task
/// searches and the map index. The team filter is absent because multi-team keeps the React page
/// (ADR-117).
pub(crate) fn filter_configs(translate: impl Fn(&str, &str) -> String) -> Vec<FilterConfig> {
    vec![
        FilterConfig::advanced_text(QueryKey::KeyPattern, translate("admin", "columns.key"))
            .with_icon(FilterIcon::Search),
        FilterConfig::date_range(
            QueryKey::LogicalDateRange,
            translate("common", "logicalDate"),
            QueryKey::LogicalDateGte,
            QueryKey::LogicalDateLte,
        ),
        FilterConfig::date_range(
            QueryKey::RunAfterRange,
            translate("common", "dagRun.runAfter"),
            QueryKey::RunAfterGte,
            QueryKey::RunAfterLte,
        ),
        FilterConfig::advanced_text(
            QueryKey::DagDisplayNamePattern,
            translate("common", "dagId"),
        )
        .without_hotkey(),
        FilterConfig::advanced_text(QueryKey::RunIdPattern, translate("common", "runId"))
            .without_hotkey(),
        FilterConfig::advanced_text(QueryKey::TaskIdPattern, translate("common", "taskId"))
            .without_hotkey(),
        FilterConfig::number(QueryKey::MapIndex, translate("common", "mapIndex")).with_min(-1.0),
    ]
}

/// The `/ui/api/xcoms` query: table state plus the filters of `XComFilters.tsx`.
pub(crate) fn api_pairs(
    table: &TableState,
    values: &FilterValues,
    advanced: &[(QueryKey, bool)],
) -> Vec<(String, String)> {
    let mut pairs = vec![
        ("limit".to_string(), table.page_size.to_string()),
        (
            "offset".to_string(),
            table.page_index.saturating_mul(table.page_size).to_string(),
        ),
        ("exclude_internal_keys".to_string(), "true".to_string()),
    ];
    if let Some(order) = order_by(table) {
        pairs.push(("order_by".to_string(), order));
    }
    let advanced_for = |key: QueryKey| {
        advanced
            .iter()
            .find(|(candidate, _)| *candidate == key)
            .is_some_and(|(_, enabled)| *enabled)
    };
    // `useAdvancedSearchArg`: `*_pattern` for match-anywhere, `*_prefix_pattern` otherwise.
    for (key, pattern, prefix) in [
        (
            QueryKey::KeyPattern,
            "xcom_key_pattern",
            "xcom_key_prefix_pattern",
        ),
        (
            QueryKey::DagDisplayNamePattern,
            "dag_display_name_pattern",
            "dag_display_name_prefix_pattern",
        ),
        (
            QueryKey::RunIdPattern,
            "run_id_pattern",
            "run_id_prefix_pattern",
        ),
        (
            QueryKey::TaskIdPattern,
            "task_id_pattern",
            "task_id_prefix_pattern",
        ),
    ] {
        if let Some(FilterValue::Text(value)) = values.get(key)
            && !value.is_empty()
        {
            pairs.push((
                (if advanced_for(key) { pattern } else { prefix }).to_string(),
                value.clone(),
            ));
        }
    }
    for (key, start_key, end_key) in [
        (
            QueryKey::LogicalDateRange,
            "logical_date_gte",
            "logical_date_lte",
        ),
        (QueryKey::RunAfterRange, "run_after_gte", "run_after_lte"),
    ] {
        if let Some(FilterValue::DateRange(range)) = values.get(key) {
            if let Some(value) = range.start_date.as_ref().filter(|value| !value.is_empty()) {
                pairs.push((start_key.to_string(), value.clone()));
            }
            if let Some(value) = range.end_date.as_ref().filter(|value| !value.is_empty()) {
                pairs.push((end_key.to_string(), value.clone()));
            }
        }
    }
    if let Some(value) = values.get(QueryKey::MapIndex) {
        let index = match value {
            FilterValue::Number(number) => Some(*number as i64),
            FilterValue::Text(text) => text.parse::<i64>().ok(),
            _ => None,
        };
        if let Some(index) = index {
            pairs.push(("map_index".to_string(), index.to_string()));
        }
    }
    pairs
}

/// The explicit `advanced_search` choices in the URL; absent keys default to off.
pub(crate) fn read_advanced(params: &QueryParams) -> Vec<(QueryKey, bool)> {
    ADVANCED_KEYS
        .iter()
        .map(|key| (*key, params.advanced_search(key.as_str()).unwrap_or(false)))
        .collect()
}

/// The reference maps its sortable column ids onto the API's allow-list (`XCom.tsx:190-195`):
/// `task_display_name` sorts by `task_id`; every other id is already an API column.
fn order_by(table: &TableState) -> Option<String> {
    let Sort { id, desc } = table.sorting.first()?;
    let id = if id == "task_display_name" {
        "task_id"
    } else {
        id.as_str()
    };
    Some(format!("{}{id}", if *desc { "-" } else { "" }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use airflow_ui_kit::filters::DateRangeValue;

    fn state() -> TableState {
        TableState {
            page_index: 1,
            page_size: 25,
            cursor: None,
            sorting: vec![Sort {
                id: "timestamp".into(),
                desc: true,
            }],
        }
    }

    #[test]
    fn the_query_matches_the_reference_global_xcom_params() {
        let values = FilterValues::from_entries([
            (QueryKey::KeyPattern, FilterValue::text("return")),
            (
                QueryKey::DagDisplayNamePattern,
                FilterValue::text("UI parity"),
            ),
            (QueryKey::RunIdPattern, FilterValue::text("scheduled")),
            (QueryKey::TaskIdPattern, FilterValue::text("extract")),
            (
                QueryKey::LogicalDateRange,
                FilterValue::DateRange(DateRangeValue::new(
                    Some("2026-01-15T00:00:00Z".into()),
                    None,
                )),
            ),
            (QueryKey::MapIndex, FilterValue::number(-1.0)),
        ]);
        let advanced = vec![
            (QueryKey::KeyPattern, true),
            (QueryKey::DagDisplayNamePattern, false),
            (QueryKey::RunIdPattern, true),
            (QueryKey::TaskIdPattern, false),
        ];
        let pairs = api_pairs(&state(), &values, &advanced);
        assert!(pairs.contains(&("limit".into(), "25".into())));
        assert!(pairs.contains(&("offset".into(), "25".into())));
        assert!(pairs.contains(&("exclude_internal_keys".into(), "true".into())));
        assert!(pairs.contains(&("order_by".into(), "-timestamp".into())));
        assert!(pairs.contains(&("xcom_key_pattern".into(), "return".into())));
        assert!(pairs.contains(&("dag_display_name_prefix_pattern".into(), "UI parity".into())));
        assert!(pairs.contains(&("run_id_pattern".into(), "scheduled".into())));
        assert!(pairs.contains(&("task_id_prefix_pattern".into(), "extract".into())));
        assert!(pairs.contains(&("logical_date_gte".into(), "2026-01-15T00:00:00Z".into())));
        assert!(pairs.contains(&("map_index".into(), "-1".into())));
    }

    #[test]
    fn the_task_column_sorts_by_the_task_id_the_api_knows() {
        let mut table = state();
        table.sorting = vec![Sort {
            id: "task_display_name".into(),
            desc: false,
        }];
        assert_eq!(
            order_by(&table),
            Some("task_id".to_string()),
            "XCom.tsx:190-195 maps task_display_name onto task_id"
        );
        table.sorting.clear();
        assert_eq!(order_by(&table), None);
    }

    #[test]
    fn the_filters_keep_the_reference_order() {
        let keys: Vec<QueryKey> = filter_configs(|_, key| key.to_string())
            .iter()
            .map(|config| config.key)
            .collect();
        assert_eq!(
            keys,
            [
                QueryKey::KeyPattern,
                QueryKey::LogicalDateRange,
                QueryKey::RunAfterRange,
                QueryKey::DagDisplayNamePattern,
                QueryKey::RunIdPattern,
                QueryKey::TaskIdPattern,
                QueryKey::MapIndex,
            ]
        );
    }

    #[test]
    fn the_advanced_entries_are_read_per_key() {
        let params = QueryParams::parse("advanced_search=dag_display_name_pattern");
        let advanced = read_advanced(&params);
        assert!(advanced.contains(&(QueryKey::DagDisplayNamePattern, true)));
        assert!(advanced.contains(&(QueryKey::KeyPattern, false)));
    }
}
