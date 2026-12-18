//! URL-backed state for the detail shell: filters, offset and the history writers.
//!
//! Ports `layouts/Details/{GridFilters,DetailsLayout}.tsx` and `utils/useFiltersHandler.ts`:
//! `run_after_gte`/`run_after_lte` are the date-range pair, `state`/`run_type`/`run_id_pattern`/
//! `triggering_user_name_pattern` are single filters, `offset` is the transient grid window, and
//! `advanced_search` records the substring/prefix choice per text filter.
//!
//! The shell owns no route in this unit, so it reads the request query once per mount like the
//! Pools page. The URL-contract unit (FND-19) will replace both raw readers with one isomorphic
//! query reader; the keys and writers here already match the frozen contract.

use airflow_ui_api::{QueryKey, QueryParams};

/// The advanced-search key of the Run ID filter (`advanced_search-…`).
pub const RUN_ID_SEARCH_KEY: &str = "run_id_pattern";
/// The advanced-search key of the triggering-user filter.
pub const TRIGGERING_USER_SEARCH_KEY: &str = "triggering_user_name_pattern";

/// Every filter the grid reads from the URL.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DetailFilters {
    pub run_after_gte: Option<String>,
    pub run_after_lte: Option<String>,
    pub state: Option<String>,
    pub run_type: Option<String>,
    /// Substring when the advanced toggle is on, prefix otherwise.
    pub run_id: Option<String>,
    pub run_id_advanced: bool,
    pub triggering_user: Option<String>,
    pub triggering_user_advanced: bool,
    /// Gantt-only date filters (`start_date_range`, `end_date_range`).
    pub start_date_gte: Option<String>,
    pub start_date_lte: Option<String>,
    pub end_date_gte: Option<String>,
    pub end_date_lte: Option<String>,
    /// Graph/task-stream filter root: `root` is a task or group id.
    pub root: Option<String>,
    pub upstream: bool,
    pub downstream: bool,
    pub depth: Option<String>,
    pub mode: Option<String>,
}

impl DetailFilters {
    /// Reads the filters the reference reads on mount.
    pub fn read(params: &QueryParams) -> Self {
        let text = |key: QueryKey| {
            params
                .get(key)
                .filter(|value| !value.is_empty())
                .map(str::to_string)
        };
        Self {
            run_after_gte: text(QueryKey::RunAfterGte),
            run_after_lte: text(QueryKey::RunAfterLte),
            state: text(QueryKey::State),
            run_type: text(QueryKey::RunType),
            run_id: text(QueryKey::RunIdPattern),
            run_id_advanced: params.advanced_search(RUN_ID_SEARCH_KEY) == Some(true),
            triggering_user: text(QueryKey::TriggeringUserNamePattern),
            triggering_user_advanced: params.advanced_search(TRIGGERING_USER_SEARCH_KEY)
                == Some(true),
            start_date_gte: text(QueryKey::StartDateGte),
            start_date_lte: text(QueryKey::StartDateLte),
            end_date_gte: text(QueryKey::EndDateGte),
            end_date_lte: text(QueryKey::EndDateLte),
            root: params
                .get_raw("root")
                .filter(|value| !value.is_empty())
                .map(str::to_string),
            upstream: params.get_raw("upstream") == Some("true"),
            downstream: params.get_raw("downstream") == Some("true"),
            depth: params
                .get_raw("depth")
                .filter(|value| !value.is_empty())
                .map(str::to_string),
            mode: params
                .get_raw("mode")
                .filter(|value| !value.is_empty())
                .map(str::to_string),
        }
    }

    /// The `filter` pairs both grid reads accept. `limit`/`offset`/`order_by` are added by the
    /// caller because the runs and structure endpoints use different slices of them.
    pub fn pairs(&self, include_gantt_dates: bool) -> Vec<(String, String)> {
        let mut pairs = Vec::new();
        push_opt(&mut pairs, "run_after_gte", &self.run_after_gte);
        push_opt(&mut pairs, "run_after_lte", &self.run_after_lte);
        push_opt(&mut pairs, "state", &self.state);
        push_opt(&mut pairs, "run_type", &self.run_type);
        if let Some(value) = &self.run_id {
            pairs.push((
                if self.run_id_advanced {
                    "run_id_pattern".to_string()
                } else {
                    "run_id_prefix_pattern".to_string()
                },
                value.clone(),
            ));
        }
        if let Some(value) = &self.triggering_user {
            pairs.push((
                if self.triggering_user_advanced {
                    "triggering_user".to_string()
                } else {
                    "triggering_user_prefix".to_string()
                },
                value.clone(),
            ));
        }
        if include_gantt_dates {
            push_opt(&mut pairs, "start_date_gte", &self.start_date_gte);
            push_opt(&mut pairs, "start_date_lte", &self.start_date_lte);
            push_opt(&mut pairs, "end_date_gte", &self.end_date_gte);
            push_opt(&mut pairs, "end_date_lte", &self.end_date_lte);
        }
        pairs
    }

    /// The Gantt task-instance date bounds as an encoded query fragment for the summaries read.
    pub fn gantt_date_query(&self) -> String {
        let mut pairs = Vec::new();
        push_opt(&mut pairs, "start_date_gte", &self.start_date_gte);
        push_opt(&mut pairs, "start_date_lte", &self.start_date_lte);
        push_opt(&mut pairs, "end_date_gte", &self.end_date_gte);
        push_opt(&mut pairs, "end_date_lte", &self.end_date_lte);
        form_urlencoded::Serializer::new(String::new())
            .extend_pairs(pairs)
            .finish()
    }

    /// The filters `/ui/grid/structure` applies: topology-affecting filters only. The run date
    /// window is deliberately absent, like `useGridStructure` (`queries/useGridStructure.ts`).
    pub fn structure_pairs(&self) -> Vec<(String, String)> {
        let mut pairs = Vec::new();
        push_opt(&mut pairs, "state", &self.state);
        push_opt(&mut pairs, "run_type", &self.run_type);
        if let Some(value) = &self.run_id {
            pairs.push((
                if self.run_id_advanced {
                    "run_id_pattern".to_string()
                } else {
                    "run_id_prefix_pattern".to_string()
                },
                value.clone(),
            ));
        }
        if let Some(value) = &self.triggering_user {
            pairs.push((
                if self.triggering_user_advanced {
                    "triggering_user".to_string()
                } else {
                    "triggering_user_prefix".to_string()
                },
                value.clone(),
            ));
        }
        if self.upstream || self.downstream {
            push_opt(&mut pairs, "root", &self.root);
            if self.upstream {
                pairs.push(("upstream".to_string(), "true".to_string()));
            }
            if self.downstream {
                pairs.push(("downstream".to_string(), "true".to_string()));
            }
            push_opt(&mut pairs, "depth", &self.depth);
        }
        pairs
    }

    /// Writes the filter keys, preserving every unrelated parameter (plugin tabs, `details`, …).
    pub fn write(&self, params: &mut QueryParams) {
        for key in [
            QueryKey::RunAfterGte,
            QueryKey::RunAfterLte,
            QueryKey::State,
            QueryKey::RunType,
            QueryKey::RunIdPattern,
            QueryKey::TriggeringUserNamePattern,
            QueryKey::StartDateGte,
            QueryKey::StartDateLte,
            QueryKey::EndDateGte,
            QueryKey::EndDateLte,
        ] {
            params.remove(key);
        }
        if let Some(value) = &self.run_after_gte {
            params.set(QueryKey::RunAfterGte, value.clone());
        }
        if let Some(value) = &self.run_after_lte {
            params.set(QueryKey::RunAfterLte, value.clone());
        }
        if let Some(value) = &self.state {
            params.set(QueryKey::State, value.clone());
        }
        if let Some(value) = &self.run_type {
            params.set(QueryKey::RunType, value.clone());
        }
        if let Some(value) = &self.run_id {
            params.set(QueryKey::RunIdPattern, value.clone());
        }
        if let Some(value) = &self.triggering_user {
            params.set(QueryKey::TriggeringUserNamePattern, value.clone());
        }
        for (key, value) in [
            (QueryKey::StartDateGte, &self.start_date_gte),
            (QueryKey::StartDateLte, &self.start_date_lte),
            (QueryKey::EndDateGte, &self.end_date_gte),
            (QueryKey::EndDateLte, &self.end_date_lte),
        ] {
            if let Some(value) = value {
                params.set(key, value.clone());
            }
        }
        params.set_advanced_search(RUN_ID_SEARCH_KEY, self.run_id_advanced);
        params.set_advanced_search(TRIGGERING_USER_SEARCH_KEY, self.triggering_user_advanced);
        for key in ["root", "upstream", "downstream", "depth", "mode"] {
            params.remove_raw(key);
        }
        if let Some(root) = &self.root {
            params.set_raw("root", root.clone());
        }
        if self.upstream {
            params.set_raw("upstream", "true");
        }
        if self.downstream {
            params.set_raw("downstream", "true");
        }
        if let Some(depth) = &self.depth {
            params.set_raw("depth", depth.clone());
        }
        if let Some(mode) = &self.mode {
            params.set_raw("mode", mode.clone());
        }
    }
}

/// The transient grid offset (0 when absent or malformed).
pub fn read_offset(params: &QueryParams) -> usize {
    params
        .get(QueryKey::Offset)
        .and_then(|value| value.parse().ok())
        .unwrap_or(0)
}

/// Writes `offset`, deleting it at the first page so a reset URL stays clean.
pub fn write_offset(params: &mut QueryParams, offset: usize) {
    if offset == 0 {
        params.remove(QueryKey::Offset);
    } else {
        params.set(QueryKey::Offset, offset.to_string());
    }
}

/// Adds `key` when the filter has a value; keeps the pairs in the query-string order the tests pin.
fn push_opt(pairs: &mut Vec<(String, String)>, key: &str, value: &Option<String>) {
    if let Some(value) = value {
        pairs.push((key.to_string(), value.clone()));
    }
}

/// Reads the request query: the server request URI or `window.location.search`.
pub fn current_query() -> QueryParams {
    QueryParams::parse(&raw_query())
}

#[cfg(feature = "server")]
fn raw_query() -> String {
    dioxus::fullstack::FullstackContext::current()
        .and_then(|context| context.parts_mut().uri.query().map(str::to_string))
        .unwrap_or_default()
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
fn raw_query() -> String {
    web_sys::window()
        .and_then(|window| window.location().search().ok())
        .unwrap_or_default()
}

#[cfg(not(any(feature = "server", all(feature = "web", target_arch = "wasm32"))))]
fn raw_query() -> String {
    String::new()
}

/// Rewrites the address bar without a navigation. Filters, the offset and the collapse state use
/// `replace`, like the React layout's `setSearchParams(..., { replace: true })`.
#[cfg(all(feature = "web", target_arch = "wasm32"))]
pub fn replace_url(path: &str, params: &QueryParams) {
    let query = params.to_query_string();
    let url = if query.is_empty() {
        path.to_string()
    } else {
        format!("{path}?{query}")
    };
    if let Some(window) = web_sys::window()
        && let Ok(history) = window.history()
    {
        let _ = history.replace_state_with_url(
            &wasm_bindgen::JsValue::NULL,
            "",
            Some(&airflow_ui_api::with_base(&url)),
        );
    }
}

#[cfg(not(all(feature = "web", target_arch = "wasm32")))]
pub fn replace_url(path: &str, params: &QueryParams) {
    let _ = (path, params);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_filter_keys_and_the_advanced_choices() {
        let params = QueryParams::parse(
            "run_after_gte=2026-01-01T00%3A00%3A00Z&run_after_lte=2026-02-01T00%3A00%3A00Z&state=failed&run_type=manual&run_id_pattern=etl&triggering_user_name_pattern=alice&advanced_search=run_id_pattern&advanced_search=-triggering_user_name_pattern",
        );
        let filters = DetailFilters::read(&params);
        assert_eq!(
            filters.run_after_gte.as_deref(),
            Some("2026-01-01T00:00:00Z")
        );
        assert_eq!(filters.state.as_deref(), Some("failed"));
        assert_eq!(filters.run_type.as_deref(), Some("manual"));
        assert_eq!(filters.run_id.as_deref(), Some("etl"));
        assert!(filters.run_id_advanced);
        assert_eq!(filters.triggering_user.as_deref(), Some("alice"));
        assert!(!filters.triggering_user_advanced);
    }

    #[test]
    fn the_api_pairs_switch_prefix_and_substring() {
        let filters = DetailFilters {
            run_id: Some("etl".into()),
            triggering_user: Some("ali".into()),
            ..Default::default()
        };
        let pairs = filters.pairs(false);
        assert!(pairs.contains(&("run_id_prefix_pattern".to_string(), "etl".to_string())));
        assert!(pairs.contains(&("triggering_user_prefix".to_string(), "ali".to_string())));
        let filters = DetailFilters {
            run_id_advanced: true,
            triggering_user_advanced: true,
            ..filters
        };
        let pairs = filters.pairs(false);
        assert!(pairs.contains(&("run_id_pattern".to_string(), "etl".to_string())));
        assert!(pairs.contains(&("triggering_user".to_string(), "ali".to_string())));
    }

    #[test]
    fn gantt_dates_only_join_the_gantt_reads() {
        let filters = DetailFilters {
            start_date_gte: Some("2026-01-01".into()),
            end_date_lte: Some("2026-01-02".into()),
            ..Default::default()
        };
        assert!(filters.pairs(false).is_empty());
        let pairs = filters.pairs(true);
        assert!(pairs.contains(&("start_date_gte".to_string(), "2026-01-01".to_string())));
        assert!(pairs.contains(&("end_date_lte".to_string(), "2026-01-02".to_string())));
        assert_eq!(
            filters.gantt_date_query(),
            "start_date_gte=2026-01-01&end_date_lte=2026-01-02"
        );
        assert!(DetailFilters::default().gantt_date_query().is_empty());
    }

    #[test]
    fn writing_preserves_unrelated_parameters_and_records_both_advanced_choices() {
        let mut params = QueryParams::parse("details=1&plugin=review&advanced_search=pools");
        let filters = DetailFilters {
            state: Some("success".into()),
            run_id: Some("etl".into()),
            run_id_advanced: true,
            ..Default::default()
        };
        filters.write(&mut params);
        let query = params.to_query_string();
        assert!(query.contains("details=1"));
        assert!(query.contains("plugin=review"));
        assert!(query.contains("state=success"));
        assert!(query.contains("run_id_pattern=etl"));
        assert!(query.contains("advanced_search=pools"));
        assert!(query.contains("advanced_search=run_id_pattern"));
        assert!(query.contains("advanced_search=-triggering_user_name_pattern"));

        let cleared = DetailFilters::default();
        cleared.write(&mut params);
        let query = params.to_query_string();
        assert!(!query.contains("state="));
        assert!(!query.contains("run_id_pattern="));
        assert!(query.contains("details=1"));
    }

    #[test]
    fn offset_round_trips_and_disappears_at_zero() {
        let params = QueryParams::parse("offset=30");
        assert_eq!(read_offset(&params), 30);
        assert_eq!(read_offset(&QueryParams::parse("offset=abc")), 0);
        let mut params = params;
        write_offset(&mut params, 0);
        assert_eq!(params.to_query_string(), "");
        write_offset(&mut params, 10);
        assert_eq!(params.to_query_string(), "offset=10");
    }
}
