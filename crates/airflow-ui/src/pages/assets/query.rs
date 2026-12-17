//! URL-backed state for the assets page.
//!
//! Ports `pages/AssetsList/AssetsList.tsx:118-205`: the table URL state (`offset`, `limit`,
//! repeated `sort`), the search box (`name_pattern`), the four filter-bar keys (`dag_id`,
//! `group_pattern`, `has_events`, `last_asset_event_timestamp_gte/_lte`) and the two
//! `advanced_search` entries the page owns (`assets` for the search box, `group_pattern` for the
//! group pill).
//!
//! `handleSearchChange`/`handleFiltersChange` reset `offset` and keep the other filters; the API
//! query is rebuilt from the state so the pattern/prefix switch happens in one place.

use airflow_ui_api::{QueryKey, QueryParams, Sort, TableState};
use airflow_ui_kit::TableUrlState;

use crate::data::QueryKey as CacheKey;
use crate::data::operations::ASSET_LIST;

/// The advanced-search key of the page search bar (`useAdvancedSearch("assets")`).
pub const ADVANCED_SEARCH_KEY: &str = "assets";
/// The advanced-search key of the group pill (`useAdvancedSearchArg({storageKey: GROUP_PATTERN})`).
pub const GROUP_ADVANCED_SEARCH_KEY: &str = "group_pattern";
/// The page path used by the persisted table sort.
const PAGE_NAME: &str = "/assets";
/// `orderBy` when the table has no sort (`AssetsList.tsx:131-133`).
const DEFAULT_ORDER: &str = "-last_asset_event_timestamp";

/// The state the page reads from and writes to the URL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AssetsUrlState {
    pub page_index: usize,
    pub page_size: usize,
    pub sorting: Vec<Sort>,
    pub search: String,
    pub search_advanced: bool,
    pub dag_id: Option<String>,
    pub group: String,
    pub group_advanced: bool,
    pub has_events: Option<bool>,
    pub last_event_gte: Option<String>,
    pub last_event_lte: Option<String>,
}

impl AssetsUrlState {
    /// `useTableURLState` plus the page's search and filter readings.
    pub(crate) fn read(params: &QueryParams, default_page_size: usize) -> Self {
        let table_state: TableState = TableUrlState::new(default_page_size).read(
            params,
            PAGE_NAME,
            &airflow_ui_api::MemoryStorage::new(),
        );
        Self {
            page_index: table_state.page_index,
            page_size: table_state.page_size,
            sorting: table_state.sorting,
            search: params
                .get(QueryKey::NamePattern)
                .unwrap_or_default()
                .to_string(),
            search_advanced: params.advanced_search(ADVANCED_SEARCH_KEY).unwrap_or(false),
            dag_id: params
                .get(QueryKey::DagId)
                .filter(|value| !value.is_empty())
                .map(str::to_string),
            group: params
                .get(QueryKey::GroupPattern)
                .unwrap_or_default()
                .to_string(),
            group_advanced: params
                .advanced_search(GROUP_ADVANCED_SEARCH_KEY)
                .unwrap_or(false),
            has_events: match params.get(QueryKey::HasEvents) {
                Some("true") => Some(true),
                Some("false") => Some(false),
                _ => None,
            },
            last_event_gte: non_empty(params.get(QueryKey::LastAssetEventTimestampGte)),
            last_event_lte: non_empty(params.get(QueryKey::LastAssetEventTimestampLte)),
        }
    }

    /// The table state the DataTable renders and reports.
    pub(crate) fn table_state(&self) -> TableState {
        TableState {
            page_index: self.page_index,
            page_size: self.page_size,
            cursor: None,
            sorting: self.sorting.clone(),
        }
    }

    /// `stateToSearchParams` plus the page's own keys, preserving unrelated parameters.
    pub(crate) fn write(&self, url: &mut QueryParams, defaults: usize) {
        TableUrlState::new(defaults).write(
            url,
            &self.table_state(),
            PAGE_NAME,
            &mut airflow_ui_api::MemoryStorage::new(),
        );
        write_or_remove(url, QueryKey::NamePattern, &self.search);
        write_or_remove(
            url,
            QueryKey::DagId,
            self.dag_id.as_deref().unwrap_or_default(),
        );
        write_or_remove(url, QueryKey::GroupPattern, &self.group);
        match self.has_events {
            Some(value) => url.set(QueryKey::HasEvents, if value { "true" } else { "false" }),
            None => url.remove(QueryKey::HasEvents),
        }
        write_optional(
            url,
            QueryKey::LastAssetEventTimestampGte,
            self.last_event_gte.as_deref(),
        );
        write_optional(
            url,
            QueryKey::LastAssetEventTimestampLte,
            self.last_event_lte.as_deref(),
        );
        // Only explicit "on" entries are written; leaving a toggle absent keeps the recipient's
        // stored/default choice (`useUrlOrStoredState`). Other searchbars' entries are kept.
        set_advanced_search(url, ADVANCED_SEARCH_KEY, self.search_advanced);
        set_advanced_search(url, GROUP_ADVANCED_SEARCH_KEY, self.group_advanced);
    }

    /// The `/ui/api/assets` query and its cache key: pagination, the order (last event by
    /// default), the search pattern switch and the four filters.
    pub(crate) fn api_query(&self) -> (CacheKey, String) {
        let order_by = self
            .sorting
            .first()
            .map(|sort| format!("{}{}", if sort.desc { "-" } else { "" }, sort.id))
            .unwrap_or_else(|| DEFAULT_ORDER.to_string());
        let mut pairs = vec![
            ("limit".to_string(), self.page_size.to_string()),
            (
                "offset".to_string(),
                (self.page_index.saturating_mul(self.page_size)).to_string(),
            ),
            ("order_by".to_string(), order_by),
        ];
        if !self.search.is_empty() {
            pairs.push((
                if self.search_advanced {
                    "name_pattern".to_string()
                } else {
                    "name_prefix_pattern".to_string()
                },
                self.search.clone(),
            ));
        }
        if let Some(dag_id) = self.dag_id.as_deref().filter(|value| !value.is_empty()) {
            pairs.push(("dag_ids".to_string(), dag_id.to_string()));
        }
        if !self.group.is_empty() {
            pairs.push((
                if self.group_advanced {
                    "group_pattern".to_string()
                } else {
                    "group_prefix_pattern".to_string()
                },
                self.group.clone(),
            ));
        }
        if let Some(has_events) = self.has_events {
            pairs.push((
                "has_events".to_string(),
                if has_events { "true" } else { "false" }.to_string(),
            ));
        }
        if let Some(value) = &self.last_event_gte {
            pairs.push(("last_asset_event_timestamp_gte".to_string(), value.clone()));
        }
        if let Some(value) = &self.last_event_lte {
            pairs.push(("last_asset_event_timestamp_lte".to_string(), value.clone()));
        }
        let key = CacheKey::new(ASSET_LIST).params(pairs.clone());
        let query = form_urlencoded::Serializer::new(String::new())
            .extend_pairs(pairs)
            .finish();
        (key, query)
    }
}

fn non_empty(value: Option<&str>) -> Option<String> {
    value.filter(|value| !value.is_empty()).map(str::to_string)
}

fn write_or_remove(url: &mut QueryParams, key: QueryKey, value: &str) {
    if value.is_empty() {
        url.remove(key);
    } else {
        url.set(key, value.to_string());
    }
}

fn write_optional(url: &mut QueryParams, key: QueryKey, value: Option<&str>) {
    match value.filter(|value| !value.is_empty()) {
        Some(value) => url.set(key, value.to_string()),
        None => url.remove(key),
    }
}

/// `useUrlOrStoredState.writeParams`: keep the other searchbars' entries, replace this one.
fn set_advanced_search(url: &mut QueryParams, key: &str, enabled: bool) {
    let retained: Vec<String> = url
        .get_all(QueryKey::AdvancedSearch)
        .into_iter()
        .map(str::to_string)
        .filter(|value| {
            let value = value.trim_start_matches('-');
            value != key
        })
        .collect();
    url.remove(QueryKey::AdvancedSearch);
    for value in retained {
        url.append(QueryKey::AdvancedSearch, value);
    }
    if enabled {
        url.append(QueryKey::AdvancedSearch, key);
    }
}

/// Builds the query the search box, filter bar, pager and sort write back.
pub(crate) fn page_url(
    state: &AssetsUrlState,
    default_page_size: usize,
    existing: &QueryParams,
) -> QueryParams {
    let mut url = existing.clone();
    state.write(&mut url, default_page_size);
    url
}

/// Reads the request query: the server request URI or `window.location.search`.
pub(crate) fn current_query() -> QueryParams {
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

/// Rewrites the address bar without a navigation (`setSearchParams(..., { replace: true })`).
pub(crate) fn replace_url(params: &QueryParams) {
    write_history(params, false);
}

/// Adds a history entry, used by the search box and the filter bar.
pub(crate) fn push_url(params: &QueryParams) {
    write_history(params, true);
}

fn write_history(params: &QueryParams, push: bool) {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        let query = params.to_query_string();
        let url = if query.is_empty() {
            "/assets".to_string()
        } else {
            format!("/assets?{query}")
        };
        if let Some(window) = web_sys::window()
            && let Ok(history) = window.history()
        {
            let state = &wasm_bindgen::JsValue::NULL;
            let _ = if push {
                history.push_state_with_url(state, "", Some(&airflow_ui_api::with_base(&url)))
            } else {
                history.replace_state_with_url(state, "", Some(&airflow_ui_api::with_base(&url)))
            };
        }
    }
    #[cfg(not(all(feature = "web", target_arch = "wasm32")))]
    let _ = (params, push);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_url_like_the_react_page() {
        let params = QueryParams::parse(
            "offset=2&limit=25&sort=-group&name_pattern=raw&advanced_search=assets\
             &dag_id=producer&group_pattern=ui&advanced_search=group_pattern\
             &has_events=false&last_asset_event_timestamp_gte=2026-01-15T06%3A00%3A00Z",
        );
        let state = AssetsUrlState::read(&params, 50);
        assert_eq!(state.page_index, 2);
        assert_eq!(state.page_size, 25);
        assert_eq!(
            state.sorting,
            [Sort {
                id: "group".to_string(),
                desc: true
            }]
        );
        assert_eq!(state.search, "raw");
        assert!(state.search_advanced);
        assert_eq!(state.dag_id.as_deref(), Some("producer"));
        assert_eq!(state.group, "ui");
        assert!(state.group_advanced);
        assert_eq!(state.has_events, Some(false));
        assert_eq!(
            state.last_event_gte.as_deref(),
            Some("2026-01-15T06:00:00Z")
        );
        assert_eq!(state.last_event_lte, None);

        // `limit` without `offset` is ignored, like `searchParamsToState`.
        let state = AssetsUrlState::read(&QueryParams::parse("limit=10&dag_id="), 50);
        assert_eq!(state.page_index, 0);
        assert_eq!(state.page_size, 50);
        assert_eq!(state.dag_id, None);
    }

    #[test]
    fn the_api_query_uses_the_default_order_and_pattern_switches() {
        let mut state = AssetsUrlState::read(&QueryParams::new(), 50);
        let (key, query) = state.api_query();
        assert_eq!(
            query,
            "limit=50&offset=0&order_by=-last_asset_event_timestamp"
        );
        assert!(key.url().contains("order_by=-last_asset_event_timestamp"));

        state.search = "raw".to_string();
        let (_, query) = state.api_query();
        assert!(query.contains("name_prefix_pattern=raw"));
        state.search_advanced = true;
        let (_, query) = state.api_query();
        assert!(query.contains("name_pattern=raw"));

        state.group = "ui".to_string();
        state.group_advanced = true;
        state.dag_id = Some("producer".to_string());
        state.has_events = Some(true);
        state.last_event_gte = Some("2026-01-15T06:00:00Z".to_string());
        let (_, query) = state.api_query();
        assert!(query.contains("group_pattern=ui"));
        assert!(query.contains("dag_ids=producer"));
        assert!(query.contains("has_events=true"));
        assert!(
            query.contains("last_asset_event_timestamp_gte=2026-01-15T06%3A00%3A00Z"),
            "{query}"
        );

        state.sorting = vec![Sort {
            id: "last_asset_event_timestamp".to_string(),
            desc: false,
        }];
        state.page_index = 1;
        let (_, query) = state.api_query();
        assert!(query.contains("offset=50&order_by=last_asset_event_timestamp"));
    }

    #[test]
    fn writes_the_react_keys_and_keeps_other_advanced_entries() {
        let mut state = AssetsUrlState::read(&QueryParams::new(), 50);
        state.page_index = 1;
        state.search = "asset".to_string();
        state.search_advanced = true;
        state.group = "ui".to_string();
        state.has_events = Some(false);
        state.dag_id = Some("d".to_string());
        let url = page_url(
            &state,
            50,
            &QueryParams::parse("advanced_search=-run_id&unrelated=1"),
        );
        let pairs: Vec<(String, String)> = url
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        assert!(pairs.contains(&("unrelated".to_string(), "1".to_string())));
        assert!(pairs.contains(&("offset".to_string(), "1".to_string())));
        assert!(!pairs.iter().any(|(key, _)| key == "limit"));
        assert!(pairs.contains(&("name_pattern".to_string(), "asset".to_string())));
        assert!(pairs.contains(&("dag_id".to_string(), "d".to_string())));
        assert!(pairs.contains(&("group_pattern".to_string(), "ui".to_string())));
        assert!(pairs.contains(&("has_events".to_string(), "false".to_string())));
        assert_eq!(url.get_all(QueryKey::AdvancedSearch), ["-run_id", "assets"]);
    }
}
