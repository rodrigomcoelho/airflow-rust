//! URL-backed state for the Connections page.
//!
//! Ports `pages/Connections/Connections.tsx:150-195` on top of the kit's `TableUrlState`:
//! `offset` is the page index, `limit` the page size, `sort` the first sort term, `name_pattern`
//! the search box, and `advanced_search` the repeated match-anywhere switch keyed by
//! `connections`. The API query is built separately (`connection_id_pattern` vs
//! `connection_id_prefix_pattern`), exactly like `useAdvancedSearchArg`.

use airflow_ui_api::{QueryKey, QueryParams, Sort, TableState};
use airflow_ui_kit::TableUrlState;

use crate::data::QueryKey as CacheKey;
use crate::data::operations::CONNECTION_LIST;

/// The advanced-search key of the connection search bar (`useAdvancedSearch("connections")`).
pub const ADVANCED_SEARCH_KEY: &str = "connections";
/// The page path used by the persisted table sort.
const PAGE_NAME: &str = "/connections";

/// The state the page reads from and writes to the URL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ConnectionsUrlState {
    pub page_index: usize,
    pub page_size: usize,
    pub sorting: Vec<Sort>,
    pub search: String,
    pub advanced: bool,
}

impl ConnectionsUrlState {
    /// `useTableURLState` plus the page's search and advanced-search readings.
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
            advanced: params.advanced_search(ADVANCED_SEARCH_KEY).unwrap_or(false),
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
        let mut table = self.table_state();
        table.page_index = self.page_index;
        table.page_size = self.page_size;
        TableUrlState::new(defaults).write(
            url,
            &table,
            PAGE_NAME,
            &mut airflow_ui_api::MemoryStorage::new(),
        );
        if self.search.is_empty() {
            url.remove(QueryKey::NamePattern);
        } else {
            url.set(QueryKey::NamePattern, self.search.clone());
        }
        // The advanced toggle only writes its own entry; leaving it absent keeps the recipient's
        // localStorage default (`useUrlOrStoredState`).
        let retained: Vec<String> = url
            .get_all(QueryKey::AdvancedSearch)
            .into_iter()
            .filter(|value| {
                let value = value.trim_start_matches('-');
                value != ADVANCED_SEARCH_KEY
            })
            .map(str::to_string)
            .collect();
        url.remove(QueryKey::AdvancedSearch);
        for value in retained {
            url.append(QueryKey::AdvancedSearch, value);
        }
        if self.advanced {
            url.append(QueryKey::AdvancedSearch, ADVANCED_SEARCH_KEY);
        }
    }

    /// The `/ui/api/connections` query and its cache key: `limit`/`offset`/`order_by` plus the
    /// id filter. `order_by` falls back to `connection_id` when the table is unsorted
    /// (`Connections.tsx:158-160`).
    pub(crate) fn api_query(&self) -> (CacheKey, String) {
        let order_by = self
            .sorting
            .first()
            .map(|sort| format!("{}{}", if sort.desc { "-" } else { "" }, sort.id))
            .unwrap_or_else(|| "connection_id".to_string());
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
                if self.advanced {
                    "connection_id_pattern".to_string()
                } else {
                    "connection_id_prefix_pattern".to_string()
                },
                self.search.clone(),
            ));
        }
        let key = CacheKey::new(CONNECTION_LIST).params(pairs.clone());
        let query = form_urlencoded::Serializer::new(String::new())
            .extend_pairs(pairs)
            .finish();
        (key, query)
    }
}

/// Builds the query the search box, the table pager/sort and `TableUrlState` write back.
///
/// Upstream deletes `offset` when the search changes, so the URL write starts from the current
/// `state` after `page_index` is reset by the caller.
pub(crate) fn page_url(
    state: &ConnectionsUrlState,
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

/// Rewrites the address bar without a navigation, the `setSearchParams(..., { replace: true })`
/// behavior of `useTableURLState`. Hydration and SSR keep rendering the same tree.
pub(crate) fn replace_url(params: &QueryParams) {
    write_history(params, false);
}

/// Adds a history entry, the default `setSearchParams(...)` used by `handleSearchChange`.
pub(crate) fn push_url(params: &QueryParams) {
    write_history(params, true);
}

fn write_history(params: &QueryParams, push: bool) {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        let query = params.to_query_string();
        let url = if query.is_empty() {
            "/connections".to_string()
        } else {
            format!("/connections?{query}")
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
            "offset=2&limit=25&sort=-conn_type&name_pattern=ui&advanced_search=connections",
        );
        let state = ConnectionsUrlState::read(&params, 50);
        assert_eq!(state.page_index, 2);
        assert_eq!(state.page_size, 25);
        assert_eq!(
            state.sorting,
            [Sort {
                id: "conn_type".to_string(),
                desc: true
            }]
        );
        assert_eq!(state.search, "ui");
        assert!(state.advanced);

        // `limit` without `offset` is ignored, like `searchParamsToState`.
        let state = ConnectionsUrlState::read(&QueryParams::parse("limit=10"), 50);
        assert_eq!(state.page_index, 0);
        assert_eq!(state.page_size, 50);
        assert!(state.sorting.is_empty());
    }

    #[test]
    fn the_api_query_uses_the_pattern_switch_and_default_order() {
        let mut state = ConnectionsUrlState::read(&QueryParams::new(), 50);
        let (key, query) = state.api_query();
        assert_eq!(query, "limit=50&offset=0&order_by=connection_id");
        assert!(key.url().contains("order_by=connection_id"));

        state.search = "ui".to_string();
        let (key, query) = state.api_query();
        assert_eq!(
            query,
            "limit=50&offset=0&order_by=connection_id&connection_id_prefix_pattern=ui"
        );
        assert!(key.url().contains("connection_id_prefix_pattern=ui"));
        state.advanced = true;
        let (_, query) = state.api_query();
        assert!(query.contains("connection_id_pattern=ui"));

        state.sorting = vec![Sort {
            id: "host".to_string(),
            desc: true,
        }];
        state.page_index = 1;
        let (_, query) = state.api_query();
        assert!(query.contains("offset=50&order_by=-host"));
    }

    #[test]
    fn writes_the_react_keys_and_drops_default_offset() {
        let mut state = ConnectionsUrlState::read(&QueryParams::new(), 50);
        state.page_index = 1;
        state.search = "conn".to_string();
        state.advanced = true;
        state.sorting = vec![Sort {
            id: "conn_type".to_string(),
            desc: false,
        }];
        let url = page_url(&state, 50, &QueryParams::parse("unrelated=1"));
        let pairs: Vec<(String, String)> = url
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        assert!(pairs.contains(&("unrelated".to_string(), "1".to_string())));
        assert!(pairs.contains(&("offset".to_string(), "1".to_string())));
        assert!(!pairs.iter().any(|(key, _)| key == "limit"));
        assert!(pairs.contains(&("sort".to_string(), "conn_type".to_string())));
        assert!(pairs.contains(&("name_pattern".to_string(), "conn".to_string())));
        assert!(pairs.contains(&("advanced_search".to_string(), "connections".to_string())));
    }
}
