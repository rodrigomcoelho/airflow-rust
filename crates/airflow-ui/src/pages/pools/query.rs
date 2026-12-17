//! URL-backed state for the Pools page.
//!
//! Ports `pages/Pools/Pools.tsx:60-99` on top of the kit's `TableUrlState`: `offset` is the page
//! index, `limit` the page size, `sort` the one sort term of the A-Z/Z-A select, `name_pattern`
//! the search box, and `advanced_search` the repeated match-anywhere switch keyed by `pools`.
//! The API query is built separately (`pool_name_pattern` vs `pool_name_prefix_pattern`), exactly
//! like `useAdvancedSearch`.
//!
//! TODO(FND-19): this file reads the raw query once per mount because `routes.rs` has no query
//! variant; the url-contract unit will own the isomorphic query reader and the history writer.

use airflow_ui_api::{QueryKey, QueryParams, Sort, TableState};

use crate::data::QueryKey as CacheKey;
use crate::data::operations::POOL_LIST;

/// The advanced-search key of the pool search bar (`useAdvancedSearch("pools")`).
pub const ADVANCED_SEARCH_KEY: &str = "pools";
/// The page path used by the persisted table sort.
const PAGE_NAME: &str = "/pools";

/// The state the page reads from and writes to the URL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PoolsUrlState {
    pub page_index: usize,
    pub page_size: usize,
    pub sort_desc: bool,
    /// Whether the A-Z/Z-A select was touched. Upstream starts from the stored (empty) sorting and
    /// only writes `sort` after `handleSortChange`, so paging an unsorted list must not add one.
    pub sort_explicit: bool,
    pub search: String,
    pub advanced: bool,
}

impl PoolsUrlState {
    /// `useTableURLState` plus the page's search and advanced-search readings.
    pub(crate) fn read(params: &QueryParams, default_page_size: usize) -> Self {
        let table_state: TableState = crate::pages::pools::table_url_state(default_page_size).read(
            params,
            PAGE_NAME,
            &airflow_ui_api::MemoryStorage::new(),
        );
        let sorts = params.get_all(QueryKey::Sort);
        let sort_desc = sorts.first().is_some_and(|sort| sort.starts_with('-'));
        Self {
            page_index: table_state.page_index,
            page_size: table_state.page_size,
            sort_desc,
            sort_explicit: !sorts.is_empty(),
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
            sorting: vec![Sort {
                id: "name".to_string(),
                desc: self.sort_desc,
            }],
        }
    }

    /// The `/ui/api/pools` query and its cache key: always `limit`/`offset`/`order_by`, the name
    /// filter only when set. `pool_name_prefix_pattern` is API-only, so it is built as a raw pair
    /// instead of a `QueryKey` (the URL contract carries `name_pattern`).
    pub(crate) fn api_query(&self) -> (CacheKey, String) {
        let mut pairs = vec![
            ("limit".to_string(), self.page_size.to_string()),
            (
                "offset".to_string(),
                (self.page_index.saturating_mul(self.page_size)).to_string(),
            ),
            (
                "order_by".to_string(),
                format!("{}name", if self.sort_desc { "-" } else { "" }),
            ),
        ];
        if !self.search.is_empty() {
            pairs.push((
                if self.advanced {
                    "pool_name_pattern".to_string()
                } else {
                    "pool_name_prefix_pattern".to_string()
                },
                self.search.clone(),
            ));
        }
        let key = CacheKey::new(POOL_LIST).params(pairs.clone());
        let query = form_urlencoded::Serializer::new(String::new())
            .extend_pairs(pairs)
            .finish();
        (key, query)
    }

    /// `stateToSearchParams` plus the page's own keys, preserving unrelated parameters.
    pub(crate) fn write(&self, url: &mut QueryParams, defaults: usize) {
        let mut table = url.table_state(defaults);
        table.page_index = self.page_index;
        table.page_size = self.page_size;
        table.sorting = if self.sort_explicit {
            vec![Sort {
                id: "name".to_string(),
                desc: self.sort_desc,
            }]
        } else {
            Vec::new()
        };
        crate::pages::pools::table_url_state(defaults).write(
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
}

/// Builds the query the search box, the sort select, the pager and `TableUrlState` write back.
///
/// Upstream deletes `offset` when the search changes, so the URL write starts from the current
/// `state` after `page_index` is reset by the caller.
pub(crate) fn page_url(
    state: &PoolsUrlState,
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

/// Adds a history entry, the default `setSearchParams(...)` used by `handleSearchChange` and the
/// advanced-search toggle. Paging and sorting replace instead.
pub(crate) fn push_url(params: &QueryParams) {
    write_history(params, true);
}

fn write_history(params: &QueryParams, push: bool) {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        let query = params.to_query_string();
        let url = if query.is_empty() {
            "/pools".to_string()
        } else {
            format!("/pools?{query}")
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
            "offset=2&limit=25&sort=-name&name_pattern=ui&advanced_search=pools",
        );
        let state = PoolsUrlState::read(&params, 50);
        assert_eq!(state.page_index, 2);
        assert_eq!(state.page_size, 25);
        assert!(state.sort_desc);
        assert_eq!(state.search, "ui");
        assert!(state.advanced);
        assert!(state.sort_explicit);

        // `limit` without `offset` is ignored, like `searchParamsToState`.
        let state = PoolsUrlState::read(&QueryParams::parse("limit=10"), 50);
        assert_eq!(state.page_index, 0);
        assert_eq!(state.page_size, 50);
        assert!(!state.sort_desc);
        assert!(!state.sort_explicit);
    }

    #[test]
    fn the_api_query_uses_the_pattern_switch() {
        let mut state = PoolsUrlState::read(&QueryParams::new(), 50);
        state.search = "ui".to_string();
        let (key, query) = state.api_query();
        assert_eq!(
            query,
            "limit=50&offset=0&order_by=name&pool_name_prefix_pattern=ui"
        );
        assert!(key.url().contains("pool_name_prefix_pattern=ui"));
        state.advanced = true;
        let (key, query) = state.api_query();
        assert_eq!(
            query,
            "limit=50&offset=0&order_by=name&pool_name_pattern=ui"
        );
        assert!(key.url().contains("pool_name_pattern=ui"));
        state.sort_desc = true;
        state.page_index = 1;
        let (_, query) = state.api_query();
        assert!(query.contains("offset=50&order_by=-name"));
    }

    #[test]
    fn writes_the_react_keys_and_drops_default_offset() {
        let mut state = PoolsUrlState::read(&QueryParams::new(), 50);
        state.page_index = 1;
        state.search = "pool".to_string();
        state.advanced = true;
        state.sort_desc = true;
        state.sort_explicit = true;
        let url = page_url(&state, 50, &QueryParams::parse("unrelated=1"));
        let pairs: Vec<(String, String)> = url
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        assert!(pairs.contains(&("unrelated".to_string(), "1".to_string())));
        assert!(pairs.contains(&("offset".to_string(), "1".to_string())));
        assert!(!pairs.iter().any(|(key, _)| key == "limit"));
        assert!(pairs.contains(&("sort".to_string(), "-name".to_string())));
        assert!(pairs.contains(&("name_pattern".to_string(), "pool".to_string())));
        assert!(pairs.contains(&("advanced_search".to_string(), "pools".to_string())));

        state.page_index = 0;
        state.search.clear();
        state.advanced = false;
        let url = page_url(&state, 50, &QueryParams::new());
        assert_eq!(url.to_query_string(), "sort=-name");

        // Paging an untouched select keeps the URL free of `sort`, like `stateToSearchParams`
        // with an empty sorting state.
        let mut unsorted = PoolsUrlState::read(&QueryParams::new(), 50);
        unsorted.page_index = 1;
        let url = page_url(&unsorted, 50, &QueryParams::new());
        assert_eq!(url.to_query_string(), "offset=1");
    }
}
