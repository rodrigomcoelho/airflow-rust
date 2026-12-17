//! URL-backed state for the Variables page.
//!
//! Ports `pages/Variables/Variables.tsx:149-260` on top of the kit's `TableUrlState`: the page
//! defaults to 30 rows sorted by `key`, `offset` is the page index, `limit` the page size,
//! `sort` the single table sort, `name_pattern` the search box, and `advanced_search=variables`
//! the repeated match-anywhere switch. The API query is built separately
//! (`variable_key_pattern` vs `variable_key_prefix_pattern`), exactly like `useAdvancedSearch`,
//! and `value` maps to the model attribute `_val` (`Variables.tsx:166-168`).
//!
//! TODO(FND-19): this file reads the raw query once per mount because `routes.rs` has no query
//! variant; the url-contract unit will own the isomorphic query reader and the history writer.

use airflow_ui_api::{QueryKey, QueryParams, Sort, TableState};

use crate::data::QueryKey as CacheKey;
use crate::data::operations::VARIABLE_LIST;

/// The advanced-search key of the variable search bar (`useAdvancedSearch("variables")`).
pub const ADVANCED_SEARCH_KEY: &str = "variables";
/// `useTableURLState({pagination: {pageIndex: 0, pageSize: 30}})` (`Variables.tsx:159-162`).
pub const DEFAULT_PAGE_SIZE: usize = 30;
/// The page path used by the persisted table sort.
const PAGE_NAME: &str = "/variables";

/// The state the page reads from and writes to the URL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct VariablesUrlState {
    pub page_index: usize,
    pub page_size: usize,
    pub sorting: Vec<Sort>,
    pub search: String,
    pub advanced: bool,
}

impl VariablesUrlState {
    /// `useTableURLState` plus the page's search and advanced-search readings.
    pub(crate) fn read(params: &QueryParams) -> Self {
        let table_state =
            table_url_state().read(params, PAGE_NAME, &airflow_ui_api::MemoryStorage::new());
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

    /// The `/ui/api/variables` query and its cache key: always `limit`/`offset`/`order_by`, the
    /// key filter only when set. `variable_key_prefix_pattern` is API-only, so it is built as a
    /// raw pair instead of a `QueryKey` (the URL contract carries `name_pattern`).
    pub(crate) fn api_query(&self) -> (CacheKey, String) {
        let mut pairs = vec![
            ("limit".to_string(), self.page_size.to_string()),
            (
                "offset".to_string(),
                (self.page_index.saturating_mul(self.page_size)).to_string(),
            ),
            ("order_by".to_string(), self.order_by()),
        ];
        if !self.search.is_empty() {
            pairs.push((
                if self.advanced {
                    "variable_key_pattern".to_string()
                } else {
                    "variable_key_prefix_pattern".to_string()
                },
                self.search.clone(),
            ));
        }
        let key = CacheKey::new(VARIABLE_LIST).params(pairs.clone());
        let query = form_urlencoded::Serializer::new(String::new())
            .extend_pairs(pairs)
            .finish();
        (key, query)
    }

    /// `orderBy` (`Variables.tsx:166-168`): the first sort with `value` mapped to `_val`, and
    /// `-key` when the user cleared the sort.
    fn order_by(&self) -> String {
        match self.sorting.first() {
            Some(sort) => format!(
                "{}{}",
                if sort.desc { "-" } else { "" },
                if sort.id == "value" { "_val" } else { &sort.id }
            ),
            None => "-key".to_string(),
        }
    }

    /// `stateToSearchParams` plus the page's own keys, preserving unrelated parameters.
    pub(crate) fn write(&self, url: &mut QueryParams) {
        let mut table = url.table_state(DEFAULT_PAGE_SIZE);
        table.page_index = self.page_index;
        table.page_size = self.page_size;
        table.sorting = self.sorting.clone();
        table_url_state().write(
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

/// The `TableUrlState` the page reads and writes (`Variables.tsx:159-162`).
pub(crate) fn table_url_state() -> airflow_ui_kit::TableUrlState {
    airflow_ui_kit::TableUrlState::new(DEFAULT_PAGE_SIZE).with_default_sorting(vec![Sort {
        id: "key".to_string(),
        desc: false,
    }])
}

/// Builds the query the search box, the table header, the pager and `TableUrlState` write back.
pub(crate) fn page_url(state: &VariablesUrlState, existing: &QueryParams) -> QueryParams {
    let mut url = existing.clone();
    state.write(&mut url);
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
/// behavior of `useTableURLState`.
pub(crate) fn replace_url(params: &QueryParams) {
    write_history(params, false);
}

/// Adds a history entry, the default `setSearchParams(...)` used by `handleSearchChange` and the
/// advanced-search toggle.
pub(crate) fn push_url(params: &QueryParams) {
    write_history(params, true);
}

fn write_history(params: &QueryParams, push: bool) {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        let query = params.to_query_string();
        let url = if query.is_empty() {
            "/variables".to_string()
        } else {
            format!("/variables?{query}")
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
            "offset=2&limit=25&sort=-key&name_pattern=ui&advanced_search=variables",
        );
        let state = VariablesUrlState::read(&params);
        assert_eq!(state.page_index, 2);
        assert_eq!(state.page_size, 25);
        assert_eq!(
            state.sorting,
            [Sort {
                id: "key".to_string(),
                desc: true
            }]
        );
        assert_eq!(state.search, "ui");
        assert!(state.advanced);

        // `limit` without `offset` is ignored, like `searchParamsToState`.
        let state = VariablesUrlState::read(&QueryParams::parse("limit=10"));
        assert_eq!(state.page_index, 0);
        assert_eq!(state.page_size, DEFAULT_PAGE_SIZE);
        assert_eq!(
            state.sorting,
            [Sort {
                id: "key".to_string(),
                desc: false
            }]
        );
    }

    #[test]
    fn the_api_query_uses_the_pattern_switch_and_maps_value() {
        let mut state = VariablesUrlState::read(&QueryParams::new());
        state.search = "ui".to_string();
        let (key, query) = state.api_query();
        assert_eq!(
            query,
            "limit=30&offset=0&order_by=key&variable_key_prefix_pattern=ui"
        );
        assert!(key.url().contains("variable_key_prefix_pattern=ui"));
        state.advanced = true;
        let (key, query) = state.api_query();
        assert_eq!(
            query,
            "limit=30&offset=0&order_by=key&variable_key_pattern=ui"
        );
        assert!(key.url().contains("variable_key_pattern=ui"));

        state.sorting = vec![Sort {
            id: "value".to_string(),
            desc: true,
        }];
        state.page_index = 1;
        let (_, query) = state.api_query();
        assert_eq!(
            query,
            "limit=30&offset=30&order_by=-_val&variable_key_pattern=ui"
        );

        state.sorting.clear();
        let (_, query) = state.api_query();
        assert_eq!(
            query,
            "limit=30&offset=30&order_by=-key&variable_key_pattern=ui"
        );
    }

    #[test]
    fn writes_the_react_keys_and_drops_default_offset() {
        let mut state = VariablesUrlState::read(&QueryParams::new());
        state.page_index = 1;
        state.search = "var".to_string();
        state.advanced = true;
        state.sorting = vec![Sort {
            id: "value".to_string(),
            desc: true,
        }];
        let url = page_url(&state, &QueryParams::parse("unrelated=1"));
        let pairs: Vec<(String, String)> = url
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        assert!(pairs.contains(&("unrelated".to_string(), "1".to_string())));
        assert!(pairs.contains(&("offset".to_string(), "1".to_string())));
        assert!(pairs.contains(&("sort".to_string(), "-value".to_string())));
        assert!(pairs.contains(&("name_pattern".to_string(), "var".to_string())));
        assert!(pairs.contains(&("advanced_search".to_string(), "variables".to_string())));

        let default = VariablesUrlState::read(&QueryParams::new());
        let url = page_url(&default, &QueryParams::new());
        // `stateToSearchParams` always emits the current sorts, even the default one.
        assert_eq!(url.to_query_string(), "sort=key");
    }
}
