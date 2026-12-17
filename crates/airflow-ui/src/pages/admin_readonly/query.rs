//! URL-backed state shared by the read-only admin pages (`/plugins`, `/providers`).
//!
//! Ports `components/DataTable/useTableUrlState.ts`: `offset` is the page index, `limit` the page
//! size and `sort` the multi-sort. The same as the Pools page, this file reads the raw query once
//! per mount because `routes.rs` has no query variant (TODO FND-19).

use airflow_ui_api::{MemoryStorage, QueryParams, TableState};
use airflow_ui_kit::TableUrlState;

/// One table's URL state, read and written with the page's default page size.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ListUrlState {
    pub table: TableState,
}

impl ListUrlState {
    /// `useTableURLState`: URL pagination/sorting, falling back to the page defaults.
    pub(crate) fn read(params: &QueryParams, page_size: usize, page_name: &str) -> Self {
        let table = TableUrlState::new(page_size).read(params, page_name, &MemoryStorage::new());
        Self { table }
    }

    /// `stateToSearchParams` plus the localStorage sort mirror.
    pub(crate) fn write(&self, url: &mut QueryParams, default_page_size: usize, page_name: &str) {
        TableUrlState::new(default_page_size).write(
            url,
            &self.table,
            page_name,
            &mut MemoryStorage::new(),
        );
    }

    /// The `/ui/api/*` page parameters: always `limit` and `offset`.
    pub(crate) fn api_pairs(&self) -> Vec<(String, String)> {
        vec![
            ("limit".to_string(), self.table.page_size.to_string()),
            (
                "offset".to_string(),
                self.table
                    .page_index
                    .saturating_mul(self.table.page_size)
                    .to_string(),
            ),
        ]
    }
}

/// Parses `limit`/`offset` from a server function's query string. The metadata child clamps the
/// limit to `[api] maximum_page_limit`, like the reference routes.
#[cfg(any(feature = "server", test))]
pub(crate) fn parse_page(query: &str) -> Result<(Option<i64>, Option<i64>), String> {
    let params = QueryParams::parse(query);
    let page = |name: &str| -> Result<Option<i64>, String> {
        match params.get_raw(name) {
            None => Ok(None),
            Some(value) => match value.parse::<i64>() {
                Ok(value) if value >= 0 => Ok(Some(value)),
                _ => Err(format!(
                    "Input should be a valid integer greater than or equal to 0: {name}={value}"
                )),
            },
        }
    };
    Ok((page("limit")?, page("offset")?))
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

/// Rewrites the address bar without a navigation, like `setSearchParams(..., { replace: true })`.
pub(crate) fn replace_url(path: &str, params: &QueryParams) {
    write_history(path, params, false);
}

/// Adds a history entry, the default `setSearchParams(...)`.
pub(crate) fn push_url(path: &str, params: &QueryParams) {
    write_history(path, params, true);
}

fn write_history(path: &str, params: &QueryParams, push: bool) {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        let query = params.to_query_string();
        let url = if query.is_empty() {
            path.to_string()
        } else {
            format!("{path}?{query}")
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
    let _ = (path, params, push);
}

/// The `(path, query)` pair a table page sends to its server function.
pub(crate) fn api_query(pairs: &[(String, String)]) -> String {
    form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs.iter().map(|(key, value)| (key, value)))
        .finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_and_writes_the_react_table_keys() {
        let params = QueryParams::parse("offset=2&limit=25&sort=-name");
        let state = ListUrlState::read(&params, 50, "/plugins");
        assert_eq!(state.table.page_index, 2);
        assert_eq!(state.table.page_size, 25);
        assert_eq!(
            state.api_pairs(),
            [
                ("limit".into(), "25".into()),
                ("offset".into(), "50".into())
            ]
        );

        let mut url = QueryParams::parse("unrelated=1");
        let mut next = ListUrlState::read(&QueryParams::new(), 50, "/plugins");
        next.table.page_index = 1;
        next.write(&mut url, 50, "/plugins");
        assert_eq!(url.get_raw("offset"), Some("1"));
        assert_eq!(url.get_raw("unrelated"), Some("1"));
        assert!(!url.contains(airflow_ui_api::QueryKey::Limit));
    }

    #[test]
    fn parse_page_rejects_negative_numbers() {
        assert_eq!(
            parse_page("limit=25&offset=50").unwrap(),
            (Some(25), Some(50))
        );
        assert_eq!(parse_page("").unwrap(), (None, None));
        assert!(parse_page("limit=-1").is_err());
    }

    #[test]
    fn the_api_query_keeps_both_parameters() {
        assert_eq!(
            api_query(&[("limit".into(), "50".into()), ("offset".into(), "0".into())]),
            "limit=50&offset=0"
        );
    }
}
