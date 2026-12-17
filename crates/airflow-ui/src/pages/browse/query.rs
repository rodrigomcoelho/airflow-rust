//! URL helpers shared by the browse pages.
//!
//! The table state is the kit's `TableUrlState`; this module only reads the raw query once per
//! mount and rewrites the address bar, because `routes.rs` has no query variant (TODO FND-19).

use airflow_ui_api::{MemoryStorage, QueryParams, TableState};
use airflow_ui_kit::TableUrlState;

/// `useTableURLState`: URL pagination/sorting, falling back to the page defaults.
pub(crate) fn list_url_state(params: &QueryParams, page_size: usize, page: &str) -> TableState {
    TableUrlState::new(page_size).read(params, page, &MemoryStorage::new())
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

/// Writes the table state into `url` with the page's default size.
pub(crate) fn write_table(url: &mut QueryParams, table: &TableState, page_size: usize, page: &str) {
    TableUrlState::new(page_size).write(url, table, page, &mut MemoryStorage::new());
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
    use airflow_ui_api::{QueryKey, Sort};

    #[test]
    fn reads_and_writes_the_react_table_keys() {
        let params = QueryParams::parse("offset=2&limit=25&sort=-when");
        let table = list_url_state(&params, 50, "/events");
        assert_eq!(table.page_index, 2);
        assert_eq!(table.page_size, 25);
        assert_eq!(
            table.sorting,
            [Sort {
                id: "when".into(),
                desc: true
            }]
        );

        let mut url = QueryParams::parse("dag_id=canary");
        write_table(&mut url, &table, 50, "/events");
        assert_eq!(url.get_raw("offset"), Some("2"));
        assert_eq!(url.get_raw("limit"), Some("25"));
        assert_eq!(url.get_raw("sort"), Some("-when"));
        assert_eq!(url.get_raw("dag_id"), Some("canary"));
        assert_eq!(url.get(QueryKey::Sort), Some("-when"));
    }

    #[test]
    fn the_api_query_keeps_every_pair() {
        assert_eq!(
            api_query(&[("limit".into(), "50".into()), ("offset".into(), "0".into())]),
            "limit=50&offset=0"
        );
    }
}
