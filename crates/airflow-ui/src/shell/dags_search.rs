//! Remembered Dag-list query shared by the sidebar, the Dags sub-nav and the page.
//!
//! Ports `context/dagsListSearch/DagsListSearchProvider.tsx` and
//! `layouts/Nav/DagsButton.tsx` (Apache Airflow 3.4.1). React keeps this in memory above the
//! routes; our links do full page loads between the two UIs, so the value is mirrored into
//! `sessionStorage` per tab. The 22-key localStorage contract is deliberately untouched.

use dioxus::prelude::*;

use airflow_ui_api::QueryParams;

/// The sessionStorage entry holding the Dag list's filters without paging/sorting position.
pub const DAGS_LIST_SEARCH_SESSION_KEY: &str = "dags_list_search";
/// The Dags list path.
pub const DAGS_PATH: &str = "/dags";

/// `removeListPosition`: the Dag list's query without `cursor`, `limit`, `offset` and `sort`.
pub fn dags_list_search_from_query(query: &str) -> String {
    let params = QueryParams::parse(query);
    airflow_ui_api::strip_dags_list_position(&params).to_query_string()
}

/// Whether a URL path is the Dags list (`/dags`, ignoring a trailing slash).
pub fn is_dags_list_path(path: &str) -> bool {
    let path = path.split(['?', '#']).next().unwrap_or(path);
    path.trim_end_matches('/') == DAGS_PATH
}

/// The `/dags?<filters>` destination for a remembered query.
pub fn dags_href(search: &str) -> String {
    if search.is_empty() {
        DAGS_PATH.to_string()
    } else {
        format!("{DAGS_PATH}?{search}")
    }
}

/// The stored query for this tab, or empty when storage is unavailable.
#[cfg(all(feature = "web", target_arch = "wasm32"))]
pub fn stored_dags_search() -> String {
    web_sys::window()
        .and_then(|window| window.session_storage().ok().flatten())
        .and_then(|storage| {
            storage
                .get_item(DAGS_LIST_SEARCH_SESSION_KEY)
                .ok()
                .flatten()
        })
        .unwrap_or_default()
}

/// The stored query for this tab, or empty when storage is unavailable.
#[cfg(not(all(feature = "web", target_arch = "wasm32")))]
pub fn stored_dags_search() -> String {
    String::new()
}

/// Mirrors the remembered query into `sessionStorage`; empty removes the entry.
pub fn persist_dags_search(search: &str) {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        if let Some(storage) =
            web_sys::window().and_then(|window| window.session_storage().ok().flatten())
        {
            if search.is_empty() {
                let _ = storage.remove_item(DAGS_LIST_SEARCH_SESSION_KEY);
            } else {
                let _ = storage.set_item(DAGS_LIST_SEARCH_SESSION_KEY, search);
            }
        }
    }
    #[cfg(not(all(feature = "web", target_arch = "wasm32")))]
    let _ = search;
}

/// The reactive remembered query. Copyable like the shell context.
#[derive(Clone, Copy)]
pub struct DagsListSearch {
    search: Signal<String>,
}

impl PartialEq for DagsListSearch {
    fn eq(&self, other: &Self) -> bool {
        self.get() == other.get()
    }
}

impl DagsListSearch {
    pub fn get(self) -> String {
        self.search.read().clone()
    }

    pub fn set(self, value: String) {
        let mut signal = self.search;
        if *signal.peek() != value {
            signal.set(value);
        }
    }

    pub fn href(self) -> String {
        dags_href(&self.get())
    }
}

pub fn provide_dags_list_search(initial: String) -> DagsListSearch {
    let search = use_signal(|| initial);
    use_context_provider(|| DagsListSearch { search })
}

pub fn try_dags_list_search() -> Option<DagsListSearch> {
    try_consume_context::<DagsListSearch>()
}

/// The remembered `/dags` href, or plain `/dags` outside a provider (tests, embedded shells).
pub fn remembered_dags_href() -> String {
    try_dags_list_search()
        .map(DagsListSearch::href)
        .unwrap_or_else(|| DAGS_PATH.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_only_list_position_keys() {
        assert_eq!(
            dags_list_search_from_query(
                "?limit=25&offset=50&sort=-next_dagrun&cursor=abc&tags=a&paused=false&dag_folder=etl"
            ),
            "tags=a&paused=false&dag_folder=etl"
        );
        assert_eq!(
            dags_list_search_from_query("limit=50&offset=0&sort=dag_display_name"),
            ""
        );
    }

    #[test]
    fn href_rebuilds_the_dags_list_and_recognizes_its_path() {
        assert_eq!(dags_href(""), "/dags");
        assert_eq!(
            dags_href("tags=a&paused=false"),
            "/dags?tags=a&paused=false"
        );
        assert!(is_dags_list_path("/dags"));
        assert!(is_dags_list_path("/dags/"));
        assert!(is_dags_list_path("/dags?tags=a"));
        assert!(!is_dags_list_path("/dags/canary"));
        assert!(!is_dags_list_path("/dag_runs"));
    }

    #[test]
    fn remembered_session_key_is_not_a_global_storage_key() {
        assert_eq!(DAGS_LIST_SEARCH_SESSION_KEY, "dags_list_search");
        assert!(
            !airflow_ui_api::StorageKey::ALL
                .iter()
                .any(|key| key.as_str() == DAGS_LIST_SEARCH_SESSION_KEY)
        );
        assert_eq!(airflow_ui_api::StorageKey::ALL.len(), 22);
    }
}
