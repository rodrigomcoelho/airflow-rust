//! URL-backed state for the asset detail tabs.
//!
//! Ports `pages/Asset/AssetEvents.tsx` and `.../AssetStateStore/AssetStateStore.tsx`: the table
//! URL state (`offset`, `limit`, `sort`) plus the events filter bar (`asset_event_date_range` →
//! `start_date`/`end_date`, `dag_id`, `task_id`, `source_run_id`, `source_map_index`,
//! `partition_key`).
//!
//! `useTableURLState` writes the page index into `offset`; the API query multiplies it by the page
//! size. The events tab starts from `-timestamp` because its table has no initial sorting.

use airflow_ui_api::{QueryKey, QueryParams, Sort, TableState};
use airflow_ui_kit::TableUrlState;

use crate::data::QueryKey as CacheKey;
use crate::data::server_fns::asset as asset_api;

/// `orderBy` when the events table has no sort (`AssetEvents.tsx:38-39`).
const DEFAULT_ORDER: &str = "-timestamp";

/// The events tab's URL state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AssetEventsUrlState {
    pub page_index: usize,
    pub page_size: usize,
    pub sorting: Vec<Sort>,
    pub dag_id: String,
    pub task_id: String,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub source_run_id: Option<String>,
    pub source_map_index: Option<String>,
    pub partition_key: Option<String>,
}

impl AssetEventsUrlState {
    pub(crate) fn read(params: &QueryParams, default_page_size: usize, page_name: &str) -> Self {
        let table: TableState = TableUrlState::new(default_page_size).read(
            params,
            page_name,
            &airflow_ui_api::MemoryStorage::new(),
        );
        Self {
            page_index: table.page_index,
            page_size: table.page_size,
            sorting: table.sorting,
            dag_id: params
                .get(QueryKey::DagId)
                .unwrap_or_default()
                .to_string(),
            task_id: params
                .get(QueryKey::TaskId)
                .unwrap_or_default()
                .to_string(),
            start_date: non_empty(params.get(QueryKey::StartDate)),
            end_date: non_empty(params.get(QueryKey::EndDate)),
            source_run_id: non_empty(params.get(QueryKey::SourceRunId)),
            source_map_index: non_empty(params.get(QueryKey::SourceMapIndex)),
            partition_key: non_empty(params.get(QueryKey::PartitionKey)),
        }
    }

    pub(crate) fn table_state(&self) -> TableState {
        TableState {
            page_index: self.page_index,
            page_size: self.page_size,
            cursor: None,
            sorting: self.sorting.clone(),
        }
    }

    /// The `GET /api/v2/assets/events` query the tab sends.
    pub(crate) fn api_query(&self, asset_id: &str) -> (CacheKey, String) {
        let order_by = self
            .sorting
            .first()
            .map(|sort| format!("{}{}", if sort.desc { "-" } else { "" }, sort.id))
            .unwrap_or_else(|| DEFAULT_ORDER.to_string());
        let mut pairs = vec![
            ("asset_id".to_string(), asset_id.to_string()),
            ("limit".to_string(), self.page_size.to_string()),
            (
                "offset".to_string(),
                (self.page_index.saturating_mul(self.page_size)).to_string(),
            ),
            ("order_by".to_string(), order_by),
        ];
        if !self.dag_id.is_empty() {
            pairs.push(("source_dag_id".to_string(), self.dag_id.clone()));
        }
        if !self.task_id.is_empty() {
            pairs.push(("source_task_id".to_string(), self.task_id.clone()));
        }
        if let Some(value) = &self.start_date {
            pairs.push(("timestamp_gte".to_string(), value.clone()));
        }
        if let Some(value) = &self.end_date {
            pairs.push(("timestamp_lte".to_string(), value.clone()));
        }
        if let Some(value) = &self.source_run_id {
            pairs.push(("source_run_id".to_string(), value.clone()));
        }
        if let Some(value) = &self.source_map_index {
            let number = value.parse::<f64>().ok();
            pairs.push((
                "source_map_index".to_string(),
                number
                    .map(airflow_ui_kit::filters::url::format_number)
                    .unwrap_or_else(|| value.clone()),
            ));
        }
        if let Some(value) = &self.partition_key {
            pairs.push(("partition_key".to_string(), value.clone()));
        }
        let query = form_urlencoded::Serializer::new(String::new())
            .extend_pairs(pairs)
            .finish();
        (asset_api::asset_events_key(asset_id, &query), query)
    }

    pub(crate) fn write(&self, url: &mut QueryParams, defaults: usize, page_name: &str) {
        TableUrlState::new(defaults).write(
            url,
            &self.table_state(),
            page_name,
            &mut airflow_ui_api::MemoryStorage::new(),
        );
        write_or_remove(url, QueryKey::DagId, &self.dag_id);
        write_or_remove(url, QueryKey::TaskId, &self.task_id);
        write_optional(url, QueryKey::StartDate, self.start_date.as_deref());
        write_optional(url, QueryKey::EndDate, self.end_date.as_deref());
        write_optional(url, QueryKey::SourceRunId, self.source_run_id.as_deref());
        write_optional(
            url,
            QueryKey::SourceMapIndex,
            self.source_map_index.as_deref(),
        );
        write_optional(url, QueryKey::PartitionKey, self.partition_key.as_deref());
    }
}

/// The partitions tab's URL state: table page/sort plus `partition_key` and repeated
/// `partition_status` filters.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AssetPartitionsUrlState {
    pub page_index: usize,
    pub page_size: usize,
    pub sorting: Vec<Sort>,
    pub partition_key: String,
    pub partition_status: Vec<String>,
}

impl AssetPartitionsUrlState {
    pub(crate) fn read(params: &QueryParams, default_page_size: usize, page_name: &str) -> Self {
        let table: TableState = TableUrlState::new(default_page_size).read(
            params,
            page_name,
            &airflow_ui_api::MemoryStorage::new(),
        );
        Self {
            page_index: table.page_index,
            page_size: table.page_size,
            sorting: table.sorting,
            partition_key: non_empty(params.get(QueryKey::PartitionKey)).unwrap_or_default(),
            partition_status: params
                .get_all(QueryKey::PartitionStatus)
                .into_iter()
                .filter(|value| is_partition_status(value))
                .map(str::to_string)
                .collect(),
        }
    }

    pub(crate) fn table_state(&self) -> TableState {
        TableState {
            page_index: self.page_index,
            page_size: self.page_size,
            cursor: None,
            sorting: self.sorting.clone(),
        }
    }

    /// The `GET /ui/assets/{asset_id}/partitions` query the tab sends.
    pub(crate) fn api_query(&self, asset_id: &str) -> (CacheKey, String) {
        let order_by = self
            .sorting
            .first()
            .map(|sort| format!("{}{}", if sort.desc { "-" } else { "" }, sort.id))
            .unwrap_or_else(|| "-partition_key".to_string());
        let mut pairs = vec![
            ("asset_id".to_string(), asset_id.to_string()),
            ("limit".to_string(), self.page_size.to_string()),
            (
                "offset".to_string(),
                (self.page_index.saturating_mul(self.page_size)).to_string(),
            ),
            ("order_by".to_string(), order_by),
        ];
        if !self.partition_key.is_empty() {
            pairs.push(("partition_key_pattern".to_string(), self.partition_key.clone()));
        }
        for status in &self.partition_status {
            pairs.push(("status".to_string(), status.clone()));
        }
        let query = form_urlencoded::Serializer::new(String::new())
            .extend_pairs(pairs)
            .finish();
        (asset_api::asset_partitions_key(asset_id, &query), query)
    }

    pub(crate) fn write(&self, url: &mut QueryParams, defaults: usize, page_name: &str) {
        TableUrlState::new(defaults).write(
            url,
            &self.table_state(),
            page_name,
            &mut airflow_ui_api::MemoryStorage::new(),
        );
        write_or_remove(url, QueryKey::PartitionKey, &self.partition_key);
        url.remove(QueryKey::PartitionStatus);
        for status in &self.partition_status {
            if is_partition_status(status) {
                url.append(QueryKey::PartitionStatus, status.clone());
            }
        }
    }
}

pub(crate) fn is_partition_status(value: &str) -> bool {
    matches!(value, "materialized" | "in_progress" | "failed")
}

/// The state store tab's URL state: pagination only (`AssetStateStore.tsx:154-158`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StateStoreUrlState {
    pub page_index: usize,
    pub page_size: usize,
}

impl StateStoreUrlState {
    pub(crate) fn read(params: &QueryParams, default_page_size: usize, page_name: &str) -> Self {
        let table: TableState = TableUrlState::new(default_page_size).read(
            params,
            page_name,
            &airflow_ui_api::MemoryStorage::new(),
        );
        Self {
            page_index: table.page_index,
            page_size: table.page_size,
        }
    }

    pub(crate) fn table_state(&self) -> TableState {
        TableState {
            page_index: self.page_index,
            page_size: self.page_size,
            cursor: None,
            sorting: Vec::new(),
        }
    }

    /// The `GET /api/v2/assets/{asset_id}/state-store` query.
    pub(crate) fn api_query(&self, asset_id: &str) -> (CacheKey, String) {
        let mut pairs = vec![
            ("asset_id".to_string(), asset_id.to_string()),
            ("limit".to_string(), self.page_size.to_string()),
            (
                "offset".to_string(),
                (self.page_index.saturating_mul(self.page_size)).to_string(),
            ),
        ];
        pairs.sort();
        let query = form_urlencoded::Serializer::new(String::new())
            .extend_pairs(pairs)
            .finish();
        (asset_api::state_store_key(asset_id, &query), query)
    }

    pub(crate) fn write(&self, url: &mut QueryParams, defaults: usize, page_name: &str) {
        TableUrlState::new(defaults).write(
            url,
            &self.table_state(),
            page_name,
            &mut airflow_ui_api::MemoryStorage::new(),
        );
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
pub(crate) fn replace_url(path: &str, params: &QueryParams) {
    write_history(path, params, false);
}

/// Adds a history entry, used by the filter bar.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_events_url_like_the_react_tab() {
        let params = QueryParams::parse(
            "offset=2&limit=25&sort=-source_dag_id&dag_id=producer&task_id=load\
             &start_date=2026-01-15T00%3A00%3A00Z&end_date=2026-01-16T00%3A00%3A00Z",
        );
        let state = AssetEventsUrlState::read(&params, 50, "/assets/1");
        assert_eq!(state.page_index, 2);
        assert_eq!(state.page_size, 25);
        assert_eq!(state.dag_id, "producer");
        assert_eq!(state.task_id, "load");
        assert_eq!(
            state.start_date.as_deref(),
            Some("2026-01-15T00:00:00Z")
        );
        assert_eq!(
            state.sorting,
            [Sort {
                id: "source_dag_id".to_string(),
                desc: true
            }]
        );
    }

    #[test]
    fn the_events_query_defaults_to_newest_first() {
        let state = AssetEventsUrlState::read(&QueryParams::new(), 50, "/assets/1");
        let (_key, query) = state.api_query("920001");
        assert_eq!(
            query,
            "asset_id=920001&limit=50&offset=0&order_by=-timestamp"
        );

        let mut state = state;
        state.page_index = 1;
        state.dag_id = "d".to_string();
        state.task_id = "t".to_string();
        state.start_date = Some("2026-01-15T00:00:00Z".to_string());
        let (_, query) = state.api_query("5");
        assert!(query.contains("offset=50"));
        assert!(query.contains("source_dag_id=d"));
        assert!(query.contains("source_task_id=t"));
        assert!(query.contains("timestamp_gte=2026-01-15T00%3A00%3A00Z"));
    }

    #[test]
    fn the_state_store_query_paginates() {
        let state = StateStoreUrlState::read(&QueryParams::parse("offset=3&limit=10"), 50, "/a");
        assert_eq!((state.page_index, state.page_size), (3, 10));
        let (_, query) = state.api_query("7");
        assert_eq!(query, "asset_id=7&limit=10&offset=30");
    }

    #[test]
    fn the_partitions_query_defaults_to_newest_key_first() {
        let state = AssetPartitionsUrlState::read(&QueryParams::new(), 50, "/assets/2/partitions");
        let (_, query) = state.api_query("920002");
        assert_eq!(
            query,
            "asset_id=920002&limit=50&offset=0&order_by=-partition_key"
        );
        let state = AssetPartitionsUrlState::read(
            &QueryParams::parse(
                "offset=2&limit=25&sort=last_event_timestamp&partition_key=2026&partition_status=failed&partition_status=missing",
            ),
            50,
            "/assets/2/partitions",
        );
        assert_eq!(state.partition_status, ["failed"]);
        let (_, query) = state.api_query("1");
        assert_eq!(
            query,
            "asset_id=1&limit=25&offset=50&order_by=last_event_timestamp&partition_key_pattern=2026&status=failed"
        );
    }

    #[test]
    fn writes_the_table_keys_and_keeps_other_parameters() {
        let mut state = AssetEventsUrlState::read(&QueryParams::new(), 50, "/assets/1");
        state.page_index = 1;
        state.dag_id = "d".to_string();
        state.start_date = Some("2026-01-15T00:00:00Z".to_string());
        let mut url = QueryParams::parse("unrelated=1");
        state.write(&mut url, 50, "/assets/1");
        let pairs: Vec<(String, String)> = url
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        assert!(pairs.contains(&("unrelated".to_string(), "1".to_string())));
        assert!(pairs.contains(&("offset".to_string(), "1".to_string())));
        assert!(pairs.contains(&("dag_id".to_string(), "d".to_string())));
        assert!(pairs.contains(&("start_date".to_string(), "2026-01-15T00:00:00Z".to_string())));
        assert!(!pairs.iter().any(|(key, _)| key == "limit"));
        assert!(!pairs.iter().any(|(key, _)| key == "task_id"));
    }

    #[test]
    fn asset_event_filters_are_read_written_and_sent() {
        let params = QueryParams::parse(
            "asset_event_date_range=x&source_run_id=run_1&source_map_index=-1&partition_key=2026-01-15",
        );
        let mut state = AssetEventsUrlState::read(&params, 50, "/assets/7");
        assert_eq!(state.source_run_id.as_deref(), Some("run_1"));
        assert_eq!(state.source_map_index.as_deref(), Some("-1"));
        assert_eq!(state.partition_key.as_deref(), Some("2026-01-15"));
        let (_, query) = state.api_query("7");
        assert!(query.contains("source_run_id=run_1"), "{query}");
        assert!(query.contains("source_map_index=-1"), "{query}");
        assert!(!query.contains("source_map_index=-1.0"), "{query}");
        assert!(query.contains("partition_key=2026-01-15"), "{query}");

        state.source_run_id = None;
        state.source_map_index = Some("3".into());
        state.partition_key = Some("p".into());
        let mut url = params.clone();
        state.write(&mut url, 50, "/assets/7");
        assert_eq!(url.get(QueryKey::SourceRunId), None);
        assert_eq!(url.get(QueryKey::SourceMapIndex), Some("3"));
        assert_eq!(url.get(QueryKey::PartitionKey), Some("p"));
    }

}
