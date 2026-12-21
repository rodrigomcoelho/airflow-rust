//! URL state and API query for `/dags`.
//!
//! Ports `pages/DagsList/DagsList.tsx:143-254`: `offset`/`limit`/`sort` from `useTableURLState`,
//! the search key `name_pattern` (sent as the prefix or substring API parameter), the filter
//! keys the FilterBar owns, and the folder tree's `dag_folder`/`dag_bundle`. Display mode is a
//! localStorage setting (`dags_list_display`), not a URL key.
//!
//! TODO(FND-19): the raw query is read once per mount because `routes.rs` has no query variant;
//! the url-contract unit owns the isomorphic reader and history writer.

use airflow_ui_api::{MemoryStorage, QueryKey, QueryParams, Sort, TableState};
use airflow_ui_kit::filters::{FilterConfig, FilterValues};

use crate::data::QueryKey as CacheKey;
use crate::data::operations::{DAG_LIST, DAG_RECENT_TASK_STATE_COUNTS, DAG_RUN_STATE_COUNTS};

/// The advanced-search key of the Dags search bar (`useAdvancedSearch("dags")`).
pub const ADVANCED_SEARCH_KEY: &str = "dags";
/// The advanced-search key of the Tags pill (`useAdvancedSearch("tags")`).
pub const TAGS_ADVANCED_SEARCH_KEY: &str = "tags";
/// `DagServiceGetDagTags` (`openapi-gen/queries/common.ts`).
pub const DAG_TAGS: &str = "DagServiceGetDagTags";
/// The page path used by the persisted table sort and by `DagTags` link building.
pub const PAGE_NAME: &str = "/dags";
/// `DagsList.tsx:145`: the card view asks for 14 runs per Dag, the table for one.
pub const CARD_DAG_RUNS_LIMIT: usize = 14;
pub const TABLE_DAG_RUNS_LIMIT: usize = 1;

/// The table slice plus the page's search and advanced-search readings.
pub(crate) fn read_table_state(params: &QueryParams, page_size: usize) -> TableState {
    table_url_state(page_size).read(params, PAGE_NAME, &MemoryStorage::new())
}

/// Table defaults: no explicit sorting. `DagsList.tsx:181-183` falls back to
/// `dag_display_name` only when building the API request.
pub(crate) fn table_url_state(page_size: usize) -> airflow_ui_kit::TableUrlState {
    airflow_ui_kit::TableUrlState::new(page_size)
}

/// Whether the search box is in "match anywhere" mode.
pub(crate) fn advanced_search(params: &QueryParams) -> bool {
    params.advanced_search(ADVANCED_SEARCH_KEY).unwrap_or(false)
}

/// Whether the Tags pill is in "match anywhere" mode.
pub(crate) fn tags_advanced_search(params: &QueryParams) -> bool {
    params
        .advanced_search(TAGS_ADVANCED_SEARCH_KEY)
        .unwrap_or(false)
}

/// `usePausedDefault`: when `hide_paused_dags_by_default` is on and the URL carries
/// no paused/scheduling filter, derive `paused=false` during render so the first
/// request already carries it (and matches the seeded URL key after the effect).
pub(crate) fn effective_params(params: &QueryParams, hide_paused: bool) -> QueryParams {
    let mut next = params.clone();
    if hide_paused
        && !params.contains(QueryKey::Paused)
        && !params.contains(QueryKey::SchedulingState)
    {
        next.set(QueryKey::Paused, "false");
    }
    next
}

/// `useDagTagsInfinite` with `limit: 10`, `orderBy: ["name"]` and the prefix or
/// substring parameter selected by the Tags pill's match-anywhere toggle.
pub(crate) fn tag_options_query(pattern: &str, advanced: bool) -> String {
    let mut pairs = vec![
        ("limit".to_string(), "10".to_string()),
        ("offset".to_string(), "0".to_string()),
        ("order_by".to_string(), "name".to_string()),
    ];
    pairs.push((
        if advanced {
            "tag_name_pattern".to_string()
        } else {
            "tag_name_prefix_pattern".to_string()
        },
        pattern.to_string(),
    ));
    form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish()
}

/// `useDags` arguments, rendered as the `/ui/dags` query string and its cache key.
///
/// `display` is the card/table mode; it only changes `dag_runs_limit`.
pub(crate) fn api_query(
    params: &QueryParams,
    page_size: usize,
    display_is_table: bool,
) -> (CacheKey, String) {
    let table = read_table_state(params, page_size);
    let has_import_errors = match params.get(QueryKey::HasImportErrors) {
        Some("true") => Some(true),
        Some("false") => Some(false),
        _ => None,
    };
    let mut pairs: Vec<(String, String)> = vec![
        ("limit".to_string(), table.page_size.to_string()),
        (
            "offset".to_string(),
            (table.page_index.saturating_mul(table.page_size)).to_string(),
        ),
        (
            "order_by".to_string(),
            if table.sorting.is_empty() {
                "dag_display_name".to_string()
            } else {
                table
                    .sorting
                    .iter()
                    .map(|sort| format!("{}{}", if sort.desc { "-" } else { "" }, sort.id))
                    .collect::<Vec<_>>()
                    .join(",")
            },
        ),
        (
            "dag_runs_limit".to_string(),
            (if display_is_table {
                TABLE_DAG_RUNS_LIMIT
            } else {
                CARD_DAG_RUNS_LIMIT
            })
            .to_string(),
        ),
        (
            "exclude_stale".to_string(),
            if has_import_errors == Some(true) {
                "false"
            } else {
                "true"
            }
            .to_string(),
        ),
    ];

    if let Some(pattern) = params
        .get(QueryKey::NamePattern)
        .filter(|value| !value.is_empty())
    {
        pairs.push((
            if advanced_search(params) {
                "dag_display_name_pattern".to_string()
            } else {
                "dag_display_name_prefix_pattern".to_string()
            },
            pattern.to_string(),
        ));
    }
    if let Some(bundle) = params
        .get(QueryKey::DagBundle)
        .filter(|value| !value.is_empty())
    {
        pairs.push(("bundle_name".to_string(), bundle.to_string()));
    }
    if let Some(folder) = params
        .get(QueryKey::DagFolder)
        .filter(|value| !value.is_empty())
    {
        pairs.push(("relative_fileloc_prefix".to_string(), folder.to_string()));
    }
    copy(params, QueryKey::Paused, "paused", &mut pairs);
    copy(
        params,
        QueryKey::SchedulingState,
        "scheduling_state",
        &mut pairs,
    );
    copy(
        params,
        QueryKey::LastDagRunState,
        "last_dag_run_state",
        &mut pairs,
    );
    copy(params, QueryKey::DagRunState, "dag_run_state", &mut pairs);
    copy(
        params,
        QueryKey::DagRunStateWithinHours,
        "dag_run_state_within_hours",
        &mut pairs,
    );
    copy(params, QueryKey::Favorite, "is_favorite", &mut pairs);
    if let Some(value) = has_import_errors {
        pairs.push((
            "has_import_errors".to_string(),
            if value { "true" } else { "false" }.to_string(),
        ));
    }
    for value in params.get_all(QueryKey::Tags) {
        if !value.is_empty() {
            pairs.push(("tags".to_string(), value.to_string()));
        }
    }
    let match_mode = params
        .get(QueryKey::TagsMatchMode)
        .filter(|value| *value == "all")
        .unwrap_or("any");
    if params
        .get_all(QueryKey::Tags)
        .iter()
        .any(|value| !value.is_empty())
    {
        pairs.push(("tags_match_mode".to_string(), match_mode.to_string()));
    }
    for value in params.get_all(QueryKey::Owners) {
        if !value.is_empty() {
            pairs.push(("owners".to_string(), value.to_string()));
        }
    }
    for value in params.get_all(QueryKey::TimetableType) {
        if !value.is_empty() {
            pairs.push(("timetable_type".to_string(), value.to_string()));
        }
    }

    let key = CacheKey::new(DAG_LIST).params(pairs.clone());
    let query = form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish();
    (key, query)
}

fn copy(params: &QueryParams, key: QueryKey, api_key: &str, pairs: &mut Vec<(String, String)>) {
    if let Some(value) = params.get(key).filter(|value| !value.is_empty()) {
        pairs.push((api_key.to_string(), value.to_string()));
    }
}

/// The cache key of the run-state counts, sorted like `useDagRunStateCounts` so pagination and
/// sort changes do not churn the cache.
pub(crate) fn run_state_counts_key(dag_ids: &[String]) -> CacheKey {
    let mut ids = dag_ids.to_vec();
    ids.sort();
    CacheKey::new(DAG_RUN_STATE_COUNTS)
        .params(ids.into_iter().map(|id| ("dag_ids".to_string(), id)))
}

pub(crate) fn run_state_counts_query(dag_ids: &[String]) -> String {
    let mut ids = dag_ids.to_vec();
    ids.sort();
    let pairs: Vec<(&str, &str)> = ids.iter().map(|id| ("dag_ids", id.as_str())).collect();
    form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish()
}

/// The recent-task counts key: the latest run id of each Dag, sorted ascending like
/// `useRecentTaskStateCounts`.
pub(crate) fn recent_task_counts_key(run_ids: &[i64]) -> CacheKey {
    let mut ids = run_ids.to_vec();
    ids.sort();
    CacheKey::new(DAG_RECENT_TASK_STATE_COUNTS).params(
        ids.into_iter()
            .map(|id| ("dag_run_ids".to_string(), id.to_string())),
    )
}

pub(crate) fn recent_task_counts_query(run_ids: &[i64]) -> String {
    let mut ids = run_ids.to_vec();
    ids.sort();
    form_urlencoded::Serializer::new(String::new())
        .extend_pairs(ids.iter().map(|id| ("dag_run_ids", id.to_string())))
        .finish()
}

/// `stateToSearchParams` plus the page keys, preserving unrelated parameters.
pub(crate) fn page_url(
    params: &QueryParams,
    state: &TableState,
    default_page_size: usize,
    display_is_table: bool,
) -> QueryParams {
    let _ = display_is_table;
    let mut url = params.clone();
    table_url_state(default_page_size).write(&mut url, state, PAGE_NAME, &mut MemoryStorage::new());
    url
}

/// Reset for the Dags FilterBar: every configured filter plus the folder/bundle selection and
/// the table's paging position leave in one URL write (`DagsFilters.tsx` + `handleFiltersChange`).
pub(crate) fn reset_filters(params: &QueryParams, configs: &[FilterConfig]) -> QueryParams {
    let mut next = params.clone();
    airflow_ui_kit::filters::apply_filter_values(&mut next, configs, &FilterValues::new());
    for key in [
        QueryKey::DagFolder,
        QueryKey::DagBundle,
        QueryKey::Offset,
        QueryKey::Cursor,
    ] {
        next.remove(key);
    }
    next
}

/// Builds the `sort` value used by the card-view select: the first sort, or the page default.
pub(crate) fn sort_value(table: &TableState) -> String {
    table
        .sorting
        .first()
        .map(|sort| format!("{}{}", if sort.desc { "-" } else { "" }, sort.id))
        .unwrap_or_else(|| "dag_display_name".to_string())
}

/// `SortSelect` options in upstream order (`constants/sortParams.ts:15-52`).
pub(crate) fn sort_options() -> Vec<(&'static str, &'static str)> {
    vec![
        ("dag_display_name", "sort.displayName.asc"),
        ("-dag_display_name", "sort.displayName.desc"),
        ("next_dagrun", "sort.nextDagRun.asc"),
        ("-next_dagrun", "sort.nextDagRun.desc"),
        ("last_run_state", "sort.lastRunState.asc"),
        ("-last_run_state", "sort.lastRunState.desc"),
        ("last_run_run_after", "sort.lastRunAfter.asc"),
        ("-last_run_run_after", "sort.lastRunAfter.desc"),
    ]
}

/// Parses one sort value into a [`Sort`], matching `handleSortChange`.
pub(crate) fn sort_from_value(value: &str) -> Sort {
    Sort {
        id: value.trim_start_matches('-').to_string(),
        desc: value.starts_with('-'),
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
pub(crate) fn replace_url(params: &QueryParams) {
    write_history(params, false);
}

/// Adds a history entry, the default `setSearchParams` used by the search/filter/tag links.
pub(crate) fn push_url(params: &QueryParams) {
    write_history(params, true);
}

fn write_history(params: &QueryParams, push: bool) {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        let query = params.to_query_string();
        let url = if query.is_empty() {
            PAGE_NAME.to_string()
        } else {
            format!("{PAGE_NAME}?{query}")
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
    fn api_query_matches_the_react_arguments() {
        let params = QueryParams::parse(
            "offset=2&limit=25&sort=-next_dagrun&sort=last_run_state&name_pattern=UI%20parity\
             &tags=a&tags=b&tags_match_mode=all&owners=airflow&favorite=true&paused=false\
             &timetable_type=cron&dag_bundle=ui_parity&dag_folder=etl",
        );
        let (key, query) = api_query(&params, 50, false);
        assert_eq!(
            query,
            "limit=25&offset=50&order_by=-next_dagrun%2Clast_run_state&dag_runs_limit=14\
             &exclude_stale=true&dag_display_name_prefix_pattern=UI+parity&bundle_name=ui_parity\
             &relative_fileloc_prefix=etl&paused=false&is_favorite=true&tags=a&tags=b\
             &tags_match_mode=all&owners=airflow&timetable_type=cron"
        );
        assert!(key.url().contains("DagServiceGetDagsUi?"));
        assert!(key.url().contains("offset=50"));
    }

    #[test]
    fn defaults_are_the_upstream_page() {
        let (_, query) = api_query(&QueryParams::new(), 50, true);
        assert_eq!(
            query,
            "limit=50&offset=0&order_by=dag_display_name&dag_runs_limit=1&exclude_stale=true"
        );
    }

    #[test]
    fn has_import_errors_filter_toggles_exclude_stale() {
        let (_, query) = api_query(
            &QueryParams::parse("has_import_errors=true"),
            50,
            true,
        );
        assert!(query.contains("exclude_stale=false"), "{query}");
        assert!(query.contains("has_import_errors=true"), "{query}");
        let (_, query) = api_query(
            &QueryParams::parse("has_import_errors=false"),
            50,
            true,
        );
        assert!(query.contains("exclude_stale=true"), "{query}");
        assert!(query.contains("has_import_errors=false"), "{query}");
        let (_, query) = api_query(&QueryParams::parse("has_import_errors=yes"), 50, true);
        assert!(query.contains("exclude_stale=true"), "{query}");
        assert!(!query.contains("has_import_errors"), "{query}");
    }

    #[test]
    fn paused_default_is_applied_before_the_first_request() {
        let raw = QueryParams::parse("limit=25");
        let effective = effective_params(&raw, true);
        let (_, first) = api_query(&effective, 50, true);
        assert_eq!(
            first,
            "limit=50&offset=0&order_by=dag_display_name&dag_runs_limit=1&exclude_stale=true&paused=false"
        );
        let seeded = QueryParams::parse("limit=25&paused=false");
        let (seeded_key, seeded_query) = api_query(&seeded, 50, true);
        let (first_key, _) = api_query(&effective, 50, true);
        assert_eq!(first_key, seeded_key);
        assert_eq!(first, seeded_query);
        // An explicit filter wins and the config off leaves the URL untouched.
        for explicit in ["paused=true", "scheduling_state=active"] {
            let params = QueryParams::parse(explicit);
            assert_eq!(effective_params(&params, true), params);
        }
        let params = QueryParams::parse("limit=25");
        assert_eq!(effective_params(&params, false), params);
    }

    #[test]
    fn tags_options_switch_prefix_for_substring() {
        assert_eq!(
            tag_options_query("", false),
            "limit=10&offset=0&order_by=name&tag_name_prefix_pattern="
        );
        assert_eq!(
            tag_options_query("alp", false),
            "limit=10&offset=0&order_by=name&tag_name_prefix_pattern=alp"
        );
        assert_eq!(
            tag_options_query("pha", true),
            "limit=10&offset=0&order_by=name&tag_name_pattern=pha"
        );
    }

    #[test]
    fn advanced_search_switches_the_parameter() {
        let params = QueryParams::parse("name_pattern=ui&advanced_search=dags");
        let (_, query) = api_query(&params, 50, false);
        assert!(query.contains("dag_display_name_pattern=ui"));
        assert!(!query.contains("prefix"));
    }

    #[test]
    fn sort_values_keep_the_descending_marker() {
        assert_eq!(
            sort_from_value("-last_run_run_after"),
            Sort {
                id: "last_run_run_after".into(),
                desc: true
            }
        );
        let table = read_table_state(&QueryParams::parse("sort=-next_dagrun"), 50);
        assert_eq!(sort_value(&table), "-next_dagrun");
        assert_eq!(
            sort_value(&TableState {
                sorting: Vec::new(),
                ..table
            }),
            "dag_display_name"
        );
    }

    #[test]
    fn counts_keys_are_sorted_and_repeated() {
        let key = run_state_counts_key(&["b".into(), "a".into()]);
        assert_eq!(
            key.param_pairs(),
            [
                ("dag_ids".to_string(), "a".to_string()),
                ("dag_ids".to_string(), "b".to_string())
            ]
        );
        assert_eq!(
            recent_task_counts_query(&[3, 1]),
            "dag_run_ids=1&dag_run_ids=3"
        );
    }

    #[test]
    fn reset_clears_filters_folder_and_paging_but_keeps_search() {
        let configs = vec![
            FilterConfig::tags(QueryKey::Tags, "Tags"),
            FilterConfig::select(
                QueryKey::HasImportErrors,
                "Has import errors",
                vec![],
            ),
        ];
        let params = QueryParams::parse(
            "offset=25&cursor=abc&tags=a&tags=b&tags_match_mode=all&has_import_errors=true&dag_folder=etl&dag_bundle=b&name_pattern=keep&advanced_search=tags",
        );
        let reset = reset_filters(&params, &configs);
        let query = reset.to_query_string();
        assert_eq!(
            query,
            "name_pattern=keep&advanced_search=tags",
            "reset keeps the search bar and its match-anywhere preference"
        );
    }

}
