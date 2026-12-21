//! The 136 query keys of the 3.4.1 UI and the URL read/write helpers built on them.
//!
//! Source: `airflow-core/src/airflow/ui/src/constants/searchParams.ts` (the `SearchParamsKeys`
//! enum). The UI treats the URL as the state store: filters, table pagination/sorting and some
//! view toggles live there, so bookmarks and shared links must keep working byte for byte.
//!
//! Repeated keys are first-class (`tags`, `teams`, `owners`, `advanced_search`, `sort`,
//! `dag_ids`). [`QueryParams`] preserves insertion order and every occurrence; `set` mirrors
//! `URLSearchParams.set` (replace the first occurrence in place, drop the rest).

use std::borrow::Cow;

use form_urlencoded::{Serializer, parse};

macro_rules! query_keys {
    ($($variant:ident => $value:literal),+ $(,)?) => {
        /// Every query key the 3.4.0 UI reads or writes.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum QueryKey {
            $($variant),+
        }

        impl QueryKey {
            /// All keys in upstream declaration order.
            pub const ALL: &'static [QueryKey] = &[$(QueryKey::$variant),+];

            pub const fn as_str(self) -> &'static str {
                match self {
                    $(QueryKey::$variant => $value),+
                }
            }

            /// The key named exactly `value`, or `None` for a key outside the contract.
            pub fn parse(value: &str) -> Option<Self> {
                match value {
                    $($value => Some(QueryKey::$variant)),+,
                    _ => None,
                }
            }
        }
    };
}

// Keep this list in the same order as `SearchParamsKeys`; `cargo test` pins the count at 136.
query_keys! {
    Active => "active",
    AdvancedSearch => "advanced_search",
    After => "after",
    AssetEventDateRange => "asset_event_date_range",
    BaseVersionNumber => "base_version_number",
    Before => "before",
    BodySearch => "body_search",
    BundleVersion => "bundle_version",
    CalendarDate => "calendar-date",
    CalendarGranularity => "calendar-granularity",
    CalendarViewMode => "calendar-view-mode",
    CompletedAtGte => "completed_at_gte",
    CompletedAtLte => "completed_at_lte",
    CompletedAtRange => "completed_at_range",
    ConfContains => "conf_contains",
    ConsumingAssetPattern => "consuming_asset_pattern",
    CreatedAtGte => "created_at_gte",
    CreatedAtLte => "created_at_lte",
    CreatedAtRange => "created_at_range",
    Cursor => "cursor",
    DagBundle => "dag_bundle",
    DagDisplayNamePattern => "dag_display_name_pattern",
    DagFolder => "dag_folder",
    DagId => "dag_id",
    DagIdPattern => "dag_id_pattern",
    DagRunState => "dag_run_state",
    DagRunStateWithinHours => "dag_run_state_within_hours",
    DagVersion => "dag_version",
    View => "view",
    DeadlineTimeGte => "deadline_time_gte",
    DeadlineTimeLte => "deadline_time_lte",
    DeadlineTimeRange => "deadline_time_range",
    DurationGte => "duration_gte",
    DurationLte => "duration_lte",
    EndDate => "end_date",
    EndDateGte => "end_date_gte",
    EndDateLte => "end_date_lte",
    EndDateRange => "end_date_range",
    EventDateRange => "event_date_range",
    EventType => "event_type",
    ExcludedEvents => "excluded_events",
    ExecutionOffset => "execution_offset",
    ExecutorClass => "executor_class",
    Favorite => "favorite",
    FromDateGte => "from_date_gte",
    FromDateLte => "from_date_lte",
    FromRange => "from_range",
    Gantt => "gantt",
    GraphDurationGte => "graph-duration_gte",
    GraphMapIndex => "graph-map_index",
    GraphOperator => "graph-operator",
    GraphTaskGroup => "graph-task_group",
    GraphTaskState => "graph-task_state",
    GroupPattern => "group_pattern",
    HasEvents => "has_events",
    HasImportErrors => "has_import_errors",
    Hostname => "hostname",
    IncludedEvents => "included_events",
    Iteration => "iteration",
    JobState => "job_state",
    JobType => "job_type",
    KeyPattern => "key_pattern",
    LastAssetEventTimestampGte => "last_asset_event_timestamp_gte",
    LastAssetEventTimestampLte => "last_asset_event_timestamp_lte",
    LastAssetEventTimestampRange => "last_asset_event_timestamp_range",
    LastDagRunState => "last_dag_run_state",
    Limit => "limit",
    LogLevel => "log_level",
    LogSearch => "log_search",
    LogicalDateGte => "logical_date_gte",
    LogicalDateLte => "logical_date_lte",
    LogicalDateRange => "logical_date_range",
    Loop => "loop",
    LoopId => "loop_id",
    MapIndex => "map_index",
    Mapped => "mapped",
    MaxActiveRunsGte => "max_active_runs_gte",
    MaxActiveRunsLte => "max_active_runs_lte",
    MaxChanges => "max_changes",
    Missed => "missed",
    NamePattern => "name_pattern",
    NeedsReview => "needs_review",
    Offset => "offset",
    Operator => "operator",
    OperatorNamePattern => "operator_name_pattern",
    Owners => "owners",
    PartitionKey => "partition_key",
    PartitionKeyPattern => "partition_key_pattern",
    PartitionStatus => "partition_status",
    Paused => "paused",
    Pool => "pool",
    PoolNamePattern => "pool_name_pattern",
    QueueNamePattern => "queue_name_pattern",
    RegionId => "region_id",
    RegionIndex => "region_index",
    RenderedMapIndex => "rendered_map_index",
    ReprocessBehavior => "reprocess_behavior",
    RespondedByUserName => "responded_by_user_name",
    ResponseReceived => "response_received",
    Retries => "retries",
    RunAfterGte => "run_after_gte",
    RunAfterLte => "run_after_lte",
    RunAfterRange => "run_after_range",
    RunId => "run_id",
    RunIdPattern => "run_id_pattern",
    RunState => "run_state",
    RunType => "run_type",
    SchedulingState => "scheduling_state",
    Sort => "sort",
    LogSource => "log_source",
    SourceMapIndex => "source_map_index",
    SourceRunId => "source_run_id",
    StartDate => "start_date",
    StartDateGte => "start_date_gte",
    StartDateLte => "start_date_lte",
    StartDateRange => "start_date_range",
    State => "state",
    SubjectSearch => "subject_search",
    Tags => "tags",
    TagsMatchMode => "tags_match_mode",
    TargetVersionNumber => "target_version_number",
    TaskGroup => "task_group",
    TaskId => "task_id",
    TaskIdPattern => "task_id_pattern",
    TaskState => "task_state",
    Teams => "teams",
    TimetableType => "timetable_type",
    ToDateGte => "to_date_gte",
    ToDateLte => "to_date_lte",
    ToRange => "to_range",
    TriggerRule => "trigger_rule",
    TriggeringUser => "triggering_user",
    TriggeringUserNamePattern => "triggering_user_name_pattern",
    TryNumber => "try_number",
    User => "user",
    VersionNumber => "version_number",
}

impl std::fmt::Display for QueryKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// An ordered multimap of query-string values, the Rust equivalent of `URLSearchParams`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueryParams {
    pairs: Vec<(String, String)>,
}

impl QueryParams {
    pub fn new() -> Self {
        Self::default()
    }

    /// Parse a raw query string, with or without the leading `?`. `+` decodes to a space and
    /// percent escapes are decoded exactly like `URLSearchParams`.
    pub fn parse(raw: &str) -> Self {
        let raw = raw.strip_prefix('?').unwrap_or(raw);
        Self {
            pairs: parse(raw.as_bytes())
                .map(|(key, value)| (key.into_owned(), value.into_owned()))
                .collect(),
        }
    }

    /// Serialize as `application/x-www-form-urlencoded` without the leading `?`, the same form
    /// `URLSearchParams.toString()` produces.
    pub fn to_query_string(&self) -> String {
        let mut serializer = Serializer::new(String::new());
        for (key, value) in &self.pairs {
            serializer.append_pair(key, value);
        }
        serializer.finish()
    }

    pub fn is_empty(&self) -> bool {
        self.pairs.is_empty()
    }

    pub fn len(&self) -> usize {
        self.pairs.len()
    }

    /// Every raw `(key, value)` pair, in URL order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.pairs
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
    }

    pub fn get(&self, key: QueryKey) -> Option<&str> {
        self.get_raw(key.as_str())
    }

    pub fn get_raw(&self, key: &str) -> Option<&str> {
        self.pairs
            .iter()
            .find(|(candidate, _)| candidate == key)
            .map(|(_, value)| value.as_str())
    }

    /// Every occurrence of `key`; the UI sends repeated values for multi-select filters.
    pub fn get_all(&self, key: QueryKey) -> Vec<&str> {
        self.get_all_raw(key.as_str())
    }

    pub fn get_all_raw(&self, key: &str) -> Vec<&str> {
        self.pairs
            .iter()
            .filter(|(candidate, _)| candidate == key)
            .map(|(_, value)| value.as_str())
            .collect()
    }

    pub fn contains(&self, key: QueryKey) -> bool {
        self.get(key).is_some()
    }

    /// `URLSearchParams.set`: replace the first occurrence in place and drop the rest, or append.
    pub fn set(&mut self, key: QueryKey, value: impl Into<String>) {
        self.set_raw(key.as_str(), value);
    }

    pub fn set_raw(&mut self, key: &str, value: impl Into<String>) {
        let value = value.into();
        if let Some(index) = self
            .pairs
            .iter()
            .position(|(candidate, _)| candidate == key)
        {
            self.pairs
                .retain(|(candidate, _)| candidate.as_str() != key);
            self.pairs
                .insert(index.min(self.pairs.len()), (key.to_string(), value));
        } else {
            self.pairs.push((key.to_string(), value));
        }
    }

    pub fn append(&mut self, key: QueryKey, value: impl Into<String>) {
        self.pairs.push((key.as_str().to_string(), value.into()));
    }

    pub fn append_raw(&mut self, key: &str, value: impl Into<String>) {
        self.pairs.push((key.to_string(), value.into()));
    }

    /// `URLSearchParams.delete`: remove every occurrence.
    pub fn remove(&mut self, key: QueryKey) {
        self.remove_raw(key.as_str());
    }

    pub fn remove_raw(&mut self, key: &str) {
        self.pairs.retain(|(candidate, _)| candidate != key);
    }

    /// The last value, matching `searchParams.get(...)` after a `set` sequence.
    pub fn get_i64(&self, key: QueryKey) -> Option<i64> {
        self.get(key)
            .filter(|value| !value.is_empty())
            .and_then(|value| value.parse().ok())
    }

    /// Pydantic's boolean spellings (used by the API filters), not JavaScript truthiness.
    pub fn get_bool(&self, key: QueryKey) -> Option<bool> {
        self.get(key).and_then(parse_bool)
    }
}

/// The detail-panel filters that survive a tab change
/// (`constants/persistentSearchParams.ts`). Date ranges are listed by their two
/// URL keys because the filter configs project them that way; paging and sorting
/// belong to one tab and are deliberately absent, as are `gantt` and
/// `advanced_search`.
pub const PERSISTENT_SEARCH_PARAM_KEYS: &[&str] = &[
    "run_id_pattern",
    "state",
    "run_type",
    "triggering_user_name_pattern",
    "run_after_gte",
    "run_after_lte",
    "start_date_gte",
    "start_date_lte",
    "end_date_gte",
    "end_date_lte",
    "graph-operator",
    "graph-task_group",
    "graph-task_state",
    "graph-map_index",
    "graph-duration_gte",
    "depth",
    "downstream",
    "mode",
    "root",
    "upstream",
    "log_level",
    "log_search",
    "log_source",
];

/// `mergePersistentSearchParams`: `target` plus every persistent key in `current`
/// that the target does not set itself (a target value such as `try_number` wins).
/// Repeated values keep their order.
pub fn merge_persistent_search_params(
    current_search: &str,
    target_search: &str,
    persistent_keys: &[&str],
) -> String {
    let current = QueryParams::parse(current_search);
    let mut target = QueryParams::parse(target_search);
    for key in persistent_keys {
        if target.get_raw(key).is_some() {
            continue;
        }
        for value in current.get_all_raw(key) {
            target.append_raw(key, value.to_string());
        }
    }
    target.to_query_string()
}

/// [`merge_persistent_search_params`] applied to a path + query href.
pub fn merge_persistent_search_href(href: &str, current_search: &str) -> String {
    let (path, target_search) = match href.split_once('?') {
        Some((path, search)) => (path, search),
        None => (href, ""),
    };
    let query =
        merge_persistent_search_params(current_search, target_search, PERSISTENT_SEARCH_PARAM_KEYS);
    if query.is_empty() {
        path.to_string()
    } else {
        format!("{path}?{query}")
    }
}

/// `removeListPosition` (`DagsListSearchProvider.tsx`): the Dag list's filters
/// without the list's own paging/sorting position.
pub fn strip_dags_list_position(params: &QueryParams) -> QueryParams {
    let mut next = params.clone();
    for key in [
        QueryKey::Cursor,
        QueryKey::Limit,
        QueryKey::Offset,
        QueryKey::Sort,
    ] {
        next.remove(key);
    }
    next
}

/// Pydantic v2 accepts these case-insensitive strings for `bool` query parameters.
pub fn parse_bool(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "1" | "on" | "t" | "true" | "y" | "yes" => Some(true),
        "0" | "off" | "f" | "false" | "n" | "no" => Some(false),
        _ => None,
    }
}

/// One table sort entry: `sort=-dag_id` means `{ id: "dag_id", desc: true }`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sort {
    pub id: String,
    pub desc: bool,
}

/// The URL-backed part of the DataTable state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableState {
    pub page_index: usize,
    pub page_size: usize,
    pub cursor: Option<String>,
    pub sorting: Vec<Sort>,
}

/// Defaults a page supplies to [`QueryParams::apply_table_state`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableDefaults {
    pub page_index: usize,
    pub page_size: usize,
}

impl Default for TableDefaults {
    fn default() -> Self {
        Self {
            page_index: 0,
            page_size: 50,
        }
    }
}

impl QueryParams {
    /// `searchParamsToState` (`DataTable/searchParams.ts`).
    ///
    /// Two upstream quirks are preserved because bookmarks depend on them: `offset` stores the
    /// page *index*, and a `limit` without an `offset` is ignored (the block only runs when
    /// `offset` is present).
    pub fn table_state(&self, default_page_size: usize) -> TableState {
        let mut page_index = 0;
        let mut page_size = default_page_size;
        if let Some(raw) = self.get(QueryKey::Offset).filter(|value| !value.is_empty()) {
            page_index = raw.parse().unwrap_or(0);
            page_size = self
                .get(QueryKey::Limit)
                .filter(|value| !value.is_empty())
                .and_then(|value| value.parse().ok())
                .unwrap_or(default_page_size);
        }

        let sorting = self
            .get_all(QueryKey::Sort)
            .into_iter()
            .map(|sort| Sort {
                desc: sort.starts_with('-'),
                // JavaScript `sort.replace("-", "")` removes the first dash anywhere.
                id: remove_first_dash(sort),
            })
            .collect();

        TableState {
            page_index,
            page_size,
            cursor: self.get(QueryKey::Cursor).map(str::to_string),
            sorting,
        }
    }

    /// `stateToSearchParams` (`DataTable/searchParams.ts`), applied to this query.
    pub fn apply_table_state(&mut self, state: &TableState, defaults: TableDefaults) {
        if state.page_size == defaults.page_size {
            self.remove(QueryKey::Limit);
        } else if state.page_size != 0 {
            self.set(QueryKey::Limit, state.page_size.to_string());
        }

        if state.page_index == defaults.page_index {
            self.remove(QueryKey::Offset);
        } else if state.page_index != 0 {
            self.set(QueryKey::Offset, state.page_index.to_string());
        }

        match state.cursor.as_deref() {
            Some(cursor) if !cursor.is_empty() => self.set(QueryKey::Cursor, cursor),
            _ => self.remove(QueryKey::Cursor),
        }

        self.remove(QueryKey::Sort);
        for sort in &state.sorting {
            self.append(
                QueryKey::Sort,
                format!("{}{}", if sort.desc { "-" } else { "" }, sort.id),
            );
        }
    }

    /// `useAdvancedSearch.readParams`: an explicit `advanced_search=<key>` wins, then
    /// `advanced_search=-<key>`, otherwise `None` (the caller falls back to localStorage).
    pub fn advanced_search(&self, key: &str) -> Option<bool> {
        let entries = self.get_all(QueryKey::AdvancedSearch);
        if entries.contains(&key) {
            return Some(true);
        }
        let disabled = format!("-{key}");
        entries.contains(&disabled.as_str()).then_some(false)
    }

    /// `useAdvancedSearch.writeParams`: keep other searchbars' entries and replace this one's.
    pub fn set_advanced_search(&mut self, key: &str, enabled: bool) {
        let disabled = format!("-{key}");
        let retained: Vec<String> = self
            .get_all(QueryKey::AdvancedSearch)
            .into_iter()
            .filter(|value| *value != key && *value != disabled)
            .map(str::to_string)
            .collect();
        self.remove(QueryKey::AdvancedSearch);
        for value in retained {
            self.append(QueryKey::AdvancedSearch, value);
        }
        self.append(
            QueryKey::AdvancedSearch,
            if enabled { key.to_string() } else { disabled },
        );
    }

    /// The Dag Runs limit override used by the details panel (`useDagRunsLimit`).
    pub fn dag_runs_limit(&self) -> Option<usize> {
        self.get(QueryKey::Limit)
            .filter(|value| !value.is_empty())
            .and_then(|value| value.parse().ok())
    }

    pub fn set_dag_runs_limit(&mut self, limit: Option<usize>) {
        match limit {
            Some(limit) => self.set(QueryKey::Limit, limit.to_string()),
            None => self.remove(QueryKey::Limit),
        }
    }
}

fn remove_first_dash(value: &str) -> String {
    match value.find('-') {
        Some(index) => {
            let mut value = value.to_string();
            value.remove(index);
            value
        }
        None => value.to_string(),
    }
}

/// Percent-decode one value, matching the JavaScript `URLSearchParams` decoding.
pub fn decode(value: &str) -> String {
    match parse(value.as_bytes()).next() {
        Some((decoded, _)) => decoded.into_owned(),
        None => String::new(),
    }
}

/// Percent-encode one value for a query string.
pub fn encode(value: &str) -> String {
    let mut serializer = Serializer::new(String::new());
    serializer.append_pair("k", value);
    serializer.finish()["k=".len()..].to_string()
}

/// Borrowed query text for callers that build a URL from pieces.
pub fn join_path_and_query(path: &str, params: &QueryParams) -> String {
    let query = params.to_query_string();
    if query.is_empty() {
        path.to_string()
    } else {
        format!("{path}?{query}")
    }
}

/// A `Cow`-friendly form for libraries that want a `&str` URL.
pub fn query_cow(params: &QueryParams) -> Cow<'_, str> {
    Cow::Owned(params.to_query_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys() -> Vec<&'static str> {
        QueryKey::ALL.iter().map(|key| key.as_str()).collect()
    }

    #[test]
    fn contract_has_exactly_136_unique_keys() {
        let keys = keys();
        assert_eq!(keys.len(), 136);
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), 136, "duplicate query key in the contract");
    }

    #[test]
    fn upstream_keys_are_present_verbatim() {
        for key in [
            "advanced_search",
            "calendar-date",
            "graph-duration_gte",
            "graph-operator",
            "log_source",
            "tags_match_mode",
            "view",
        ] {
            assert!(QueryKey::parse(key).is_some(), "{key} missing");
        }
        assert_eq!(QueryKey::LogSource.as_str(), "log_source");
        assert_eq!(QueryKey::View.as_str(), "view");
        assert!(QueryKey::parse("not_a_real_key").is_none());
    }

    #[test]
    fn parse_keeps_repeated_values_and_order() {
        let params = QueryParams::parse("?tags=a&tags=b&limit=10");
        assert_eq!(params.get_all(QueryKey::Tags), ["a", "b"]);
        assert_eq!(params.get(QueryKey::Limit), Some("10"));
        assert_eq!(params.to_query_string(), "tags=a&tags=b&limit=10");
    }

    #[test]
    fn parse_decodes_plus_and_percent() {
        let params = QueryParams::parse("run_id=a%20b%2Bc&x=1+2");
        assert_eq!(params.get(QueryKey::RunId), Some("a b+c"));
        assert_eq!(params.get_raw("x"), Some("1 2"));
    }

    #[test]
    fn set_replaces_in_place_and_drops_duplicates() {
        let mut params = QueryParams::parse("a=1&tags=x&b=2&tags=y");
        params.set(QueryKey::Tags, "z");
        assert_eq!(params.to_query_string(), "a=1&tags=z&b=2");
        assert_eq!(params.get_all(QueryKey::Tags), ["z"]);
    }

    #[test]
    fn set_appends_when_absent() {
        let mut params = QueryParams::parse("a=1");
        params.set(QueryKey::Limit, "25");
        assert_eq!(params.to_query_string(), "a=1&limit=25");
    }

    #[test]
    fn remove_deletes_every_occurrence() {
        let mut params = QueryParams::parse("tags=x&tags=y&limit=1");
        params.remove(QueryKey::Tags);
        assert_eq!(params.to_query_string(), "limit=1");
    }

    #[test]
    fn table_state_reads_offset_page_index_and_sorts() {
        let params = QueryParams::parse("offset=2&limit=25&sort=-dag_id&sort=owner&cursor=abc");
        let state = params.table_state(50);
        assert_eq!(
            state,
            TableState {
                page_index: 2,
                page_size: 25,
                cursor: Some("abc".into()),
                sorting: vec![
                    Sort {
                        id: "dag_id".into(),
                        desc: true
                    },
                    Sort {
                        id: "owner".into(),
                        desc: false
                    },
                ],
            }
        );
    }

    #[test]
    fn table_state_ignores_limit_without_offset() {
        // Upstream quirk: `searchParamsToState` only reads pagination when OFFSET is present.
        let state = QueryParams::parse("limit=99").table_state(50);
        assert_eq!(state.page_index, 0);
        assert_eq!(state.page_size, 50);
    }

    #[test]
    fn table_state_removes_only_the_first_dash() {
        let state = QueryParams::parse("sort=--weird").table_state(50);
        assert!(state.sorting[0].desc);
        assert_eq!(state.sorting[0].id, "-weird");
    }

    #[test]
    fn apply_table_state_matches_upstream_write_rules() {
        let defaults = TableDefaults {
            page_index: 0,
            page_size: 50,
        };
        let mut params = QueryParams::parse("filter=x&sort=old");
        params.apply_table_state(
            &TableState {
                page_index: 0,
                page_size: 50,
                cursor: None,
                sorting: vec![],
            },
            defaults,
        );
        assert_eq!(params.to_query_string(), "filter=x");

        params.apply_table_state(
            &TableState {
                page_index: 3,
                page_size: 25,
                cursor: Some("c".into()),
                sorting: vec![Sort {
                    id: "dag_id".into(),
                    desc: true,
                }],
            },
            defaults,
        );
        assert_eq!(
            params.to_query_string(),
            "filter=x&limit=25&offset=3&cursor=c&sort=-dag_id"
        );
    }

    #[test]
    fn advanced_search_entries_are_independent() {
        let mut params = QueryParams::parse("advanced_search=dag_id&advanced_search=-run_id");
        assert_eq!(params.advanced_search("dag_id"), Some(true));
        assert_eq!(params.advanced_search("run_id"), Some(false));
        assert_eq!(params.advanced_search("task_id"), None);

        params.set_advanced_search("run_id", true);
        assert_eq!(
            params.get_all(QueryKey::AdvancedSearch),
            ["dag_id", "run_id"]
        );
        params.set_advanced_search("dag_id", false);
        assert_eq!(
            params.get_all(QueryKey::AdvancedSearch),
            ["run_id", "-dag_id"]
        );
    }

    #[test]
    fn booleans_use_pydantic_spellings() {
        for value in ["true", "True", "1", "yes", "on"] {
            assert_eq!(parse_bool(value), Some(true), "{value}");
        }
        for value in ["false", "False", "0", "no", "off"] {
            assert_eq!(parse_bool(value), Some(false), "{value}");
        }
        assert_eq!(parse_bool("maybe"), None);
    }

    #[test]
    fn dag_runs_limit_round_trips() {
        let mut params = QueryParams::new();
        assert_eq!(params.dag_runs_limit(), None);
        params.set_dag_runs_limit(Some(20));
        assert_eq!(params.dag_runs_limit(), Some(20));
        params.set_dag_runs_limit(None);
        assert_eq!(params.dag_runs_limit(), None);
    }

    #[test]
    fn join_path_and_query_omits_the_mark() {
        let mut params = QueryParams::new();
        assert_eq!(join_path_and_query("/ui/dags", &params), "/ui/dags");
        params.set(QueryKey::Limit, "10");
        assert_eq!(
            join_path_and_query("/ui/dags", &params),
            "/ui/dags?limit=10"
        );
    }

    #[test]
    fn encode_and_decode_round_trip() {
        assert_eq!(decode(&encode("a b+c&d")), "a b+c&d");
    }

    #[test]
    fn new_341_keys_keep_their_wire_spellings() {
        assert_eq!(QueryKey::Active.as_str(), "active");
        assert_eq!(QueryKey::HasImportErrors.as_str(), "has_import_errors");
        assert_eq!(QueryKey::LogSearch.as_str(), "log_search");
        assert_eq!(QueryKey::SourceMapIndex.as_str(), "source_map_index");
        assert_eq!(QueryKey::SourceRunId.as_str(), "source_run_id");
        assert_eq!(
            QueryParams::parse("active=true").get_bool(QueryKey::Active),
            Some(true)
        );
    }

    #[test]
    fn persistent_keys_match_the_341_list_in_order() {
        assert_eq!(
            PERSISTENT_SEARCH_PARAM_KEYS,
            [
                "run_id_pattern",
                "state",
                "run_type",
                "triggering_user_name_pattern",
                "run_after_gte",
                "run_after_lte",
                "start_date_gte",
                "start_date_lte",
                "end_date_gte",
                "end_date_lte",
                "graph-operator",
                "graph-task_group",
                "graph-task_state",
                "graph-map_index",
                "graph-duration_gte",
                "depth",
                "downstream",
                "mode",
                "root",
                "upstream",
                "log_level",
                "log_search",
                "log_source",
            ]
        );
    }

    #[test]
    fn persistent_merge_prefers_the_target_and_keeps_repeated_order() {
        let current = "state=failed&tags=a&tags=b&log_search=foo&offset=2";
        let target = "try_number=3&state=success&sort=key";
        assert_eq!(
            merge_persistent_search_params(current, target, PERSISTENT_SEARCH_PARAM_KEYS),
            "try_number=3&state=success&sort=key&log_search=foo"
        );
        let target = "sort=key&sort=name";
        assert_eq!(
            merge_persistent_search_params(
                "state=failed&state=running&state=failed",
                target,
                &["state"]
            ),
            "sort=key&sort=name&state=failed&state=running&state=failed"
        );
        assert_eq!(
            merge_persistent_search_params("log_search=x", "", PERSISTENT_SEARCH_PARAM_KEYS),
            "log_search=x"
        );
        assert_eq!(
            merge_persistent_search_params("", "try_number=1", PERSISTENT_SEARCH_PARAM_KEYS),
            "try_number=1"
        );
    }

    #[test]
    fn persistent_href_keeps_the_target_query_and_appends_the_rest() {
        assert_eq!(
            merge_persistent_search_href(
                "/dags/etl/runs/run/tasks/try?try_number=2&region_id=r&region_index=0",
                "try_number=5&region_id=r&state=failed&log_search=foo&offset=3"
            ),
            "/dags/etl/runs/run/tasks/try?try_number=2&region_id=r&region_index=0&state=failed&log_search=foo"
        );
        assert_eq!(
            merge_persistent_search_href("/dags/etl/code", "state=failed&graph-operator=all"),
            "/dags/etl/code?state=failed&graph-operator=all"
        );
        assert_eq!(
            merge_persistent_search_href("/dags/etl/code", "offset=2&limit=2"),
            "/dags/etl/code"
        );
    }

    #[test]
    fn strip_dags_list_position_keeps_filters_and_unrelated_keys() {
        let stripped = strip_dags_list_position(&QueryParams::parse(
            "limit=25&offset=2&sort=-dag_id&cursor=c&paused=false&tags=a&dag_folder=etl",
        ));
        assert_eq!(
            stripped.to_query_string(),
            "paused=false&tags=a&dag_folder=etl"
        );
    }
}
