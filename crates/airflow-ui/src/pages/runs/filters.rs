//! Filter configs, URL state and API query for the two global lists.
//!
//! Sources: `pages/DagRuns/DagRunsFilters.tsx`, `pages/TaskInstances/TaskInstancesFilter.tsx`,
//! `constants/filterConfigs.tsx`, `utils/useFiltersHandler.ts` and the 129-key
//! `constants/searchParams.ts` contract (Apache Airflow 3.4.0).
//!
//! The page keeps one [`RunsUrlState`]: the DataTable state (sort/cursor/page size), the filter
//! values and the per-searchbar advanced-search entries. Writing the URL mirrors upstream:
//! the table state first, then every managed filter key, then `advanced_search` and
//! `tags_match_mode`.

use airflow_ui_api::dto::runs::{DagRunResponse, TaskInstanceResponse};
use airflow_ui_api::{QueryKey, QueryParams, TableState};
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::filters::url::format_number as format_float;
use airflow_ui_kit::filters::url::{apply_filter_values, read_filter_values, set_match_mode};
use airflow_ui_kit::filters::{
    FilterConfig, FilterOption, FilterValue, FilterValues, PresetLabels,
};
use airflow_ui_kit::{MatchMode, PresetFilter, TableUrlState};

use crate::data::key::QueryKey as CacheKey;
use crate::shell::ShellContext;

/// `DagRunServiceGetDagRuns` (`openapi-gen/queries/common.ts`).
pub(crate) const DAG_RUN_LIST: &str = "DagRunServiceGetDagRuns";
/// `TaskInstanceServiceGetTaskInstances`.
pub(crate) const TASK_INSTANCE_LIST: &str = "TaskInstanceServiceGetTaskInstances";

/// The URL pathname used by `useTableURLState` for sorting storage and presets.
pub(crate) const DAG_RUNS_PATH: &str = "/dag_runs";
pub(crate) const TASK_INSTANCES_PATH: &str = "/task_instances";

/// The page's filter configuration, in `useFiltersHandler` order.
pub(crate) fn dag_run_configs(shell: &ShellContext) -> Vec<FilterConfig> {
    let configs = vec![
        FilterConfig::advanced_text(QueryKey::DagIdPattern, shell.t("common", "dagId")),
        FilterConfig::advanced_text(QueryKey::RunIdPattern, shell.t("common", "runId")),
        FilterConfig::select(
            QueryKey::State,
            shell.t("common", "state"),
            dag_run_state_options(shell),
        ),
        FilterConfig::select(
            QueryKey::RunType,
            shell.t("common", "dagRun.runType"),
            dag_run_type_options(shell),
        ),
        FilterConfig::date_range(
            QueryKey::LogicalDateRange,
            shell.t("common", "logicalDate"),
            QueryKey::LogicalDateGte,
            QueryKey::LogicalDateLte,
        ),
        FilterConfig::date_range(
            QueryKey::RunAfterRange,
            shell.t("common", "dagRun.runAfter"),
            QueryKey::RunAfterGte,
            QueryKey::RunAfterLte,
        ),
        FilterConfig::date_range(
            QueryKey::StartDateRange,
            shell.t("common", "startDate"),
            QueryKey::StartDateGte,
            QueryKey::StartDateLte,
        ),
        FilterConfig::date_range(
            QueryKey::EndDateRange,
            shell.t("common", "endDate"),
            QueryKey::EndDateGte,
            QueryKey::EndDateLte,
        ),
        FilterConfig::number(
            QueryKey::DurationGte,
            shell.t("common", "filters.durationFrom"),
        ),
        FilterConfig::number(
            QueryKey::DurationLte,
            shell.t("common", "filters.durationTo"),
        ),
        FilterConfig::text(QueryKey::ConfContains, shell.t("common", "dagRun.conf")),
        FilterConfig::advanced_text(
            QueryKey::TriggeringUserNamePattern,
            shell.t("common", "dagRun.triggeringUser"),
        ),
        FilterConfig::number(
            QueryKey::DagVersion,
            shell.t("common", "dagRun.dagVersions"),
        ),
        FilterConfig::advanced_text(
            QueryKey::PartitionKeyPattern,
            shell.t("common", "dagRun.partitionKey"),
        ),
        FilterConfig::text(
            QueryKey::BundleVersion,
            shell.t("components", "versionDetails.bundleVersion"),
        ),
        FilterConfig::text(
            QueryKey::ConsumingAssetPattern,
            shell.t("common", "consumingAsset"),
        ),
        FilterConfig::tags(QueryKey::Tags, shell.t("common", "dagDetails.tags")),
    ];
    // The tag editor's option list comes from `useDagTagsInfinite` upstream; this port leaves it
    // empty, so an existing tag must be typed (documented stand-in, no silent behavior loss).
    configs
}

/// The task-instance filter configs for a route scope: a run route owns its run id, so the
/// carried `run_id_pattern` is neither shown nor sent; a Dag route owns its Dag id likewise.
pub(crate) fn task_instance_configs_for_scope(
    shell: &ShellContext,
    dag_id: Option<&str>,
    run_id: Option<&str>,
) -> Vec<FilterConfig> {
    let mut configs = task_instance_configs(shell);
    if dag_id.is_some() {
        configs.retain(|config| config.key != QueryKey::DagIdPattern);
    }
    if run_id.is_some() {
        configs.retain(|config| config.key != QueryKey::RunIdPattern);
    }
    configs
}

/// `TaskInstancesFilter`'s configs for the global page (`runId` and `dagId` absent).
pub(crate) fn task_instance_configs(shell: &ShellContext) -> Vec<FilterConfig> {
    vec![
        FilterConfig::advanced_text(QueryKey::DagIdPattern, shell.t("common", "dagId")),
        FilterConfig::advanced_text(QueryKey::RunIdPattern, shell.t("common", "runId")),
        FilterConfig::advanced_text(QueryKey::NamePattern, shell.t("common", "taskId")),
        FilterConfig::date_range(
            QueryKey::RunAfterRange,
            shell.t("common", "dagRun.runAfter"),
            QueryKey::RunAfterGte,
            QueryKey::RunAfterLte,
        ),
        FilterConfig::date_range(
            QueryKey::LogicalDateRange,
            shell.t("common", "logicalDate"),
            QueryKey::LogicalDateGte,
            QueryKey::LogicalDateLte,
        ),
        FilterConfig::date_range(
            QueryKey::AssetEventDateRange,
            shell.t("common", "logicalDate"),
            QueryKey::StartDate,
            QueryKey::EndDate,
        ),
        FilterConfig::number(
            QueryKey::DurationGte,
            shell.t("common", "filters.durationFrom"),
        ),
        FilterConfig::number(
            QueryKey::DurationLte,
            shell.t("common", "filters.durationTo"),
        ),
        FilterConfig::number(QueryKey::TryNumber, shell.t("common", "tryNumber")),
        FilterConfig::number(QueryKey::MapIndex, shell.t("common", "mapIndex")),
        FilterConfig::advanced_text(
            QueryKey::RenderedMapIndex,
            shell.t("common", "taskInstance.renderedMapIndex"),
        ),
        FilterConfig::number(
            QueryKey::DagVersion,
            shell.t("common", "taskInstance.dagVersion"),
        ),
        FilterConfig::advanced_text(
            QueryKey::OperatorNamePattern,
            shell.t("common", "task.operator"),
        ),
        FilterConfig::advanced_text(
            QueryKey::PoolNamePattern,
            shell.t("common", "taskInstance.pool"),
        ),
        FilterConfig::advanced_text(
            QueryKey::QueueNamePattern,
            shell.t("common", "taskInstance.queue"),
        ),
        FilterConfig::select(
            QueryKey::State,
            shell.t("common", "state"),
            task_instance_state_options(shell),
        ),
    ]
}

fn dag_run_state_options(shell: &ShellContext) -> Vec<FilterOption> {
    ["queued", "running", "failed", "success"]
        .into_iter()
        .map(|state| {
            FilterOption::new(
                shell.t("common", &format!("states.{state}")),
                state.to_string(),
            )
        })
        .collect()
}

/// `dagRunTypeOptions` (`constants/stateOptions.ts`): every run type the API accepts.
const DAG_RUN_TYPE_FILTER_OPTIONS: [&str; 6] = [
    "backfill",
    "manual",
    "scheduled",
    "operator_triggered",
    "asset_triggered",
    "asset_materialization",
];

fn dag_run_type_options(shell: &ShellContext) -> Vec<FilterOption> {
    DAG_RUN_TYPE_FILTER_OPTIONS
        .into_iter()
        .map(|run_type| {
            FilterOption::new(
                shell.t("common", &format!("runTypes.{run_type}")),
                run_type.to_string(),
            )
        })
        .collect()
}

fn task_instance_state_options(shell: &ShellContext) -> Vec<FilterOption> {
    let mut options: Vec<FilterOption> = airflow_ui_kit::TaskState::ALL
        .into_iter()
        .map(|state| {
            FilterOption::new(
                shell.t("common", &format!("states.{}", state.as_str())),
                state.as_str().to_string(),
            )
        })
        .collect();
    options.push(FilterOption::new(
        shell.t("common", "states.none"),
        "none".to_string(),
    ));
    options
}

/// The preset-filter menu labels (`presetFilters.*`).
pub(crate) fn preset_labels(shell: &ShellContext) -> PresetLabels {
    PresetLabels {
        title: shell.t("common", "presetFilters.title"),
        name_placeholder: shell.t("common", "presetFilters.namePlaceholder"),
        save: shell.t("common", "presetFilters.save"),
        empty: shell.t("common", "presetFilters.empty"),
        nothing_to_save: shell.t("common", "presetFilters.nothingToSave"),
        duplicate: shell.t("common", "presetFilters.duplicate"),
        save_info: shell.t("common", "presetFilters.info.save"),
        default_info: shell.t("common", "presetFilters.info.default"),
        storage_info: shell.t("common", "presetFilters.info.storage"),
        set_default: shell.t("common", "presetFilters.setDefault"),
        unset_default: shell.t("common", "presetFilters.unsetDefault"),
        delete_title: shell.t("common", "presetFilters.deleteTitle"),
        delete_warning: shell.t("common", "presetFilters.deleteWarning"),
        delete: shell.t("common", "delete"),
        cancel: shell.t("common", "modal.cancel"),
    }
}

/// The page's URL-backed state.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RunsUrlState {
    pub table: TableState,
    pub filters: FilterValues,
    /// `advanced_search` entries, a bare key for on and `-key` for off.
    pub advanced: Vec<String>,
    pub tags_match_mode: MatchMode,
}

impl RunsUrlState {
    pub(crate) fn read(
        params: &QueryParams,
        configs: &[FilterConfig],
        path: &str,
        page_size: usize,
    ) -> Self {
        let table =
            TableUrlState::new(page_size).read(params, path, &airflow_ui_api::MemoryStorage::new());
        let advanced = params
            .get_all(QueryKey::AdvancedSearch)
            .into_iter()
            .map(str::to_string)
            .collect();
        let tags_match_mode = if params.get(QueryKey::TagsMatchMode) == Some("all") {
            MatchMode::All
        } else {
            MatchMode::Any
        };
        Self {
            table,
            filters: read_filter_values(configs, params),
            advanced,
            tags_match_mode,
        }
    }

    /// Writes every key this page owns into `params` (other pages' keys survive).
    pub(crate) fn write(
        &self,
        params: &mut QueryParams,
        configs: &[FilterConfig],
        path: &str,
        default_page_size: usize,
    ) {
        // Filters first: `apply_filter_values` resets pagination like `useFiltersHandler`, and
        // the table state written afterwards is the one the URL must carry (cursor included).
        apply_filter_values(params, configs, &self.filters);
        params.remove(QueryKey::AdvancedSearch);
        for entry in &self.advanced {
            params.append(QueryKey::AdvancedSearch, entry.clone());
        }
        set_match_mode(params, Some(QueryKey::TagsMatchMode), self.tags_match_mode);
        TableUrlState::new(default_page_size).write(
            params,
            &self.table,
            path,
            &mut airflow_ui_api::MemoryStorage::new(),
        );
    }

    /// The URL for this state, starting from the current one.
    pub(crate) fn url(
        &self,
        current: &QueryParams,
        configs: &[FilterConfig],
        path: &str,
        default_page_size: usize,
    ) -> QueryParams {
        let mut params = current.clone();
        self.write(&mut params, configs, path, default_page_size);
        params
    }

    pub(crate) fn advanced_enabled(&self, key: QueryKey) -> bool {
        let name = key.as_str();
        if self.advanced.iter().any(|entry| entry == name) {
            return true;
        }
        // `useDefaultMatchAnywhere` defaults to false; a stored preference is not ported here.
        false
    }

    pub(crate) fn set_advanced(&mut self, key: QueryKey, enabled: bool) {
        let name = key.as_str().to_string();
        let disabled = format!("-{name}");
        self.advanced
            .retain(|entry| entry != &name && entry != &disabled);
        self.advanced.push(if enabled { name } else { disabled });
    }
}

/// The cache key and query string for `GET /dagRuns` / `GET /taskInstances`.
pub(crate) fn api_query(state: &RunsUrlState, kind: ListKind) -> (CacheKey, String) {
    let mut pairs: Vec<(String, String)> = Vec::new();
    pairs.push(("limit".to_string(), state.table.page_size.to_string()));
    // The React page always sends `cursor`, empty for the first page; presence alone switches
    // the API to cursor pagination.
    pairs.push((
        "cursor".to_string(),
        state.table.cursor.clone().unwrap_or_default(),
    ));
    let default_order = match kind {
        ListKind::DagRuns => "-run_after",
        ListKind::TaskInstances => "-id",
    };
    let order = state
        .table
        .sorting
        .first()
        .map(|sort| {
            format!(
                "{}{}",
                if sort.desc { "-" } else { "" },
                match (kind, sort.id.as_str()) {
                    (ListKind::TaskInstances, "dag_version") => "dag_version",
                    (_, id) => id,
                }
            )
        })
        .unwrap_or_else(|| default_order.to_string());
    pairs.push(("order_by".to_string(), order));

    match kind {
        ListKind::DagRuns => dag_run_pairs(state, &mut pairs),
        ListKind::TaskInstances => task_instance_pairs(state, &mut pairs),
    }

    let endpoint = match kind {
        ListKind::DagRuns => DAG_RUN_LIST,
        ListKind::TaskInstances => TASK_INSTANCE_LIST,
    };
    let key = CacheKey::new(endpoint).params(pairs.clone());
    let query = form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish();
    (key, query)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ListKind {
    DagRuns,
    TaskInstances,
}

fn text(state: &RunsUrlState, key: QueryKey) -> Option<String> {
    state
        .filters
        .get(key)
        .and_then(FilterValue::as_text)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn list(state: &RunsUrlState, key: QueryKey) -> Vec<String> {
    state
        .filters
        .get(key)
        .and_then(FilterValue::as_list)
        .map(|values| values.to_vec())
        .unwrap_or_default()
}

fn range(state: &RunsUrlState, key: QueryKey) -> (Option<String>, Option<String>) {
    let Some(range) = state.filters.get(key).and_then(FilterValue::as_date_range) else {
        return (None, None);
    };
    (range.start_date.clone(), range.end_date.clone())
}

fn push_opt(pairs: &mut Vec<(String, String)>, key: &str, value: Option<String>) {
    if let Some(value) = value.filter(|value| !value.is_empty()) {
        pairs.push((key.to_string(), value));
    }
}

fn dag_run_pairs(state: &RunsUrlState, pairs: &mut Vec<(String, String)>) {
    push_opt(pairs, "state", text(state, QueryKey::State));
    push_opt(pairs, "run_type", text(state, QueryKey::RunType));

    for (range_key, base) in [
        (QueryKey::LogicalDateRange, "logical_date"),
        (QueryKey::RunAfterRange, "run_after"),
        (QueryKey::StartDateRange, "start_date"),
        (QueryKey::EndDateRange, "end_date"),
    ] {
        let (start, end) = range(state, range_key);
        push_opt(pairs, &format!("{base}_gte"), start);
        push_opt(pairs, &format!("{base}_lte"), end);
    }

    for (key, api) in [
        (QueryKey::DurationGte, "duration_gte"),
        (QueryKey::DurationLte, "duration_lte"),
    ] {
        if let Some(value) = state.filters.get(key).and_then(FilterValue::as_number) {
            push_opt(pairs, api, Some(format_float(value)));
        } else if let Some(value) = text(state, key) {
            push_opt(pairs, api, Some(value));
        }
    }

    push_opt(pairs, "conf_contains", text(state, QueryKey::ConfContains));
    push_opt(
        pairs,
        "bundle_version",
        text(state, QueryKey::BundleVersion),
    );
    push_opt(
        pairs,
        "consuming_asset_pattern",
        text(state, QueryKey::ConsumingAssetPattern),
    );
    if let Some(value) = text(state, QueryKey::DagVersion).or_else(|| {
        state
            .filters
            .get(QueryKey::DagVersion)
            .and_then(FilterValue::as_number)
            .map(format_float)
    }) {
        push_opt(pairs, "dag_version", Some(value));
    }

    advanced_pair(
        state,
        pairs,
        QueryKey::DagIdPattern,
        ("dag_id_pattern", "dag_id_prefix_pattern"),
    );
    advanced_pair(
        state,
        pairs,
        QueryKey::RunIdPattern,
        ("run_id_pattern", "run_id_prefix_pattern"),
    );
    advanced_pair(
        state,
        pairs,
        QueryKey::TriggeringUserNamePattern,
        (
            "triggering_user_name_pattern",
            "triggering_user_name_prefix_pattern",
        ),
    );
    advanced_pair(
        state,
        pairs,
        QueryKey::PartitionKeyPattern,
        ("partition_key_pattern", "partition_key_prefix_pattern"),
    );

    let tags = list(state, QueryKey::Tags);
    if !tags.is_empty() {
        for tag in tags {
            pairs.push(("tags".to_string(), tag));
        }
        if state.tags_match_mode == MatchMode::All {
            pairs.push(("tags_match_mode".to_string(), "all".to_string()));
        }
    }
}

fn task_instance_pairs(state: &RunsUrlState, pairs: &mut Vec<(String, String)>) {
    for state_value in list(state, QueryKey::State) {
        pairs.push(("state".to_string(), state_value));
    }
    if let Some(value) = text(state, QueryKey::DagVersion) {
        push_opt(pairs, "version_number", Some(value));
    } else if let Some(value) = state
        .filters
        .get(QueryKey::DagVersion)
        .and_then(FilterValue::as_number)
    {
        push_opt(pairs, "version_number", Some(format_float(value)));
    }

    for (range_key, base) in [
        (QueryKey::LogicalDateRange, "logical_date"),
        (QueryKey::RunAfterRange, "run_after"),
        (QueryKey::AssetEventDateRange, "start_date"),
    ] {
        let (start, end) = range(state, range_key);
        push_opt(pairs, &format!("{base}_gte"), start);
        if base == "start_date" {
            // The asset-event pill's end key is the API's `end_date_lte`.
            push_opt(pairs, "end_date_lte", end);
        } else {
            push_opt(pairs, &format!("{base}_lte"), end);
        }
    }

    for (key, api) in [
        (QueryKey::DurationGte, "duration_gte"),
        (QueryKey::DurationLte, "duration_lte"),
    ] {
        if let Some(value) = state.filters.get(key).and_then(FilterValue::as_number) {
            push_opt(pairs, api, Some(format_float(value)));
        } else if let Some(value) = text(state, key) {
            push_opt(pairs, api, Some(value));
        }
    }
    for (key, api) in [
        (QueryKey::TryNumber, "try_number"),
        (QueryKey::MapIndex, "map_index"),
    ] {
        if let Some(value) = state.filters.get(key).and_then(FilterValue::as_number) {
            push_opt(pairs, api, Some(format_float(value)));
        } else if let Some(value) = text(state, key) {
            push_opt(pairs, api, Some(value));
        }
    }

    advanced_pair(
        state,
        pairs,
        QueryKey::DagIdPattern,
        ("dag_id_pattern", "dag_id_prefix_pattern"),
    );
    advanced_pair(
        state,
        pairs,
        QueryKey::RunIdPattern,
        ("run_id_pattern", "run_id_prefix_pattern"),
    );
    advanced_pair(
        state,
        pairs,
        QueryKey::NamePattern,
        (
            "task_display_name_pattern",
            "task_display_name_prefix_pattern",
        ),
    );
    advanced_pair(
        state,
        pairs,
        QueryKey::OperatorNamePattern,
        ("operator_name_pattern", "operator_name_prefix_pattern"),
    );
    advanced_pair(
        state,
        pairs,
        QueryKey::PoolNamePattern,
        ("pool_name_pattern", "pool_name_prefix_pattern"),
    );
    advanced_pair(
        state,
        pairs,
        QueryKey::QueueNamePattern,
        ("queue_name_pattern", "queue_name_prefix_pattern"),
    );
    advanced_pair(
        state,
        pairs,
        QueryKey::RenderedMapIndex,
        (
            "rendered_map_index_pattern",
            "rendered_map_index_prefix_pattern",
        ),
    );
}

fn advanced_pair(
    state: &RunsUrlState,
    pairs: &mut Vec<(String, String)>,
    key: QueryKey,
    (pattern_api, prefix_api): (&str, &str),
) {
    let Some(value) = text(state, key) else {
        return;
    };
    let api = if state.advanced_enabled(key) {
        pattern_api
    } else {
        prefix_api
    };
    pairs.push((api.to_string(), value));
}

/// The page heading's plural model name (`common:dagRun` / `common:taskInstance`).
pub(crate) fn model_name(shell: &ShellContext, kind: ListKind, count: usize) -> String {
    shell.t_args(
        "common",
        match kind {
            ListKind::DagRuns => "dagRun",
            ListKind::TaskInstances => "taskInstance",
        },
        &TranslateArgs::new().count(count as f64),
    )
}

/// The page state a saved preset restores.
pub(crate) fn state_from_preset(
    preset: &PresetFilter,
    configs: &[FilterConfig],
    path: &str,
    page_size: usize,
) -> RunsUrlState {
    RunsUrlState::read(&preset.params(), configs, path, page_size)
}

/// The row key the bulk endpoints echo: `dag_id.dag_run_id`.
pub(crate) fn dag_run_key(run: &DagRunResponse) -> String {
    format!("{}.{}", run.dag_id, run.dag_run_id)
}

/// The task-instance key: the row id for a regional row, the coordinates otherwise.
pub(crate) fn task_instance_key(ti: &TaskInstanceResponse) -> String {
    match &ti.region_id {
        Some(_) => ti.id.clone(),
        None => format!(
            "{}.{}.{}[{}]",
            ti.dag_id, ti.dag_run_id, ti.task_id, ti.map_index
        ),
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

/// `setSearchParams(..., { replace: true })` for table changes and filters.
pub(crate) fn replace_url(path: &str, params: &QueryParams) {
    write_history(path, params, false);
}

/// The default `setSearchParams` (a history entry) used by search/advanced toggles.
pub(crate) fn push_url(path: &str, params: &QueryParams) {
    write_history(path, params, true);
}

#[cfg(all(feature = "web", target_arch = "wasm32"))]
fn write_history(path: &str, params: &QueryParams, push: bool) {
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
fn write_history(_path: &str, _params: &QueryParams, _push: bool) {}

#[cfg(test)]
mod tests {
    use super::*;
    use dioxus::prelude::*;

    fn configs() -> Vec<FilterConfig> {
        vec![
            FilterConfig::select(QueryKey::State, "State", vec![]),
            FilterConfig::advanced_text(QueryKey::DagIdPattern, "Dag ID"),
            FilterConfig::advanced_text(QueryKey::RunIdPattern, "Run ID"),
            FilterConfig::number(QueryKey::DurationGte, "From"),
            FilterConfig::date_range(
                QueryKey::LogicalDateRange,
                "Logical",
                QueryKey::LogicalDateGte,
                QueryKey::LogicalDateLte,
            ),
            FilterConfig::tags(QueryKey::Tags, "Tags"),
        ]
    }

    fn state(query: &str) -> RunsUrlState {
        RunsUrlState::read(&QueryParams::parse(query), &configs(), DAG_RUNS_PATH, 50)
    }

    #[component]
    fn RunTypeOptionsProbe() -> Element {
        let shell = crate::shell::use_shell();
        let values = dag_run_type_options(&shell)
            .into_iter()
            .map(|option| option.value)
            .collect::<Vec<_>>()
            .join(",");
        rsx! { "{values}" }
    }

    #[test]
    fn run_type_filter_offers_every_api_run_type_in_upstream_order() {
        let html = crate::pages::runs::test_support::render_with_shell(rsx! {
            RunTypeOptionsProbe {}
        });
        assert_eq!(
            html,
            "backfill,manual,scheduled,operator_triggered,asset_triggered,asset_materialization"
        );
        for run_type in airflow_ui_kit::RunType::ALL {
            assert!(html.contains(run_type.as_str()));
        }
    }

    #[test]
    fn the_query_sends_the_cursor_key_even_on_the_first_page() {
        let (_, query) = api_query(&state(""), ListKind::DagRuns);
        assert!(query.contains("cursor=&"), "{query}");
        assert!(query.contains("order_by=-run_after"), "{query}");
    }

    #[test]
    fn advanced_search_chooses_the_pattern_or_prefix_api_key() {
        let mut state = state("dag_id_pattern=canary");
        state.set_advanced(QueryKey::DagIdPattern, true);
        let (_, query) = api_query(&state, ListKind::DagRuns);
        assert!(query.contains("dag_id_pattern=canary"), "{query}");
        assert!(!query.contains("dag_id_prefix_pattern"), "{query}");

        state.set_advanced(QueryKey::DagIdPattern, false);
        let (_, query) = api_query(&state, ListKind::DagRuns);
        assert!(query.contains("dag_id_prefix_pattern=canary"), "{query}");
        assert!(!query.contains("dag_id_pattern=canary"), "{query}");
    }

    #[test]
    fn filters_map_to_the_api_names() {
        let state = state(
            "state=failed&duration_gte=1.5&logical_date_gte=2026-01-15&logical_date_lte=2026-01-16&tags=a&tags=b&tags_match_mode=all",
        );
        let (_, query) = api_query(&state, ListKind::DagRuns);
        assert!(query.contains("state=failed"), "{query}");
        assert!(query.contains("duration_gte=1.5"), "{query}");
        assert!(query.contains("logical_date_gte=2026-01-15"), "{query}");
        assert!(query.contains("tags=a&tags=b"), "{query}");
        assert!(query.contains("tags_match_mode=all"), "{query}");
    }

    #[test]
    fn writing_url_state_preserves_unrelated_keys() {
        let params = QueryParams::parse("sort=-dag_id&keep=1");
        let state = RunsUrlState::read(&params, &configs(), DAG_RUNS_PATH, 50);
        let written = state.url(&params, &configs(), DAG_RUNS_PATH, 50);
        assert_eq!(written.get_raw("keep"), Some("1"));
        assert_eq!(written.get(QueryKey::Sort), Some("-dag_id"));
    }

    #[test]
    fn a_changed_page_size_is_written_against_the_config_default() {
        let state = state("limit=25&offset=1&cursor=");
        let mut params = QueryParams::new();
        state.write(&mut params, &configs(), DAG_RUNS_PATH, 50);
        assert_eq!(params.get(QueryKey::Limit), Some("25"));
        assert_eq!(params.get(QueryKey::Offset), Some("1"));
    }

    #[test]
    fn an_advanced_toggle_survives_a_round_trip() {
        let mut initial = state("run_id_pattern=abc");
        initial.set_advanced(QueryKey::RunIdPattern, false);
        let mut params = QueryParams::new();
        initial.write(&mut params, &configs(), DAG_RUNS_PATH, 50);
        let reread = RunsUrlState::read(&params, &configs(), DAG_RUNS_PATH, 50);
        assert!(!reread.advanced_enabled(QueryKey::RunIdPattern));
        assert_eq!(reread.advanced, ["-run_id_pattern"]);
    }

    #[component]
    fn TaskScopeProbe(dag_id: Option<String>, run_id: Option<String>) -> Element {
        let shell = crate::shell::use_shell();
        let keys = task_instance_configs_for_scope(&shell, dag_id.as_deref(), run_id.as_deref())
            .iter()
            .map(|config| config.key.as_str())
            .collect::<Vec<_>>()
            .join(",");
        rsx! { "{keys}" }
    }

    #[test]
    fn task_instance_scopes_omit_the_route_owned_patterns() {
        let global = crate::pages::runs::test_support::render_with_shell(rsx! {
            TaskScopeProbe { dag_id: None, run_id: None }
        });
        assert!(global.starts_with("dag_id_pattern,run_id_pattern,name_pattern,run_after_range,"), "{global}");

        let run = crate::pages::runs::test_support::render_with_shell(rsx! {
            TaskScopeProbe { dag_id: Some("d".into()), run_id: Some("r".into()) }
        });
        assert!(!run.contains("dag_id_pattern"), "{run}");
        assert!(!run.contains("run_id_pattern"), "{run}");
        assert!(run.contains("name_pattern,run_after_range,"), "{run}");

        let dag = crate::pages::runs::test_support::render_with_shell(rsx! {
            TaskScopeProbe { dag_id: Some("d".into()), run_id: None }
        });
        assert!(!dag.contains("dag_id_pattern"), "{dag}");
        assert!(dag.contains("run_id_pattern"), "{dag}");
    }

    #[test]
    fn task_instance_query_forwards_run_after_and_never_a_scoped_run_id() {
        let configs = vec![
            FilterConfig::date_range(
                QueryKey::RunAfterRange,
                "Run After",
                QueryKey::RunAfterGte,
                QueryKey::RunAfterLte,
            ),
            FilterConfig::advanced_text(QueryKey::RunIdPattern, "Run ID"),
        ];
        let mut state = RunsUrlState::read(
            &QueryParams::parse(
                "run_after_gte=2026-01-01T00%3A00%3A00Z&run_after_lte=2026-01-02T00%3A00%3A00Z&run_id_pattern=carried",
            ),
            &configs,
            TASK_INSTANCES_PATH,
            50,
        );
        let (_, query) = api_query(&state, ListKind::TaskInstances);
        assert!(query.contains("run_after_gte=2026-01-01T00%3A00%3A00Z"), "{query}");
        assert!(query.contains("run_after_lte=2026-01-02T00%3A00%3A00Z"), "{query}");
        assert!(query.contains("run_id_prefix_pattern=carried"), "{query}");

        // A run-scoped page builds configs without RunIdPattern, so a carried URL param is not sent.
        state = RunsUrlState::read(
            &QueryParams::parse("run_id_pattern=carried"),
            &[FilterConfig::advanced_text(QueryKey::DagIdPattern, "Dag ID")],
            TASK_INSTANCES_PATH,
            50,
        );
        let (_, query) = api_query(&state, ListKind::TaskInstances);
        assert!(!query.contains("run_id"), "{query}");
    }

}
